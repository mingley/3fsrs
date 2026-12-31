//! Background conversion of cold replicated chunks, and upkeep of stripes.
//!
//! The worker keeps no durable state. Conversion commits with one conditional
//! seal. Everything else is found by comparing two ordered listings, of a source
//! chain's keys and of the fragments made from them. Any number of workers may
//! run over the same chains: they can waste work but not lose data.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};

use crate::chains::{Chains, Change, Row, RowState, State};
use crate::join::join;
use crate::store::{EcStore, Sealed};
use crate::stripe::{Descriptor, Layout, StripeName};

/// Source chains that share one set of fragment chains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Group {
    pub sources: Vec<ChainId>,
    pub layout: Layout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// Leave shorter values replicated.
    pub min_len: u32,
    /// Convert a key once its version has not changed for this long. Measured
    /// from when this worker first saw the version, so a restart waits again.
    pub cold_after: Duration,
    /// How long an unfinished stripe may take before it is cancelled.
    pub orphan_after: Duration,
    /// Conversions or repairs in progress at once.
    pub concurrency: usize,
    /// Bytes to convert in one pass, to bound the load. At least one key.
    pub max_bytes: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            min_len: 64 * 1024,
            cold_after: Duration::from_secs(24 * 3600),
            orphan_after: Duration::from_secs(3 * 3600),
            concurrency: 8,
            max_bytes: 16 << 30,
        }
    }
}

/// What one pass did. `errors` holds the first few failures.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Keys that became stripes.
    pub converted: u64,
    pub converted_bytes: u64,
    /// Conversions that lost to a concurrent update.
    pub superseded: u64,
    /// Keys left for the next pass because a chain of their group is full.
    pub postponed: u64,
    /// Fragments written again after a loss.
    pub repaired: u64,
    /// Stripes written anew because a fragment was damaged, or because its
    /// chain is gone and no longer part of the layout.
    pub rewritten: u64,
    /// Fragments of dead or cancelled stripes that were removed.
    pub removed: u64,
    /// Stripes with more losses than parity. Nothing of them is removed.
    pub unrecoverable: u64,
    /// Chains skipped because they were unavailable.
    pub skipped: u64,
    pub failed: u64,
    pub errors: Vec<ThreeFsError>,
}

impl Report {
    fn fail(&mut self, error: ThreeFsError) {
        self.failed += 1;
        if self.errors.len() < 8 {
            self.errors.push(error);
        }
    }

    fn absorb(&mut self, other: Self) {
        self.converted += other.converted;
        self.converted_bytes += other.converted_bytes;
        self.superseded += other.superseded;
        self.postponed += other.postponed;
        self.repaired += other.repaired;
        self.rewritten += other.rewritten;
        self.removed += other.removed;
        self.unrecoverable += other.unrecoverable;
        self.skipped += other.skipped;
        self.failed += other.failed;
        self.errors.extend(other.errors);
        self.errors.truncate(8);
    }
}

const PAGE: u16 = 256;

/// Runs passes when told to. The caller supplies a monotonic clock, so tests
/// replay exactly.
pub struct EcWorker<C> {
    store: EcStore<C>,
    groups: Vec<Group>,
    config: Config,
    /// Unconverted keys by source chain, with when their version was first seen.
    seen: HashMap<ChainId, HashMap<ChunkId, (ChunkVer, Duration)>>,
    /// Stripes that a writer may still be about to seal.
    unfinished: HashMap<StripeName, Duration>,
}

impl<C: Chains> EcWorker<C> {
    pub fn new(store: EcStore<C>, groups: Vec<Group>, config: Config) -> Self {
        Self {
            store,
            groups,
            config,
            seen: HashMap::new(),
            unfinished: HashMap::new(),
        }
    }

    pub fn store(&self) -> &EcStore<C> {
        &self.store
    }

    /// Follow a routing change. Existing stripes keep working under any layout.
    pub fn set_groups(&mut self, groups: Vec<Group>) {
        self.seen
            .retain(|chain, _| groups.iter().any(|group| group.sources.contains(chain)));
        self.groups = groups;
    }

    /// Convert keys that have been cold for long enough.
    pub async fn convert(&mut self, now: Duration) -> Report {
        let mut report = Report::default();
        let mut budget = self.config.max_bytes;
        for group in self.groups.clone() {
            // A stripe is never started with fewer fragments than it promises.
            let ready = group
                .layout
                .chains
                .iter()
                .all(|&chain| self.store.chains().available(chain));
            // Once a chain is full, every further attempt would only leave
            // fragments on the others.
            let full = AtomicBool::new(false);
            for &source in &group.sources {
                if !ready || !self.store.chains().available(source) {
                    report.skipped += 1;
                    continue;
                }
                let due = match self.due(source, now, &mut budget).await {
                    Ok(due) => due,
                    Err(error) => {
                        report.fail(error);
                        continue;
                    }
                };
                let jobs = due
                    .iter()
                    .map(|(id, version, _)| self.convert_one(source, id, *version, &group, &full));
                let outcomes = join(self.config.concurrency, jobs).await;
                let seen = self.seen.entry(source).or_default();
                for ((id, version, len), outcome) in due.iter().zip(outcomes) {
                    // Other groups may still have room.
                    budget += outcome.postponed * u64::from(*len);
                    // Wait again, so that a key that always fails cannot use
                    // up the budget of every pass.
                    if outcome.failed > 0 {
                        seen.insert(id.clone(), (*version, now));
                    }
                    report.absorb(outcome);
                }
            }
        }
        report
    }

    /// Update what is known of one chain and pick the keys to convert now.
    async fn due(
        &mut self,
        source: ChainId,
        now: Duration,
        budget: &mut u64,
    ) -> Result<Vec<(ChunkId, ChunkVer, u32)>> {
        let mut known = self.seen.remove(&source).unwrap_or_default();
        let mut next_known = HashMap::new();
        let mut due = Vec::new();
        let mut after = None;
        loop {
            let page = self
                .store
                .chains()
                .list(source, &[], after.as_ref(), PAGE)
                .await;
            let (rows, next) = match page {
                Ok(page) => page,
                Err(error) => {
                    // Keep the ages of keys this pass did not reach.
                    known.extend(next_known);
                    self.seen.insert(source, known);
                    return Err(error);
                }
            };
            for row in rows {
                let RowState::Data(len) = row.state else {
                    continue;
                };
                if len < self.config.min_len.max(1) {
                    continue;
                }
                let since = match known.remove(&row.id) {
                    Some((version, since)) if version == row.version => since,
                    _ => now,
                };
                if now.saturating_sub(since) >= self.config.cold_after && *budget > 0 {
                    *budget = budget.saturating_sub(u64::from(len));
                    due.push((row.id.clone(), row.version, len));
                }
                next_known.insert(row.id, (row.version, since));
            }
            after = next;
            if after.is_none() {
                self.seen.insert(source, next_known);
                return Ok(due);
            }
        }
    }

    async fn convert_one(
        &self,
        source: ChainId,
        id: &ChunkId,
        version: ChunkVer,
        group: &Group,
        full: &AtomicBool,
    ) -> Report {
        let mut report = Report::default();
        if full.load(Ordering::Relaxed) {
            report.postponed = 1;
            return report;
        }
        let work = async {
            let found = self.store.chains().read(source, id, 0, u32::MAX).await?;
            let State::Data(data) = found.state else {
                return Ok(None);
            };
            if found.version != version || data.is_empty() {
                return Ok(None);
            }
            let sealed = self
                .store
                .convert(source, id, version, &data, &group.layout);
            Ok((sealed.await? == Sealed::Yes).then_some(data.len() as u64))
        };
        let result: Result<Option<u64>> = work.await;
        match result {
            Ok(Some(bytes)) => {
                report.converted = 1;
                report.converted_bytes = bytes;
            }
            Ok(None) => report.superseded = 1,
            Err(error) if error.code() == StatusCode::NoSpace => {
                report.postponed = 1;
                // One error for all of them.
                if !full.swap(true, Ordering::Relaxed) {
                    report.errors.push(error);
                }
            }
            Err(error) => report.fail(error),
        }
        report
    }

    /// Rebuild lost fragments and remove those no key refers to. With `verify`,
    /// also read every fragment and compare it with its checksum.
    pub async fn maintain(&mut self, now: Duration, verify: bool) -> Report {
        let mut report = Report::default();
        let mut unfinished = HashMap::new();
        for group in &self.groups {
            for &source in &group.sources {
                let outcome = self
                    .maintain_source(group, source, now, verify, &mut unfinished)
                    .await;
                report.absorb(outcome);
            }
        }
        self.unfinished = unfinished;
        report
    }

    async fn maintain_source(
        &self,
        group: &Group,
        source: ChainId,
        now: Duration,
        verify: bool,
        unfinished: &mut HashMap<StripeName, Duration>,
    ) -> Report {
        let mut report = Report::default();
        let chains = self.store.chains();
        if !chains.available(source) {
            report.skipped = 1;
            return report;
        }
        let mut keys = Keys::default();
        let mut fragments: Vec<Fragments> = Vec::new();
        for &chain in &group.layout.chains {
            let known = chains.available(chain);
            report.skipped += u64::from(!known);
            fragments.push(Fragments::new(source, chain, known));
        }
        loop {
            // Both listings are in key order, so one page of each suffices.
            if let Err(error) = keys.fill(chains, source).await {
                report.fail(error);
                return report;
            }
            for listing in &mut fragments {
                if let Err(error) = listing.fill(chains).await {
                    report.fail(error);
                }
            }
            let mut batch = Vec::new();
            loop {
                let heads = fragments.iter().filter_map(Fragments::head);
                let Some(id) = heads.chain(keys.head()).min().cloned() else {
                    break;
                };
                // Stop when a list runs dry in the middle, and refill it.
                if keys.starved() || fragments.iter().any(Fragments::starved) {
                    break;
                }
                let row = keys.take(&id);
                let mut found = Vec::new();
                for listing in &mut fragments {
                    listing.take(&id, &mut found);
                }
                let present = fragments.iter().filter(|f| f.known).map(|f| f.chain);
                let present: Vec<_> = present.collect();
                let homeless = |chain| self.homeless(group, chain);
                if verify || suspicious(source, row.as_ref(), &found, &present, homeless) {
                    batch.push((id, found));
                }
                if batch.len() >= usize::from(PAGE) {
                    break;
                }
            }
            let finished =
                batch.is_empty() && keys.exhausted() && fragments.iter().all(Fragments::exhausted);
            let jobs = batch
                .into_iter()
                .map(|(id, found)| self.settle(group, source, id, found, now, verify));
            for (outcome, waiting) in join(self.config.concurrency, jobs).await {
                report.absorb(outcome);
                unfinished.extend(waiting);
            }
            if finished {
                return report;
            }
        }
    }

    /// Whether a fragment there is lost for good as far as anyone can tell: the
    /// chain does not serve, and the mapping has replaced it by another.
    fn homeless(&self, group: &Group, chain: ChainId) -> bool {
        !group.layout.chains.contains(&chain) && !self.store.chains().available(chain)
    }

    /// Listings are not snapshots, so decide from a fresh read of the key.
    async fn settle(
        &self,
        group: &Group,
        source: ChainId,
        id: ChunkId,
        found: Vec<Found>,
        now: Duration,
        verify: bool,
    ) -> (Report, HashMap<StripeName, Duration>) {
        let mut report = Report::default();
        let mut waiting = HashMap::new();
        let result = async {
            let key = self.store.chains().read(source, &id, 0, 0).await?;
            let live = match &key.state {
                State::Sealed(bytes) => Some(Descriptor::decode(bytes)?),
                _ => None,
            };
            let mut dead: HashMap<StripeName, Vec<Found>> = HashMap::new();
            for fragment in found {
                if live.as_ref().map(|stripe| stripe.name(source, &id))
                    != Some(fragment.name.clone())
                {
                    dead.entry(fragment.name.clone())
                        .or_default()
                        .push(fragment);
                }
            }
            for (name, fragments) in dead {
                if name.base >= key.version {
                    // A writer may yet seal this stripe. Give it time, then
                    // move the key's version so that it no longer can.
                    let since = *self.unfinished.get(&name).unwrap_or(&now);
                    if now.saturating_sub(since) < self.config.orphan_after {
                        waiting.insert(name, since);
                        continue;
                    }
                    if name.base > key.version {
                        return Err(ThreeFsError::new(
                            StatusCode::VersionMismatch,
                            "fragments are newer than their key",
                        ));
                    }
                    match self.fence(source, &id, name.base).await {
                        Err(error) if error.code() == StatusCode::PreconditionFailed => {
                            waiting.insert(name, since);
                            continue;
                        }
                        fenced => fenced?,
                    }
                }
                let removals = fragments.iter().map(|fragment| {
                    let key = fragment.name.fragment(fragment.index);
                    async move {
                        self.store
                            .remove_fragment(fragment.chain, &key, Some(fragment.version))
                            .await
                    }
                });
                for removed in join(usize::MAX, removals).await {
                    match removed {
                        Ok(()) => report.removed += 1,
                        Err(error) => report.fail(error),
                    }
                }
            }
            if let Some(stripe) = live {
                let striped = Striped {
                    source,
                    id: &id,
                    version: key.version,
                    stripe: &stripe,
                };
                self.mend(group, striped, verify, &mut report).await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            report.fail(error);
        }
        (report, waiting)
    }

    /// Advance the key past version `base` without changing its value.
    async fn fence(&self, source: ChainId, id: &ChunkId, base: ChunkVer) -> Result<()> {
        let chains = self.store.chains();
        let key = chains.read(source, id, 0, u32::MAX).await?;
        if key.version != base {
            return Err(ThreeFsError::new(
                StatusCode::PreconditionFailed,
                "the key moved on by itself",
            ));
        }
        let change = match key.state {
            State::Absent => Change::Remove,
            State::Data(data) => Change::Put(data),
            State::Sealed(descriptor) => Change::Seal(descriptor),
        };
        chains.update(source, id, base, change).await.map(|_| ())
    }

    /// Restore a live stripe to full strength.
    async fn mend(
        &self,
        group: &Group,
        key: Striped<'_>,
        verify: bool,
        report: &mut Report,
    ) -> Result<()> {
        let Striped {
            source,
            id,
            version,
            stripe,
        } = key;
        let chains = self.store.chains();
        let name = stripe.name(source, id);
        let size = stripe.fragment_len();
        let probes = stripe.fragments.iter().enumerate().map(|(index, placed)| {
            let key = name.fragment(index);
            // Reading one byte shows presence without moving the fragment.
            let len = if verify { size } else { 1 };
            async move {
                if !chains.available(placed.chain) {
                    return Health::Unreachable;
                }
                match chains
                    .read(placed.chain, &key, 0, len)
                    .await
                    .map(|found| found.state)
                {
                    Ok(State::Absent) => Health::Missing,
                    Ok(State::Data(bytes))
                        if !verify || threefs_core::crc32c(&bytes) == placed.crc32c =>
                    {
                        Health::Good
                    }
                    Ok(_) => Health::Damaged,
                    Err(error) if error.code() == StatusCode::ChecksumMismatch => Health::Damaged,
                    Err(_) => Health::Unreachable,
                }
            }
        });
        let health = join(usize::MAX, probes).await;
        let missing: Vec<_> = (0..health.len())
            .filter(|&i| health[i] == Health::Missing)
            .collect();
        let homeless = |placed: &crate::Placed| self.homeless(group, placed.chain);
        let moving = health.contains(&Health::Damaged) || stripe.fragments.iter().any(homeless);
        if missing.is_empty() && !moving {
            return Ok(());
        }
        let gone = |health: &&Health| matches!(health, Health::Missing | Health::Damaged);
        let lost = health.iter().filter(gone).count();
        if moving {
            // Move the value to a new stripe under the current layout. The
            // old one becomes garbage as soon as the key stops naming it.
            let value = match self.store.read(source, id).await {
                Ok(value) => value,
                Err(error) => return self.classify(error, lost, stripe, report),
            };
            if let Some(data) = value.data
                && value.version == version
            {
                let layout = &group.layout;
                let sealed = self.store.convert(source, id, version, &data, layout);
                if sealed.await? != Sealed::Yes {
                    return Ok(());
                }
                report.rewritten += 1;
                // No later pass lists the chains that left the layout.
                let left = stripe.fragments.iter().enumerate().filter(|(_, placed)| {
                    !layout.chains.contains(&placed.chain) && chains.available(placed.chain)
                });
                let removals = left.map(|(index, placed)| {
                    let key = name.fragment(index);
                    async move { self.store.remove_fragment(placed.chain, &key, None).await }
                });
                for removed in join(usize::MAX, removals).await {
                    match removed {
                        Ok(()) => report.removed += 1,
                        Err(error) => report.fail(error),
                    }
                }
            }
            return Ok(());
        }
        let wanted = missing.iter().map(|&index| (index, 0..size)).collect();
        let rebuilt = match self.store.fragments(&name, stripe, wanted).await {
            Ok(rebuilt) => rebuilt,
            Err(error) => return self.classify(error, lost, stripe, report),
        };
        let writes = missing.iter().zip(rebuilt).map(|(&index, bytes)| {
            let key = name.fragment(index);
            let chain = stripe.fragments[index].chain;
            async move { self.store.put_fragment(chain, &key, bytes).await }
        });
        for written in join(usize::MAX, writes).await {
            match written {
                Ok(()) => report.repaired += 1,
                Err(error) => report.fail(error),
            }
        }
        Ok(())
    }

    /// Tell a stripe beyond repair from one that only failed to read for now.
    fn classify(
        &self,
        error: ThreeFsError,
        lost: usize,
        stripe: &Descriptor,
        report: &mut Report,
    ) -> Result<()> {
        if lost > stripe.encoding.parity_fragments as usize {
            report.unrecoverable += 1;
        }
        Err(error)
    }
}

/// A key and the live stripe it refers to.
#[derive(Clone, Copy)]
struct Striped<'a> {
    source: ChainId,
    id: &'a ChunkId,
    version: ChunkVer,
    stripe: &'a Descriptor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Health {
    Good,
    Missing,
    Damaged,
    Unreachable,
}

#[derive(Debug, Clone)]
struct Found {
    name: StripeName,
    index: usize,
    chain: ChainId,
    version: ChunkVer,
    damaged: bool,
}

/// Whether listed fragments differ from what the listed key calls for.
fn suspicious(
    source: ChainId,
    row: Option<&Row>,
    found: &[Found],
    known: &[ChainId],
    homeless: impl Fn(ChainId) -> bool,
) -> bool {
    if row.is_some_and(|row| row.state == RowState::Damaged) {
        return true;
    }
    let Some(Row {
        id,
        state: RowState::Sealed(bytes),
        ..
    }) = row
    else {
        return !found.is_empty();
    };
    let Ok(stripe) = Descriptor::decode(bytes) else {
        return true;
    };
    let name = stripe.name(source, id);
    let expected = |fragment: &Found| {
        !fragment.damaged
            && fragment.name == name
            && stripe
                .fragments
                .get(fragment.index)
                .is_some_and(|placed| placed.chain == fragment.chain)
    };
    let listed = |index: usize| found.iter().any(|fragment| fragment.index == index);
    !found.iter().all(expected)
        || stripe.fragments.iter().enumerate().any(|(index, placed)| {
            homeless(placed.chain) || (known.contains(&placed.chain) && !listed(index))
        })
}

/// Buffered listing of a source chain.
#[derive(Default)]
struct Keys {
    rows: VecDeque<Row>,
    after: Option<ChunkId>,
    ended: bool,
}

impl Keys {
    async fn fill(&mut self, chains: &impl Chains, source: ChainId) -> Result<()> {
        while self.rows.is_empty() && !self.ended {
            let (rows, next) = chains.list(source, &[], self.after.as_ref(), PAGE).await?;
            self.rows = rows.into();
            self.ended = next.is_none();
            self.after = next;
        }
        Ok(())
    }

    fn head(&self) -> Option<&ChunkId> {
        self.rows.front().map(|row| &row.id)
    }

    fn take(&mut self, id: &ChunkId) -> Option<Row> {
        self.rows.pop_front_if(|row| row.id == *id)
    }

    fn starved(&self) -> bool {
        self.rows.is_empty() && !self.ended
    }

    fn exhausted(&self) -> bool {
        self.rows.is_empty() && self.ended
    }
}

/// Buffered listing of the fragments that one chain holds for one source.
struct Fragments {
    source: ChainId,
    chain: ChainId,
    /// False once the chain could not be listed. Its fragments then count as
    /// neither present nor missing.
    known: bool,
    rows: VecDeque<Found>,
    after: Option<ChunkId>,
    ended: bool,
}

impl Fragments {
    fn new(source: ChainId, chain: ChainId, known: bool) -> Self {
        Self {
            source,
            chain,
            known,
            rows: VecDeque::new(),
            after: None,
            ended: !known,
        }
    }

    async fn fill(&mut self, chains: &impl Chains) -> Result<()> {
        while self.starved() {
            let prefix = StripeName::prefix(self.source);
            let after = self.after.as_ref();
            let page = chains.list(self.chain, &prefix, after, PAGE).await;
            let (rows, next) = page.inspect_err(|_| {
                self.known = false;
                self.ended = true;
            })?;
            self.after = next;
            self.ended = self.after.is_none();
            for row in rows {
                match StripeName::parse(&row.id) {
                    Some((name, index)) if row.state != RowState::Absent => {
                        self.rows.push_back(Found {
                            name,
                            index,
                            chain: self.chain,
                            version: row.version,
                            damaged: row.state == RowState::Damaged,
                        });
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    fn head(&self) -> Option<&ChunkId> {
        self.rows.front().map(|found| &found.name.id)
    }

    fn take(&mut self, id: &ChunkId, into: &mut Vec<Found>) {
        while let Some(found) = self.rows.pop_front_if(|found| found.name.id == *id) {
            into.push(found);
        }
    }

    // The last buffered key may continue on the next page.
    fn starved(&self) -> bool {
        !self.ended
            && self
                .rows
                .back()
                .is_none_or(|last| Some(&last.name.id) == self.head())
    }

    fn exhausted(&self) -> bool {
        self.rows.is_empty() && self.ended
    }
}
