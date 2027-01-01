//! The partitions of a store, in memory and on disk.
//!
//! A table has every entry of its partition, or only those that are not on disk
//! yet. The others then come from the runs of the last snapshot, through a
//! cache of blocks. While everything fits into memory, every table is complete
//! and no read waits for a disk. A full one gives up whole partitions, the
//! least read ones first.
//!
//! **Removals.** An entry can only leave a table once it is on disk. A removal
//! therefore stays as an entry until then.
//!
//! **Stale reads.** A read remembers the version of the latest change of the
//! partition. It is current as long as no entry that it covers has a later
//! version. An entry that left the table in the meantime can hide a change, so
//! a table also knows the latest version that could have left. That is a
//! snapshot's position in time, and nearly always before the read.

use std::collections::{BTreeMap, btree_map};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::Bytes;
use threefs_core::{Result, StatusCode, ThreeFsError};

use super::levels::{Levels, Runs, done};
use super::run::{self, Merge, Run, Source, Stop};
use super::{Key, KvStatus, Write, invalid};

/// Entries handled under one hold of a partition lock.
const PAGE: usize = 512;
/// What an entry takes on top of its key and value, roughly.
const OVERHEAD: usize = 128;

/// The last operation on a key. `Max` then has an unknown value below it.
#[derive(Debug, Clone)]
pub(super) struct Entry {
    pub(super) version: u64,
    pub(super) write: Write,
}

impl Entry {
    /// Combine with the operation before.
    pub(super) fn onto(self, older: Option<Self>) -> Self {
        let Self { version, write } = self;
        let write = match (write, older.map(|older| older.write)) {
            (Write::Max(new), Some(Write::Set(old))) => Write::Set(new.max(old)),
            (Write::Max(new), Some(Write::Max(old))) => Write::Max(new.max(old)),
            (Write::Max(new), Some(Write::Clear)) => Write::Set(new),
            (write, _) => write,
        };
        Self { version, write }
    }

    /// The entry as it is if there is nothing below. `None` after a removal.
    pub(super) fn resolved(self) -> Option<Self> {
        let Self { version, write } = self;
        let write = match write {
            Write::Clear => return None,
            Write::Set(value) | Write::Max(value) => Write::Set(value),
        };
        Some(Self { version, write })
    }

    fn size(&self, key: &[u8]) -> usize {
        let value = match &self.write {
            Write::Set(value) | Write::Max(value) => value.len(),
            Write::Clear => 0,
        };
        OVERHEAD + key.len() + value
    }
}

/// A visible value and its version.
pub(super) type Value = (u64, Bytes);

fn visible(entry: &Entry) -> Option<Value> {
    match &entry.write {
        Write::Set(value) | Write::Max(value) => Some((entry.version, value.clone())),
        Write::Clear => None,
    }
}

/// Keys in few large pieces. One allocation for each would lie between the
/// entries and make listings a third slower.
#[derive(Default)]
struct Keys {
    pieces: Vec<Vec<u8>>,
}

/// Piece and offset.
type Place = (u32, u32);

impl Keys {
    fn push(&mut self, key: &[u8]) {
        let size = key.len() + 2;
        let last = self.pieces.last();
        if last.is_none_or(|piece| piece.capacity() - piece.len() < size) {
            let capacity = last.map_or(0, |piece| piece.capacity() * 2);
            let capacity = capacity.clamp(1 << 10, 256 << 10).max(size);
            self.pieces.push(Vec::with_capacity(capacity));
        }
        let piece = self.pieces.last_mut().expect("just added");
        piece.extend_from_slice(&(key.len() as u16).to_le_bytes());
        piece.extend_from_slice(key);
    }

    fn get(&self, (piece, at): Place) -> &[u8] {
        let rest = &self.pieces[piece as usize][at as usize..];
        &rest[2..][..usize::from(u16::from_le_bytes([rest[0], rest[1]]))]
    }

    /// In order, and each once.
    fn sorted(&self) -> Vec<Place> {
        let mut places = Vec::new();
        for (number, piece) in self.pieces.iter().enumerate() {
            let mut at = 0;
            while at < piece.len() {
                let place = (number as u32, at as u32);
                places.push(place);
                at += 2 + self.get(place).len();
            }
        }
        places.sort_unstable_by(|a, b| self.get(*a).cmp(self.get(*b)));
        places.dedup_by(|a, b| self.get(*a) == self.get(*b));
        places
    }
}

/// What the next snapshot has to contain.
#[derive(Default)]
struct Changes {
    /// Keys that changed since the last snapshot, a few more than once.
    keys: Keys,
    /// Version of the latest change when the last snapshot took its keys.
    taken: u64,
}

pub(super) struct Table {
    entries: BTreeMap<Key, Entry>,
    /// Nothing of this partition is only on disk.
    complete: bool,
    /// Keep removals, and note changes for the next snapshot.
    durable: bool,
    /// Version of the latest change.
    pub(super) latest: u64,
    /// Version of the latest removal, for readers that see a key missing.
    pub(super) removed: u64,
    /// Entries up to this version may have left the table.
    dropped: u64,
    dirty: Mutex<Changes>,
    /// Removals, counted only if they never go to disk.
    cleared: usize,
    bytes: usize,
}

impl Default for Table {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            complete: true,
            durable: false,
            latest: 0,
            removed: 0,
            dropped: 0,
            dirty: Mutex::default(),
            cleared: 0,
            bytes: 0,
        }
    }
}

impl Table {
    pub(super) fn apply(&mut self, version: u64, key: Key, write: Write) {
        self.latest = version;
        let removal = matches!(write, Write::Clear);
        if removal {
            self.removed = version;
            self.cleared += 1;
        }
        let entry = Entry { version, write };
        let changes = self.dirty.get_mut().expect("changes lock");
        match self.entries.entry(key) {
            btree_map::Entry::Vacant(_) if removal && self.complete => {}
            btree_map::Entry::Vacant(place) => {
                let entry = if self.complete {
                    entry.resolved().expect("not a removal")
                } else {
                    entry
                };
                if self.durable {
                    changes.keys.push(place.key());
                }
                self.bytes += entry.size(place.key());
                place.insert(entry);
            }
            btree_map::Entry::Occupied(mut place) => {
                // A later one is among the changes already.
                if self.durable && place.get().version <= changes.taken {
                    changes.keys.push(place.key());
                }
                self.bytes -= place.get().size(&[]);
                let old = place.insert(Entry {
                    version,
                    write: Write::Clear,
                });
                let entry = entry.onto(Some(old));
                self.bytes += entry.size(&[]);
                place.insert(entry);
            }
        }
        if !self.durable && self.cleared > PAGE && self.cleared > self.entries.len() / 2 {
            self.entries
                .retain(|_, entry| !matches!(entry.write, Write::Clear));
            (self.cleared, self.dropped) = (0, version);
        }
    }

    fn changes(&mut self) -> &mut Keys {
        &mut self.dirty.get_mut().expect("changes lock").keys
    }

    fn insert(&mut self, key: Key, entry: Entry) {
        let size = entry.size(&key);
        self.bytes += size;
        // The key stays the same, and was counted twice.
        let length = key.len();
        if let Some(old) = self.entries.insert(key, entry) {
            self.bytes -= old.size(&[]) + length;
        }
    }

    fn remove(&mut self, key: &[u8]) {
        if let Some(old) = self.entries.remove(key) {
            self.bytes -= old.size(key);
        }
    }

    /// As if the last snapshot had this key already, for tests.
    #[cfg(test)]
    pub(super) fn forget(&mut self, key: &[u8]) {
        let old = std::mem::take(self.changes());
        for place in old.sorted() {
            if old.get(place) != key {
                self.changes().push(old.get(place));
            }
        }
    }

    /// Whether a read of this key at `horizon` still gives the same.
    pub(super) fn is_current(&self, key: &[u8], horizon: u64) -> bool {
        self.dropped <= horizon
            && self
                .entries
                .get(key)
                .is_none_or(|entry| entry.version <= horizon)
    }

    pub(super) fn is_range_current(&self, begin: &[u8], end: &[u8], horizon: u64) -> bool {
        let bounds = (Bound::Included(begin), Bound::Excluded(end));
        self.dropped <= horizon
            && self
                .entries
                .range::<[u8], _>(bounds)
                .all(|(_, entry)| entry.version <= horizon)
    }
}

/// Keep the locks of busy partitions on different cache lines.
#[repr(align(128))]
#[derive(Default)]
struct Partition {
    table: RwLock<Table>,
    /// Reads, for the choice of what stays in memory. Halved from time to time.
    reads: AtomicU64,
}

pub(super) struct Tables {
    partitions: Box<[Partition]>,
    /// Commit order without a log.
    pub(super) sequence: AtomicU64,
    levels: OnceLock<Arc<Levels>>,
    /// Bytes for tables and cached blocks.
    memory: u64,
    pub(super) conflicts: AtomicU64,
    /// Most of the memory is in use.
    crowded: AtomicBool,
}

/// A read that has to look at the disk.
pub(super) struct Cold {
    levels: Arc<Levels>,
    runs: Runs,
}

impl Cold {
    /// Look into the cache first, and use another thread for the disk.
    async fn read<T: Send + 'static>(
        self,
        read: impl Fn(&Runs, Source<'_>) -> std::result::Result<T, Stop> + Send + 'static,
    ) -> Result<T> {
        let source = |disk| Source {
            cache: &self.levels.cache,
            disk,
        };
        match read(&self.runs, source(false)) {
            Err(Stop::Miss) => {}
            result => return done(result),
        }
        let work = move || {
            let source = Source {
                cache: &self.levels.cache,
                disk: true,
            };
            done(read(&self.runs, source))
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return work();
        }
        tokio::task::spawn_blocking(work)
            .await
            .map_err(|_| ThreeFsError::new(StatusCode::Internal, "metadata read task failed"))?
    }
}

/// A part of a range in one partition.
pub(super) struct Chunk {
    pub(super) found: Vec<(Bytes, Value)>,
    /// Where to go on, if the partition can have more.
    pub(super) next: Option<Key>,
}

fn after(key: &[u8]) -> Key {
    let mut next = key.to_vec();
    next.push(0);
    next.into()
}

/// Gives access to one table at a time, or to all at one moment.
pub(super) enum View<'a> {
    Changing(&'a Tables),
    Frozen(Vec<RwLockReadGuard<'a, Table>>),
}

impl View<'_> {
    pub(super) fn frozen(tables: &Tables) -> View<'_> {
        View::Frozen((0..tables.len()).map(|p| tables.read(p)).collect())
    }

    fn with<T>(&self, partition: usize, read: impl FnOnce(&Table) -> T) -> T {
        match self {
            Self::Changing(tables) => read(&tables.read(partition)),
            Self::Frozen(tables) => read(&tables[partition]),
        }
    }
}

/// Keys of a partition whose entries, up to a version, are in a new run.
struct Flushed {
    partition: usize,
    version: u64,
    keys: Keys,
    places: Vec<Place>,
    /// Those of them that were removals.
    removals: Vec<Place>,
}

impl Tables {
    pub(super) fn new(partitions: usize, memory: u64) -> Result<Self> {
        if !partitions.is_power_of_two() || partitions > 256 {
            return Err(invalid("partitions must be a power of two up to 256"));
        }
        Ok(Self {
            partitions: (0..partitions).map(|_| Partition::default()).collect(),
            sequence: AtomicU64::new(0),
            levels: OnceLock::new(),
            memory,
            conflicts: AtomicU64::new(0),
            crowded: AtomicBool::new(false),
        })
    }

    pub(super) fn len(&self) -> usize {
        self.partitions.len()
    }

    pub(super) fn memory(&self) -> u64 {
        self.memory
    }

    pub(super) fn index(&self, key: &[u8]) -> usize {
        usize::from(key.first().copied().unwrap_or(0)) * self.partitions.len() / 256
    }

    /// The partitions that keys in this nonempty range can belong to.
    pub(super) fn span(&self, begin: &[u8], end: &[u8]) -> std::ops::RangeInclusive<usize> {
        // A one-byte bound excludes everything that starts with that byte.
        let last = match end {
            [first] => self.index(&[first.saturating_sub(1)]),
            _ => self.index(end),
        };
        self.index(begin)..=last
    }

    pub(super) fn read(&self, partition: usize) -> RwLockReadGuard<'_, Table> {
        let table = self.partitions[partition].table.read();
        table.expect("partition lock")
    }

    pub(super) fn write(&self, partition: usize) -> RwLockWriteGuard<'_, Table> {
        let table = self.partitions[partition].table.write();
        table.expect("partition lock")
    }

    pub(super) fn levels(&self) -> Option<&Arc<Levels>> {
        self.levels.get()
    }

    /// Call with the table locked. Entries only leave it after the runs have
    /// them, so nothing is missing in both.
    fn cold(&self) -> Cold {
        let levels = self.levels.get().expect("an incomplete table has runs");
        Cold {
            levels: Arc::clone(levels),
            runs: levels.runs(),
        }
    }

    /// The value, and the horizon and the latest removal at that time.
    pub(super) async fn get(&self, key: &[u8]) -> Result<(Option<Value>, u64, u64)> {
        let partition = self.index(key);
        let (own, horizon, removed, cold) = {
            let table = self.read(partition);
            let own = table.entries.get(key);
            let (horizon, removed) = (table.latest, table.removed);
            let known =
                table.complete || own.is_some_and(|entry| !matches!(entry.write, Write::Max(_)));
            if known {
                let value = own.and_then(visible);
                drop(table);
                self.count(partition);
                return Ok((value, horizon, removed));
            }
            (own.cloned(), horizon, removed, self.cold())
        };
        self.count(partition);
        let key = Key::from(key);
        let below = cold
            .read(move |runs, source| run::get(runs, &key, source))
            .await?;
        let entry = match own {
            Some(entry) => Some(entry.onto(below)),
            None => below,
        };
        Ok((entry.as_ref().and_then(visible), horizon, removed))
    }

    fn count(&self, partition: usize) {
        // Only matters if something could have to leave. All readers of a
        // partition would share the counter's cache line.
        if self.crowded.load(Ordering::Relaxed) {
            self.partitions[partition]
                .reads
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Up to `want` visible entries of one partition in a range. Also returns
    /// the horizon and the latest removal.
    pub(super) async fn range(
        &self,
        partition: usize,
        begin: &[u8],
        end: &[u8],
        want: usize,
    ) -> Result<(Chunk, u64, u64)> {
        // The runs also have the other partitions.
        let first = |partition: usize| (partition * 256 / self.len()) as u8;
        let (low, high) = ([first(partition)], [first(partition + 1)]);
        let begin = begin.max(&low);
        let end = if partition + 1 == self.len() {
            end
        } else {
            end.min(&high)
        };
        if begin >= end {
            let table = self.read(partition);
            let chunk = Chunk {
                found: Vec::new(),
                next: None,
            };
            return Ok((chunk, table.latest, table.removed));
        }
        let bounds = (Bound::Included(begin), Bound::Excluded(end));
        self.count(partition);
        let (own, bound, cut, horizon, removed, cold) = {
            let table = self.read(partition);
            let (horizon, removed) = (table.latest, table.removed);
            let mut range = table.entries.range::<[u8], _>(bounds);
            if table.complete {
                let mut found = Vec::new();
                for (key, entry) in range {
                    if let Some(value) = visible(entry) {
                        found.push((Bytes::copy_from_slice(key), value));
                        if found.len() == want {
                            break;
                        }
                    }
                }
                let next = (found.len() == want).then(|| after(&found[want - 1].0));
                return Ok((Chunk { found, next }, horizon, removed));
            }
            let own: Vec<_> = range
                .by_ref()
                .take(want.saturating_add(PAGE))
                .map(|(key, entry)| (key.clone(), entry.clone()))
                .collect();
            // Nothing is known about the entries in memory behind this.
            let cut = range.next().is_some();
            let bound = match own.last() {
                Some((last, _)) if cut => after(last),
                _ => end.into(),
            };
            (own, bound, cut, horizon, removed, self.cold())
        };
        let begin = Key::from(begin);
        let chunk = cold.read(move |runs, source| {
            let mut below = Merge::visible(runs, &begin, source)?;
            let mut lower = below.next()?;
            let mut own = own.iter().peekable();
            let mut found = Vec::new();
            loop {
                let on_disk = lower.as_ref().filter(|(key, _)| *key < bound);
                let take_own = match (own.peek(), on_disk) {
                    (None, None) => break,
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (Some((ours, _)), Some((theirs, _))) => ours <= theirs,
                };
                let (key, entry) = if take_own {
                    let (key, entry) = own.next().expect("peeked");
                    let same = lower.as_ref().is_some_and(|(other, _)| other == key);
                    let older = if same {
                        let (_, older) = lower.take().expect("compared");
                        lower = below.next()?;
                        Some(older)
                    } else {
                        None
                    };
                    (key.clone(), entry.clone().onto(older))
                } else {
                    let found = lower.take().expect("compared");
                    lower = below.next()?;
                    found
                };
                if let Some(value) = visible(&entry) {
                    let next = after(&key);
                    found.push((key.into(), value));
                    if found.len() == want {
                        return Ok(Chunk {
                            found,
                            next: Some(next),
                        });
                    }
                }
            }
            let next = cut.then(|| bound.clone());
            Ok(Chunk { found, next })
        });
        Ok((chunk.await?, horizon, removed))
    }

    /// Attach the runs, and load as many partitions as fit into memory.
    pub(super) fn attach(&self, levels: Arc<Levels>) -> Result<()> {
        let runs = levels.runs();
        for partition in 0..self.len() {
            let mut table = self.write(partition);
            table.durable = true;
            // The runs can have later versions than what is replayed first.
            table.dirty.get_mut().expect("changes lock").taken = u64::MAX;
        }
        let mut full = None;
        let mut total = 0;
        let mut merge = Merge::all(&runs, true);
        while let Some((key, entry)) = done(merge.next())? {
            let partition = self.index(&key);
            total += entry.size(&key) as u64;
            if total > self.limit() {
                full = Some(partition);
                break;
            }
            self.write(partition).insert(key, entry);
        }
        for partition in full.map_or(0..0, |first| first..self.len()) {
            let mut table = self.write(partition);
            table.complete = false;
            table.entries.clear();
            table.bytes = 0;
        }
        self.levels
            .set(levels)
            .map_err(|_| invalid("a store has one set of runs"))?;
        self.share();
        Ok(())
    }

    /// Add an entry that is not in any run.
    pub(super) fn restore(&self, key: Key, entry: Entry) {
        let mut table = self.write(self.index(&key));
        table.changes().push(&key);
        table.insert(key, entry);
    }

    /// Everything up to here is in the tables now.
    /// The snapshot can have parts of the commits up to `whole`.
    pub(super) fn opened(&self, whole: u64, last: u64) {
        for partition in 0..self.len() {
            let mut table = self.write(partition);
            // A key can be missing because of a removal that is not confirmed.
            table.removed = table.removed.max(whole);
            table.latest = last;
            // Later entries are from the snapshot, so they do not count as
            // changes yet.
            table.dirty.get_mut().expect("changes lock").taken = last.max(whole);
        }
    }

    /// Memory for tables. The cache gets what they leave, and always a quarter.
    fn limit(&self) -> u64 {
        self.memory / 4 * 3
    }

    /// Returns what the tables use.
    fn share(&self) -> u64 {
        let used = (0..self.len()).map(|p| self.read(p).bytes as u64).sum();
        self.crowded
            .store(used > self.limit() / 2, Ordering::Relaxed);
        if let Some(levels) = self.levels.get() {
            levels
                .cache
                .resize(self.memory.saturating_sub(used).max(self.memory / 4));
        }
        used
    }

    /// Write a snapshot at `position`. It needs everything up to there in the
    /// tables. `settle` can stop the work after each page. It gets true once
    /// all tables were read, before the snapshot can become visible.
    pub(super) fn snapshot(
        &self,
        view: View<'_>,
        position: u64,
        epoch: u64,
        settle: impl Fn(bool) -> Result<()>,
    ) -> Result<()> {
        let levels = self.levels.get().expect("a store with a log has runs");
        let mut flushed = Vec::new();
        let written = self.write_run(&view, levels, &mut flushed, &settle);
        drop(view);
        let result = written.and_then(|(run, last)| {
            let end = (position, epoch, last.max(position));
            levels.advance(end, run)
        });
        if let Err(error) = result {
            for part in flushed {
                self.note(part.partition, part.keys);
            }
            return Err(error);
        }
        let versions: Vec<u64> = flushed.iter().map(|part| part.version).collect();
        for part in flushed {
            self.trim(part);
        }
        self.evict(&versions);
        Ok(())
    }

    pub(super) fn status(&self) -> KvStatus {
        let mut status = KvStatus {
            conflicts: self.conflicts.load(Ordering::Relaxed),
            ..KvStatus::default()
        };
        for partition in 0..self.len() {
            let table = self.read(partition);
            status.applied = status.applied.max(table.latest);
            status.memory_bytes += table.bytes as u64;
            status.cold_partitions += usize::from(!table.complete);
        }
        if let Some(levels) = self.levels.get() {
            let runs = levels.runs();
            status.files = runs.len();
            status.file_bytes = runs.iter().map(|run| run.length).sum();
        }
        status
    }

    fn note(&self, partition: usize, mut keys: Keys) {
        let mut table = self.write(partition);
        keys.pieces.append(&mut table.changes().pieces);
        *table.changes() = keys;
    }

    /// Also returns a position that nothing in the run is later than.
    fn write_run(
        &self,
        view: &View<'_>,
        levels: &Levels,
        flushed: &mut Vec<Flushed>,
        settle: &impl Fn(bool) -> Result<()>,
    ) -> Result<(Option<Arc<Run>>, u64)> {
        for partition in 0..self.len() {
            let (version, keys) = view.with(partition, |table| {
                let mut changes = table.dirty.lock().expect("changes lock");
                changes.taken = table.latest;
                (table.latest, std::mem::take(&mut changes.keys))
            });
            flushed.push(Flushed {
                partition,
                version,
                places: keys.sorted(),
                keys,
                removals: Vec::new(),
            });
        }
        let count: usize = flushed.iter().map(|part| part.places.len()).sum();
        if count == 0 {
            settle(true)?;
            return Ok((None, 0));
        }
        let (id, mut writer) = levels.create(count as u64)?;
        let mut last = 0;
        let written: Result<_> = (|| {
            for part in &mut *flushed {
                for places in part.places.chunks(PAGE) {
                    let page = view.with(part.partition, |table| {
                        let keys = places.iter().map(|place| part.keys.get(*place));
                        let entries = keys.map(|key| table.entries.get(key).cloned());
                        entries.collect::<Vec<_>>()
                    });
                    for (place, entry) in places.iter().zip(page) {
                        // Without one it was added and removed again.
                        if let Some(entry) = entry {
                            last = last.max(entry.version);
                            if matches!(entry.write, Write::Clear) {
                                part.removals.push(*place);
                            }
                            writer.add(part.keys.get(*place), &entry)?;
                        }
                    }
                    settle(false)?;
                }
            }
            let run = (writer.entries > 0)
                .then(|| writer.finish(id))
                .transpose()?;
            settle(true)?;
            Ok(run)
        })();
        if !matches!(written, Ok(Some(_))) {
            levels.abandon(id);
        }
        Ok((written?, last))
    }

    /// Drop what does not have to be in memory any more.
    fn trim(&self, part: Flushed) {
        // Only this thread changes whether a table is complete.
        let complete = self.read(part.partition).complete;
        let places = if complete { part.removals } else { part.places };
        for places in places.chunks(PAGE) {
            let mut table = self.write(part.partition);
            for place in places {
                let key = part.keys.get(*place);
                let leaves = table.entries.get(key).is_some_and(|entry| {
                    let needed = complete && !matches!(entry.write, Write::Clear);
                    entry.version <= part.version && !needed
                });
                if leaves {
                    table.remove(key);
                    table.dropped = table.dropped.max(part.version);
                }
            }
        }
    }

    /// Give up partitions until the others fit. Everything up to these
    /// versions has to be on disk.
    fn evict(&self, versions: &[u64]) {
        let mut used = self.share();
        let mut choice: Vec<(u64, usize)> = Vec::new();
        for (index, partition) in self.partitions.iter().enumerate() {
            let reads = partition.reads.load(Ordering::Relaxed);
            partition.reads.store(reads / 2, Ordering::Relaxed);
            let table = self.read(index);
            if table.complete && !table.entries.is_empty() {
                let size = (table.bytes as u64 >> 10) + 1;
                choice.push((reads.saturating_mul(1 << 10) / size, index));
            }
        }
        if used <= self.limit() {
            return;
        }
        choice.sort_unstable();
        for (_, partition) in choice {
            if used <= self.limit() {
                break;
            }
            let mut table = self.write(partition);
            used = used.saturating_sub(table.bytes as u64);
            let mut old = std::mem::take(&mut table.entries);
            table.bytes = 0;
            let dirty = std::mem::take(table.changes());
            for place in dirty.sorted() {
                if let Some((key, entry)) = old.remove_entry(dirty.get(place)) {
                    table.insert(key, entry);
                }
            }
            *table.changes() = dirty;
            table.complete = false;
            table.dropped = table.dropped.max(versions[partition]);
            used += table.bytes as u64;
            drop(table);
            // Takes a while for a large one.
            drop(old);
        }
        self.share();
    }

    #[cfg(test)]
    pub(super) fn dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        // A snapshot can move entries from the tables to the runs.
        let tables: Vec<_> = (0..self.len()).map(|p| self.read(p)).collect();
        let mut all: BTreeMap<Key, Entry> = BTreeMap::new();
        if let Some(levels) = self.levels.get() {
            let mut merge = Merge::all(&levels.runs(), true);
            while let Some((key, entry)) = done(merge.next()).unwrap() {
                all.insert(key, entry);
            }
        }
        for (partition, table) in tables.iter().enumerate() {
            if table.complete {
                all.retain(|key, _| self.index(key) != partition);
            }
            for (key, entry) in &table.entries {
                let older = all.remove(key);
                all.insert(key.clone(), entry.clone().onto(older));
            }
        }
        all.into_iter()
            .filter_map(|(key, entry)| Some((key.to_vec(), visible(&entry)?.1.to_vec())))
            .collect()
    }
}
