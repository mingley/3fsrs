use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, FeatureFlags, NodeId, Result, StatusCode,
    ThreeFsError,
};
use threefs_net::Transport;
use threefs_proto::{MessagePacket, RawPayload};
use tokio::sync::RwLock;

use crate::forget::{self, Floors};
use crate::gates::KeyGates;
use crate::room::Budget;
use crate::value::{self, Content, Guard, Mutation, Outcome, RequestId, Versioned};
use crate::wire::{
    self, Image, MAX_IMAGE, MAX_PAGE, Manifest, Outline, PatchStep, ReadPart, Reply, Request,
    Stamp, Summary, View,
};
use crate::{ListPage, ListQuery, ReadRange, batch};

/// A single coordinator for an ordered set of durable replicas. Share this
/// instance between writers. Never attach an empty or stale disk as a serving
/// peer. Quiesce the old coordinator and resync replacements before admission.
///
/// Writes for a key serialize until the head is clean. Reads remain concurrent
/// during propagation. Maintenance takes the exclusive guard for a stable scan.
pub struct Chain<T> {
    chain: ChainId,
    epoch: ChainVersion,
    peers: Vec<NodeId>,
    transport: T,
    via_head: bool,
    /// The head handles patches. True wherever sessions have been set up to
    /// forward, even for a single member.
    patches: bool,
    /// The tail stages writes too, because it feeds a replica behind it.
    tail_stages: bool,
    /// A member that catches up behind the tail. It holds recent writes.
    syncing: Option<NodeId>,
    serial: KeyGates,
    maintenance: RwLock<()>,
    next: AtomicU64,
    /// The largest image that every member can store.
    limit: AtomicUsize,
    pub(crate) floors: Floors,
    /// Whether they have slots left.
    pub(crate) room: Budget,
}

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

fn conflict(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::TransactionConflict, reason)
}

/// Some members may have staged the write already.
fn undecided(error: ThreeFsError) -> ThreeFsError {
    match error.code() {
        StatusCode::NoSpace | StatusCode::Internal | StatusCode::ChecksumMismatch => {
            ThreeFsError::new(StatusCode::Unavailable, error.to_string())
        }
        _ => error,
    }
}

fn diverged() -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, "replica differs from tail")
}

impl<T: Transport> Chain<T> {
    /// Supply the head first and the tail last. A one-member chain is valid.
    pub fn new(
        chain: ChainId,
        epoch: ChainVersion,
        peers: Vec<NodeId>,
        transport: T,
    ) -> Result<Self> {
        if epoch.get() == 0
            || peers.is_empty()
            || peers.iter().collect::<BTreeSet<_>>().len() != peers.len()
        {
            return Err(invalid(
                "expected a nonzero epoch and distinct, nonempty chain members",
            ));
        }
        Ok(Self {
            chain,
            epoch,
            peers,
            transport,
            via_head: false,
            patches: false,
            tail_stages: false,
            syncing: None,
            serial: KeyGates::default(),
            maintenance: RwLock::new(()),
            next: AtomicU64::new(1),
            limit: AtomicUsize::new(MAX_IMAGE),
            floors: Floors::default(),
            room: Budget::default(),
        })
    }

    /// Use only with sessions that have installed successor links. Raw
    /// replicas refuse forwarding requests instead of acknowledging a stage.
    pub(crate) fn with_forwarding(mut self) -> Self {
        self.via_head = self.peers.len() > 1;
        self.patches = true;
        self
    }

    /// Like [`Self::with_forwarding`], for a chain whose tail has a successor
    /// that catches up. That tail holds intents and forwards them as well.
    pub(crate) fn with_syncing_successor(mut self, successor: NodeId) -> Self {
        self.syncing = Some(successor);
        self.via_head = true;
        self.patches = true;
        self.tail_stages = true;
        self
    }

    /// Refuse larger images before any member stages them.
    pub(crate) fn set_limit(&self, bytes: usize) {
        self.limit.store(bytes.min(MAX_IMAGE), Ordering::SeqCst);
    }

    pub(crate) fn peers(&self) -> &[NodeId] {
        &self.peers
    }

    /// Excludes maintenance.
    pub(crate) async fn serving(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.maintenance.read().await
    }

    /// Send a request that concerns no key in particular.
    pub(crate) async fn tell(&self, peer: NodeId, request: Request) -> Result<()> {
        let packet = request.packet(self.chain, self.epoch, &ChunkId::new(b"_"), 0)?;
        self.ack(peer, packet).await
    }

    fn tail(&self) -> NodeId {
        *self.peers.last().unwrap()
    }

    async fn rpc(&self, peer: NodeId, id: &ChunkId, request: Request) -> Result<Reply> {
        let packet = request.packet(self.chain, self.epoch, id, 0)?;
        self.send(peer, packet).await
    }

    async fn send(&self, peer: NodeId, mut packet: MessagePacket) -> Result<Reply> {
        packet.header.request_id = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| ThreeFsError::new(StatusCode::Unavailable, "chain RPC IDs exhausted"))?;
        let header = packet.header;
        let response = self.transport.call(peer, packet).await?;
        if !response.header.is_response_to(&header) {
            return Err(invalid("mismatched chain response"));
        }
        Reply::decode(&response)
    }

    async fn view(&self, at: NodeId, id: &ChunkId, op: Request) -> Result<View> {
        let Reply::View(view) = self.rpc(at, id, op).await? else {
            return Err(invalid("expected replica view"));
        };
        if at == self.tail() && !self.tail_stages && view.pending.is_some() {
            return Err(conflict("tail cannot contain pending writes"));
        }
        Ok(view)
    }

    async fn ack(&self, at: NodeId, packet: MessagePacket) -> Result<()> {
        match self.send(at, packet).await? {
            Reply::Ack => Ok(()),
            _ => Err(invalid("expected mutation acknowledgement")),
        }
    }

    // On any ambiguous failure, leave the intent durable at the head. A new
    // writer must finish this exact image before advancing the version.
    async fn propagate(
        &self,
        id: &ChunkId,
        version: ChunkVer,
        body: RawPayload,
        staged_head: bool,
    ) -> Result<()> {
        if self.via_head {
            // Replaying the head stage is intentional during recovery. The
            // receiver verifies an existing intent before resuming the chain.
            return self.ack(self.peers[0], wire::forward_packet(body)).await;
        }
        let (stage, publish) = wire::stage_packets(body);
        let predecessors = &self.peers[..self.peers.len() - 1];
        for &peer in predecessors.iter().skip(usize::from(staged_head)) {
            self.ack(peer, stage.clone()).await?;
        }
        // The atomic put at the tail is the write's linearization point.
        self.ack(self.tail(), publish).await?;
        if !predecessors.is_empty() {
            let commit = Request::Commit(version).packet(self.chain, self.epoch, id, 0)?;
            for &peer in predecessors.iter().rev() {
                match self.ack(peer, commit.clone()).await {
                    Err(error) if error.code() == StatusCode::ChecksumMismatch => {
                        let mut restore = stage.clone();
                        Request::stage_as_restore(&mut restore);
                        self.ack(peer, restore).await?;
                    }
                    result => result?,
                }
            }
        }
        Ok(())
    }

    async fn finish_pending(&self, id: &ChunkId, head: View) -> Result<Option<Image>> {
        let Some(image) = head.pending else {
            return Ok(head.committed);
        };
        let previous = head.committed.map(|old| old.version);
        self.finish(id, previous, image).await.map(Some)
    }

    /// Push an intent of the head through the chain. It replaces the committed
    /// image, so only the version of that one matters.
    async fn finish(
        &self,
        id: &ChunkId,
        previous: Option<ChunkVer>,
        image: Image,
    ) -> Result<Image> {
        if self.peers[0] == self.tail() && !self.tail_stages {
            return Err(conflict("tail cannot contain pending writes"));
        }
        // The members know whether it may skip versions.
        if previous >= Some(image.version) {
            return Err(conflict("pending image is not the newest"));
        }
        value::check(&image)?;
        let body = image.body(self.chain, self.epoch, id)?;
        self.propagate(id, image.version, body, true).await?;
        Ok(image)
    }

    /// What the head holds. If its committed image is damaged, find out the
    /// version and whether an intent survives.
    async fn head_state(&self, id: &ChunkId, query: Request) -> Result<Reply> {
        match self.state(self.peers[0], id, query).await? {
            Reply::DamagedIntent { committed, intent } => {
                // As if its bytes were still here. The head decided on them,
                // so it does not matter whether they were published.
                let image = self.find_intact(id, intent).await?;
                Ok(match committed {
                    Some(version) => Reply::Damaged {
                        version,
                        pending: Some(image),
                    },
                    None => Reply::View(View {
                        committed: None,
                        pending: Some(image),
                    }),
                })
            }
            reply => Ok(reply),
        }
    }

    async fn state(&self, at: NodeId, id: &ChunkId, query: Request) -> Result<Reply> {
        match self.rpc(at, id, query).await {
            Err(error) if error.code() == StatusCode::ChecksumMismatch => {
                self.rpc(at, id, Request::Assess).await
            }
            reply => reply,
        }
    }

    /// Ask the other members for the bytes of the head's damaged intent.
    async fn find_intact(&self, id: &ChunkId, intent: Stamp) -> Result<Image> {
        for &peer in self.peers[1..].iter().chain(&self.syncing).rev() {
            let (committed, pending) = match self.state(peer, id, Request::Inspect).await {
                Ok(Reply::View(view)) => (view.committed, view.pending),
                Ok(Reply::Damaged { pending, .. }) => (None, pending),
                // Another member may still have it.
                _ => continue,
            };
            let mut images = committed.into_iter().chain(pending);
            if let Some(image) = images.find(|image| intent.matches(image)) {
                return Ok(image);
            }
        }
        Err(value::damaged())
    }

    /// Finish a possibly interrupted write. Replaying the same version is
    /// safe even if the original tail or reverse acknowledgement was lost.
    pub async fn recover(&self, id: &ChunkId) -> Result<()> {
        let _serving = self.maintenance.read().await;
        let _key = self.serial.lock(id).await;
        match self.head_state(id, Request::Inspect).await? {
            Reply::View(head) => self.finish_pending(id, head).await.map(drop),
            Reply::Damaged {
                version,
                pending: Some(image),
            } => self.finish(id, Some(version), image).await.map(drop),
            Reply::Damaged { .. } => Err(value::damaged()),
            _ => Err(invalid("expected head state")),
        }
    }

    /// Ambiguous errors must be retried with the original request and mutation.
    /// Deduplication is scoped to one key, client, and channel.
    pub async fn update(
        &self,
        id: &ChunkId,
        request: RequestId,
        op: Mutation,
        flags: FeatureFlags,
    ) -> Result<ChunkVer> {
        self.update_if(id, request, Guard::Any, op, flags).await
    }

    /// Like [`Self::update`], but only if `guard` holds for the state that
    /// the mutation would replace. Fails with `PreconditionFailed` otherwise.
    /// Retry an ambiguous error with the same guard as well. With
    /// deduplication skipped, a retry of a write that took effect sees its own
    /// new version and fails the guard. [`Guard`] describes what applies to a
    /// key whose stored image is damaged.
    pub async fn update_if(
        &self,
        id: &ChunkId,
        request: RequestId,
        guard: Guard,
        op: Mutation,
        flags: FeatureFlags,
    ) -> Result<ChunkVer> {
        let _serving = self.maintenance.read().await;
        let _key = self.serial.lock(id).await;
        // Until it is clear that this does not create a value.
        let (creating, floor) = self.floors.enter();
        let mut creating = Some(creating);
        let mut first = None;
        if let Mutation::Write { offset, data } = &op
            && self.patches
            && value::may_be_patch(data.len())
        {
            // A small change of a large image travels alone, if possible.
            let ask = Request::Outline {
                offset: *offset,
                len: data.len() as u32,
            };
            match self.head_state(id, ask).await? {
                Reply::Outline(old) => {
                    creating = None;
                    let patched = self.patch(id, &old, request, guard, &op, flags);
                    if let Some(version) = patched.await? {
                        return Ok(version);
                    }
                    // Nothing has changed, so go on with complete images.
                }
                reply => first = Some(reply),
            }
        }
        // Build the next image inside the request that will carry it.
        let prefix = wire::image_prefix(self.chain, self.epoch, id)?;
        let overhead = prefix.len() + 8;
        let mut replaced = 0;
        let mut damaged = false;
        let state = match first {
            Some(reply) => reply,
            None => {
                let query = op.coverage();
                let query = query.map_or(Request::Inspect, Request::InspectWrite);
                self.head_state(id, query).await?
            }
        };
        let outcome = match state {
            Reply::Covered(old) => {
                creating = None;
                replaced = value::stored_len(&old);
                value::draft_covered(&old, prefix, request, guard, &op, flags)?
            }
            Reply::View(head) => {
                let previous = self.finish_pending(id, head).await?;
                replaced = previous.as_ref().map_or(0, |image| image.bytes.len());
                let previous = forget::lift(previous, floor);
                if previous.as_ref().is_some_and(|p| !value::is_tombstone(p)) {
                    creating = None;
                }
                value::draft(previous.as_ref(), prefix, request, guard, &op, flags)?
            }
            Reply::Damaged {
                version,
                pending: Some(image),
            } => {
                let current = self.finish(id, Some(version), image).await?;
                replaced = current.bytes.len();
                value::draft(Some(&current), prefix, request, guard, &op, flags)?
            }
            Reply::Damaged { version, .. } => {
                damaged = true;
                value::draft_damaged(version, prefix, request, guard, &op, flags)?
            }
            _ => return Err(invalid("expected head state")),
        };
        match outcome {
            Outcome::Duplicate(version) => Ok(version),
            Outcome::Update(next) => {
                let size = next.body.len() - overhead;
                self.check_size(size)?;
                if damaged {
                    // Its size is lost. It frees something.
                    replaced = size;
                }
                let permit = self.room.admit(size, replaced, op == Mutation::Remove)?;
                self.propagate(id, next.version, next.body.into(), false)
                    .await
                    .map_err(undecided)?;
                permit.complete();
                drop(creating);
                Ok(next.version)
            }
        }
    }

    fn check_size(&self, size: usize) -> Result<()> {
        let limit = self.limit.load(Ordering::SeqCst);
        if size > limit {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                format!("chunk needs {size} bytes, but slots of this chain hold {limit}"),
            ));
        }
        Ok(())
    }

    /// Try to send a write as a patch of the image that the head has. `None` if
    /// that has changed nothing.
    async fn patch(
        &self,
        id: &ChunkId,
        old: &Outline,
        request: RequestId,
        guard: Guard,
        op: &Mutation,
        flags: FeatureFlags,
    ) -> Result<Option<ChunkVer>> {
        let patch = match value::draft_patch(old, request, guard, op, flags)? {
            Outcome::Duplicate(version) => return Ok(Some(version)),
            Outcome::Update(None) => return Ok(None),
            Outcome::Update(Some(patch)) => patch,
        };
        self.check_size(patch.len as usize)?;
        // Now and then a member writes the chunk whole instead. That gives back
        // what the patches before took.
        let permit = self.room.admit(patch.size(), 0, false)?;
        let version = patch.version;
        let forward = Request::Patch(PatchStep::Forward, patch);
        match self
            .rpc(self.peers[0], id, forward)
            .await
            .map_err(undecided)?
        {
            Reply::Ack => {
                permit.complete();
                Ok(Some(version))
            }
            Reply::Unpatched => Ok(None),
            _ => Err(invalid("expected mutation acknowledgement")),
        }
    }

    /// Read clean data locally at the selected replica. If that replica has
    /// staged a write, only the tail can decide which version is visible.
    /// A sealed key fails with `InvalidArgument`.
    pub async fn read(&self, at: NodeId, id: &ChunkId) -> Result<Option<Bytes>> {
        self.read_versioned(at, id).await?.into_data()
    }

    /// Like [`Self::read`], with the version and for any kind of content.
    pub async fn read_versioned(&self, at: NodeId, id: &ChunkId) -> Result<Versioned> {
        if !self.peers.contains(&at) {
            return Err(invalid("read outside the serving chain"));
        }
        let _serving = self.maintenance.read().await;
        let image = match self.rpc(at, id, Request::Read).await? {
            Reply::Visible(image) => image,
            Reply::Dirty(minimum) if at != self.tail() => {
                let Reply::Visible(image) = self.rpc(self.tail(), id, Request::Read).await? else {
                    return Err(conflict("tail cannot contain pending writes"));
                };
                if image.as_ref().map(|current| current.version) < minimum {
                    return Err(diverged());
                }
                image
            }
            _ => return Err(invalid("expected a clean read or a non-tail redirect")),
        };
        image.as_ref().map_or(
            Ok(Versioned {
                version: ChunkVer(0),
                content: Content::Absent,
            }),
            value::open,
        )
    }

    async fn fetch_list(&self, at: NodeId, query: &ListQuery, audit: bool) -> Result<Reply> {
        // The common key only has to be valid.
        let request = Request::List {
            query: query.clone(),
            audit,
        };
        let reply = self.rpc(at, &ChunkId::new(b"_"), request).await?;
        if let Reply::Listing(page) = &reply {
            query.check(page, audit)?;
        }
        Ok(reply)
    }

    /// List keys in order at the selected replica, a page at a time, without
    /// holding up writes. Follow [`ListPage::next`] until it is `None`. A page
    /// can be empty before that, for example within a run of tombstones.
    ///
    /// Every row is a committed state, as [`Self::read`] would see it. If any
    /// key of the page has a write in flight at the replica, the tail answers
    /// for the whole page instead. A new key appears once its first write
    /// commits at the tail. Tombstones are skipped unless requested. A key whose
    /// stored image is damaged at the answering replica is listed as such.
    ///
    /// A page returns at most `limit` rows, examines at most
    /// [`crate::MAX_LIST_ROWS`] keys and stops early after about 1 MiB of rows
    /// or 8 MiB read from disk. A replica has to read the complete stored
    /// image of each key whose header is not in its cache, so listing large
    /// cold values costs as much as reading them.
    pub async fn list(&self, at: NodeId, query: &ListQuery) -> Result<ListPage> {
        if !self.peers.contains(&at) {
            return Err(invalid("list outside the serving chain"));
        }
        query.validate()?;
        let _serving = self.maintenance.read().await;
        let floors = match self.fetch_list(at, query, false).await? {
            Reply::Listing(page) => return Ok(page),
            Reply::Unsettled(floors) if at != self.tail() => floors,
            Reply::Unsettled(_) => return Err(conflict("tail cannot contain pending writes")),
            _ => return Err(invalid("expected a listing")),
        };
        // Audit tombstones as well to check that no version regressed.
        let Reply::Listing(mut page) = self.fetch_list(self.tail(), query, true).await? else {
            return Err(conflict("tail cannot contain pending writes"));
        };
        for (id, floor) in &floors {
            let examined = page.next.as_ref().is_none_or(|n| !query.precedes(n, id));
            let row = page.entries.iter().find(|row| row.id == *id);
            if examined && row.is_none_or(|row| row.version < *floor) {
                return Err(diverged());
            }
        }
        page.entries.retain(|row| query.selects(&row.state));
        Ok(page)
    }

    async fn fetch_ranges(&self, at: NodeId, ranges: &[ReadRange]) -> Result<Vec<ReadPart>> {
        let request = Request::ReadBatch(ranges.to_vec());
        let Reply::Batch(parts) = self.rpc(at, &ranges[0].id, request).await? else {
            return Err(invalid("expected a batch of read results"));
        };
        batch::check_reply(ranges, &parts)?;
        Ok(parts)
    }

    /// Read 1..=[`crate::MAX_BATCH_READS`] ranges totalling at most
    /// [`crate::MAX_VALUE`] bytes. Results follow input order. An absent or
    /// deleted key yields `None`. A live key at or past EOF yields empty bytes.
    ///
    /// Each key is read at one version. Different keys can linearize at
    /// different times. All dirty keys share a single follow-up RPC to
    /// the tail. Any failure rejects the entire result, including a sealed
    /// key, which fails with `InvalidArgument`.
    pub async fn read_batch(&self, at: NodeId, ranges: &[ReadRange]) -> Result<Vec<Option<Bytes>>> {
        self.gather(at, ranges, Versioned::into_data).await
    }

    /// Like [`Self::read_batch`], with the version of each key and for any
    /// kind of content. Ranges do not apply to a sealed key, which yields its
    /// complete descriptor. Descriptors do not count towards the byte limit.
    pub async fn read_batch_versioned(
        &self,
        at: NodeId,
        ranges: &[ReadRange],
    ) -> Result<Vec<Versioned>> {
        self.gather(at, ranges, Ok).await
    }

    async fn gather<R>(
        &self,
        at: NodeId,
        ranges: &[ReadRange],
        finish: impl Fn(Versioned) -> Result<R>,
    ) -> Result<Vec<R>> {
        if !self.peers.contains(&at) {
            return Err(invalid("read outside the serving chain"));
        }
        let plan = batch::Plan::new(ranges)?;
        let _serving = self.maintenance.read().await;
        let mut parts = self.fetch_ranges(at, &plan.ranges).await?;
        let dirty: Vec<_> = plan
            .ranges
            .iter()
            .zip(&parts)
            .filter(|(_, part)| matches!(part, ReadPart::Dirty(_)))
            .map(|(range, _)| range.clone())
            .collect();
        if !dirty.is_empty() {
            if at == self.tail() {
                return Err(conflict("tail cannot contain pending writes"));
            }
            let answers = self.fetch_ranges(self.tail(), &dirty).await?;
            batch::resolve(&mut parts, answers)?;
        }
        plan.scatter(&parts, finish)
    }

    async fn page(
        &self,
        at: NodeId,
        start: Option<ChunkId>,
    ) -> Result<(Vec<ChunkId>, Option<ChunkId>)> {
        let scan = Request::Scan {
            start: start.clone(),
            limit: MAX_PAGE,
        };
        let Reply::Page { ids, next } = self.rpc(at, &ChunkId::new(b"_"), scan).await? else {
            return Err(invalid("expected scan page"));
        };
        if let Some(start) = start
            && ids.first() != Some(&start)
        {
            return Err(conflict("scan changed during maintenance"));
        }
        Ok((ids, next))
    }

    async fn manifest(&self, peer: NodeId, start: Option<&ChunkId>) -> Result<Manifest> {
        let scan = Request::Scrub {
            start: start.cloned(),
        };
        let Reply::Manifest(page) = self.rpc(peer, &ChunkId::new(b"_"), scan).await? else {
            return Err(invalid("expected scrub page"));
        };
        if let Some(first) = start
            && page.rows.front().map(|row| &row.id) != Some(first)
        {
            return Err(conflict("scrub cursor changed during maintenance"));
        }
        if page.rows.iter().any(|row| row.digest == Summary::DAMAGED) {
            return Err(value::damaged());
        }
        Ok(page)
    }

    /// Read and CRC-check the physical data on every replica. Compare SHA-256
    /// digests of complete images, including tombstones and retry receipts.
    /// A dirty key requires recovery before a clean scrub can pass.
    /// Drain detached handlers after a timeout or cancelled call. The
    /// maintenance guard excludes live callers but cannot revoke sent RPCs.
    pub async fn verify(&self) -> Result<usize> {
        let _maintenance = self.maintenance.write().await;
        let mut count = 0;
        let mut start = None;
        loop {
            let canonical = self.manifest(self.tail(), start.as_ref()).await?;
            for &peer in &self.peers[..self.peers.len() - 1] {
                // Page boundaries depend only on the ordered keys. Matching
                // rows and the next cursor also rules out extra records.
                if self.manifest(peer, start.as_ref()).await? != canonical {
                    return Err(diverged());
                }
            }
            count += canonical.rows.len();
            start = canonical.next;
            if start.is_none() {
                return Ok(count);
            }
        }
    }

    /// Install missing or older records from the authoritative tail.
    /// Refuse to roll back, discard extra keys, or mask checksum failures.
    /// Returns the number of images installed, so a retry can report zero.
    /// Drain detached handlers and resolve pending writes before repair.
    /// For a local replacement use [`crate::LocalChain::resync`].
    pub async fn resync(&self, at: NodeId) -> Result<usize> {
        if !self.peers.contains(&at) || at == self.tail() {
            return Err(invalid("resync needs a non-tail member"));
        }
        let _maintenance = self.maintenance.write().await;
        // Never let a repair promote the head ahead of a dirty middle or
        // admit a replacement while a late tail publication is possible.
        // Inspect even pending-only keys, absent from the tail's index.
        for &peer in &self.peers[..self.peers.len() - 1] {
            self.count_clean(peer).await?;
        }
        self.reconcile(at).await
    }

    async fn count_clean(&self, peer: NodeId) -> Result<usize> {
        let mut seen = 0;
        let mut start = None;
        loop {
            let (ids, next) = self.page(peer, start).await?;
            seen += ids.len();
            let Some(cursor) = next else { return Ok(seen) };
            start = Some(cursor);
        }
    }

    async fn install(&self, at: NodeId, expected: Summary) -> Result<()> {
        // Re-read only missing or older images. Check the fetched bytes
        // against the manifest before installing a possibly newer version.
        let image = self
            .view(self.tail(), &expected.id, Request::Verify)
            .await?
            .committed
            .ok_or_else(diverged)?;
        if image.version != expected.version || image.digest() != expected.digest {
            return Err(conflict("tail image changed during repair"));
        }
        let install = Request::Install(image).packet(self.chain, self.epoch, &expected.id, 0)?;
        self.ack(at, install).await
    }

    async fn reconcile(&self, at: NodeId) -> Result<usize> {
        // The destination may be sparse. Merge two separately paged, sorted
        // streams. All installs land strictly before the destination's next
        // unconsumed key and cannot reappear later in the scan.
        let mut local = self.manifest(at, None).await?;
        let mut start = None;
        let mut installed = 0;
        let mut count = 0;
        loop {
            let source = self.manifest(self.tail(), start.as_ref()).await?;
            count += source.rows.len();
            for row in source.rows {
                if local.rows.is_empty()
                    && let Some(cursor) = &local.next
                {
                    local = self.manifest(at, Some(cursor)).await?;
                }
                if let Some(current) = local.rows.front() {
                    if current.id < row.id {
                        return Err(diverged());
                    }
                    if current.id == row.id {
                        if current.version > row.version {
                            return Err(ThreeFsError::new(
                                StatusCode::VersionMismatch,
                                "refusing to roll back a newer replica",
                            ));
                        }
                        if current.version == row.version {
                            if current.digest != row.digest {
                                return Err(diverged());
                            }
                            local.rows.pop_front();
                            continue;
                        }
                        local.rows.pop_front();
                    }
                }
                self.install(at, row).await?;
                installed += 1;
            }
            start = source.next;
            if start.is_none() {
                break;
            }
        }
        if !local.rows.is_empty() || local.next.is_some() || self.count_clean(at).await? != count {
            return Err(diverged());
        }
        Ok(installed)
    }
}
