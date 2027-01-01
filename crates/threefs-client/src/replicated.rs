//! [`FileStore`] on replicated chains, including values that erasure coding moved into stripes.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use threefs_core::{
    ChainId, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError,
};
use threefs_ec::{Chains, Change, Descriptor, EcStore, Row, RowState, Sealed, State};
use threefs_net::{TcpMesh, Transport};
use threefs_proto::services::{ChainSpace, FilesystemStats};
use threefs_storage::{
    Chain, Content, EntryState, Guard, ListEntry, ListPage, ListQuery, LocalChain, MAX_LIST_ROWS,
    MAX_VALUE, Mutation, ReadRange, RequestId, Versioned as Stored,
};
use tokio::time::Instant;

use crate::store::{ChunkStore, Decision, Expect, FileStore, Surveyed, Task, Versioned, join_all};
use crate::stripes::StripeLayouts;

/// Why an update has no result.
#[derive(Debug)]
pub struct Failed {
    pub error: ThreeFsError,
    /// The update certainly had no effect and never will. Otherwise it may
    /// have applied, or may still apply.
    pub harmless: bool,
}

/// How a [`ChainStore`] reaches chains. Each call is one attempt.
pub trait Coordinators: Send + Sync {
    /// Whether an update that returned an error may still apply afterwards.
    /// Then every update has to name the version that it replaces.
    const DELAYED: bool;

    fn available(&self, chain: ChainId) -> bool;

    /// Attempts at a read before a pause makes sense.
    fn choices(&self, chain: ChainId) -> Result<usize>;

    /// `turn` spreads reads over the replicas. The next turn must ask a
    /// different one, unless a single attempt already tries all of them.
    fn read(
        &self,
        chain: ChainId,
        turn: usize,
        ranges: &[ReadRange],
    ) -> impl Future<Output = Result<Vec<Stored>>> + Send;

    fn list(
        &self,
        chain: ChainId,
        turn: usize,
        query: &ListQuery,
    ) -> impl Future<Output = Result<ListPage>> + Send;

    /// Room of the fullest replica.
    fn space(&self, chain: ChainId) -> impl Future<Output = Result<ChainSpace>> + Send;

    /// Without a retry receipt.
    fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        guard: Guard,
        op: Mutation,
    ) -> impl Future<Output = std::result::Result<ChunkVer, Failed>> + Send;
}

/// One chain and its members in order.
pub trait Replicas: Send + Sync {
    type Transport: Transport;

    fn chain(&self) -> &Chain<Self::Transport>;
    fn peers(&self) -> Vec<NodeId>;
    /// Room of the fullest replica.
    fn space(&self) -> Result<ChainSpace>;
}

impl Replicas for LocalChain {
    type Transport = TcpMesh;

    fn chain(&self) -> &Chain<TcpMesh> {
        self.chain()
    }

    fn peers(&self) -> Vec<NodeId> {
        self.route().peers.to_vec()
    }

    fn space(&self) -> Result<ChainSpace> {
        self.space()
    }
}

impl<T: Transport> Replicas for (Chain<T>, Vec<NodeId>) {
    type Transport = T;

    fn chain(&self) -> &Chain<T> {
        &self.0
    }

    fn peers(&self) -> Vec<NodeId> {
        self.1.clone()
    }

    fn space(&self) -> Result<ChainSpace> {
        Err(ThreeFsError::unimplemented(
            "free space of a chain without access to its disks",
        ))
    }
}

/// Chains whose only coordinators run in this process.
pub struct InProcess<C>(BTreeMap<ChainId, Arc<C>>);

impl<C: Replicas> InProcess<C> {
    fn chain(&self, id: ChainId) -> Result<&C> {
        self.0.get(&id).map(|chain| &**chain).ok_or_else(|| {
            ThreeFsError::new(StatusCode::VersionMismatch, format!("no chain {id:?} here"))
        })
    }

    fn peer(chain: &C, turn: usize) -> Result<NodeId> {
        let peers = chain.peers();
        if peers.is_empty() {
            return Err(ThreeFsError::new(StatusCode::Unavailable, "empty chain"));
        }
        Ok(peers[turn % peers.len()])
    }
}

impl<C: Replicas> Coordinators for InProcess<C> {
    const DELAYED: bool = false;

    fn available(&self, chain: ChainId) -> bool {
        self.0.contains_key(&chain)
    }

    fn choices(&self, chain: ChainId) -> Result<usize> {
        Ok(self.chain(chain)?.peers().len())
    }

    async fn read(&self, chain: ChainId, turn: usize, ranges: &[ReadRange]) -> Result<Vec<Stored>> {
        let chain = self.chain(chain)?;
        let at = Self::peer(chain, turn)?;
        chain.chain().read_batch_versioned(at, ranges).await
    }

    async fn list(&self, chain: ChainId, turn: usize, query: &ListQuery) -> Result<ListPage> {
        let chain = self.chain(chain)?;
        chain.chain().list(Self::peer(chain, turn)?, query).await
    }

    async fn space(&self, chain: ChainId) -> Result<ChainSpace> {
        self.chain(chain)?.space()
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        guard: Guard,
        op: Mutation,
    ) -> std::result::Result<ChunkVer, Failed> {
        let chain = self.chain(chain).map_err(|error| Failed {
            error,
            harmless: true,
        })?;
        // Unused without receipts.
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(1),
        };
        let flags = FeatureFlags::SKIP_DEDUPLICATION;
        let result = chain.chain().update_if(id, request, guard, op, flags).await;
        result.map_err(|error| Failed {
            error,
            harmless: false,
        })
    }
}

/// Chains by ID. Reads rotate over the replicas and pass over failed ones.
/// Failed calls are repeated for a limited time.
///
/// Updates leave no retry receipts, because a chunk has room for only 256
/// clients in its lifetime. If an update can be delayed on its way, it names
/// the version that it replaces instead, so that it applies at most once and
/// never after a later update. The last version of recently written chunks is
/// remembered. A wrong one costs another round trip.
///
/// After a lost reply, a guarded update counts as applied if the key holds
/// exactly what it would have left behind. Someone else may have written the
/// same value. Values that must tell their writers apart have to differ.
///
/// An unguarded write whose reply was lost is repeated if its bytes are not
/// there. If it had applied, and another client then overwrote the same bytes
/// while this call was still in progress, the repetition puts them back.
///
/// Values that erasure coding moved into stripes read like any other, also
/// with fragments missing. A partial write brings the value back first. The
/// chains of the fragments must be here as well.
pub struct ChainStore<B> {
    values: EcStore<Group<B>>,
    stripes: StripeLayouts,
}

/// A [`ChainStore`] over coordinators in this process.
pub type ReplicatedStore<C> = ChainStore<InProcess<C>>;

struct Group<B> {
    backend: B,
    retry_for: Duration,
    turn: AtomicUsize,
    versions: Mutex<HashMap<(ChainId, ChunkId), ChunkVer>>,
}

/// Versions to remember. All are forgotten when there are more.
const VERSIONS: usize = 1 << 16;
/// Times that a value may turn into a stripe again during one partial write.
const RESTORES: usize = 8;
/// Stripes of one batch that are read at the same time.
const STRIPES: usize = 16;
/// How long to wait for one fragment of a stripe before the others replace it.
const FRAGMENT: Duration = Duration::from_millis(500);
/// How long the fragments of a new stripe may take before the value is
/// replicated instead.
const PREPARE: Duration = Duration::from_secs(3);
/// Chains that are asked for their free space at the same time.
const SPACES: usize = 32;

tokio::task_local! {
    /// When the running operation gives up. Each of its steps repeats by
    /// itself, and together they may not take longer.
    static END: Instant;
}

/// Run an operation with a common end for all its steps. The steps are deeply
/// nested, and on the heap they stay out of the futures of all callers.
fn bounded<T>(limit: Duration, operation: impl Future<Output = T>) -> impl Future<Output = T> {
    END.scope(Instant::now() + time_left(limit), Box::pin(operation))
}

/// How long a step may repeat, at most `limit`.
pub(crate) fn time_left(limit: Duration) -> Duration {
    END.try_with(|end| end.saturating_duration_since(Instant::now()))
        .map_or(limit, |left| left.min(limit))
}

/// A pause that grows, up to a point in time.
struct Patience {
    end: Instant,
    pause: Duration,
}

impl Patience {
    fn new(limit: Duration) -> Self {
        Self {
            end: Instant::now() + time_left(limit),
            pause: Duration::from_millis(1),
        }
    }

    /// Wait before another attempt. False if the time is over.
    async fn wait(&mut self) -> bool {
        if Instant::now() + self.pause >= self.end {
            return false;
        }
        tokio::time::sleep(self.pause).await;
        self.pause = (self.pause * 2).min(Duration::from_millis(500));
        true
    }
}

/// An update that was decided, and whether an earlier attempt had an unknown
/// outcome.
struct Settled {
    result: Result<ChunkVer>,
    doubt: Option<ThreeFsError>,
}

/// Whether a chunk looks as `op` leaves it.
fn shows(found: &Content, op: &Mutation) -> bool {
    match (found, op) {
        (Content::Data(found), Mutation::Put(data)) => found == data,
        (Content::Data(found), Mutation::Write { offset, data }) => {
            let part = found.get(*offset as usize..);
            part.is_some_and(|part| part.starts_with(data))
        }
        (Content::Data(found), Mutation::Resize(len)) => found.len() == *len as usize,
        (Content::Absent, Mutation::Remove) => true,
        _ => false,
    }
}

impl<C: Replicas> ChainStore<InProcess<C>> {
    pub fn new(chains: impl IntoIterator<Item = (ChainId, Arc<C>)>, retry_for: Duration) -> Self {
        Self::over(InProcess(chains.into_iter().collect()), retry_for)
    }
}

impl<B: Coordinators> ChainStore<B> {
    pub fn over(backend: B, retry_for: Duration) -> Self {
        Self {
            values: EcStore::new(Group {
                backend,
                retry_for,
                turn: AtomicUsize::new(0),
                versions: Mutex::default(),
            })
            .hedged(FRAGMENT),
            stripes: StripeLayouts::default(),
        }
    }

    /// Store full chunks of large files as stripes where `layouts` has a
    /// place for them. The chains of the fragments must be here as well.
    #[must_use]
    pub fn with_stripes(mut self, layouts: StripeLayouts) -> Self {
        self.stripes = layouts;
        self
    }

    pub fn backend(&self) -> &B {
        &self.group().backend
    }

    fn group(&self) -> &Group<B> {
        self.values.chains()
    }

    /// An update of whatever is there. Removing nothing fails with `NotFound`.
    async fn edit(&self, chain: ChainId, id: &ChunkId, op: Mutation) -> Result<()> {
        if B::DELAYED {
            return self.edit_version(chain, id, op).await;
        }
        let mut restores = 0;
        loop {
            let result = self.group().update(chain, id, Guard::Any, op.clone()).await;
            let Err(error) = result.result else {
                return Ok(());
            };
            if error.code() != StatusCode::InvalidArgument || restores == RESTORES {
                return Err(error);
            }
            let found = self.group().versioned(chain, id, 0, 1).await?;
            if !matches!(found.content, Content::Sealed(_)) && restores == 0 {
                return Err(error);
            }
            self.values.replicate(chain, id).await?;
            restores += 1;
        }
    }

    async fn edit_version(&self, chain: ChainId, id: &ChunkId, op: Mutation) -> Result<()> {
        let group = self.group();
        let mut patience = Patience::new(group.retry_for);
        let mut known = group.known(chain, id);
        let mut doubt = None;
        let mut races = 0_u32;
        loop {
            let version = match known.take() {
                Some(version) => version,
                None => {
                    // After a lost reply, look for what the update left.
                    let found = match doubt {
                        Some(_) => group.whole(chain, id).await?,
                        None => group.versioned(chain, id, 0, 1).await?,
                    };
                    if doubt.is_some() && shows(&found.content, &op) {
                        group.learn(chain, id, found.version);
                        return Ok(());
                    }
                    match (&found.content, &op) {
                        (Content::Absent, Mutation::Remove) => {
                            return Err(ThreeFsError::new(StatusCode::NotFound, "chunk not found"));
                        }
                        (Content::Sealed(_), Mutation::Write { .. } | Mutation::Resize(_)) => {
                            self.values.replicate(chain, id).await?
                        }
                        _ => found.version,
                    }
                }
            };
            let guard = Guard::Version(version);
            let settled = group.update(chain, id, guard, op.clone()).await;
            doubt = settled.doubt.or(doubt);
            match settled.result {
                Ok(_) => return Ok(()),
                Err(error) if error.code() == StatusCode::PreconditionFailed => {
                    // The first miss is usually an outdated version. Later
                    // ones are races that other writers have won.
                    races += 1;
                    if races > 4 && !patience.wait().await {
                        return Err(ThreeFsError::new(
                            StatusCode::TransactionConflict,
                            "chunk changes too often",
                        ));
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Try to store a whole value as a stripe. False means that it is not
    /// there and needs a normal write.
    async fn stripe(&self, chain: ChainId, id: &ChunkId, data: &Bytes) -> Result<bool> {
        let Some(layout) = self.stripes.get(chain) else {
            return Ok(false);
        };
        let group = self.group();
        let found = group.versioned(chain, id, 0, 1).await?;
        // Someone changes this chunk in place, and may do so again.
        if matches!(found.content, Content::Data(_)) || data.is_empty() {
            return Ok(false);
        }
        let unique = self.stripes.unique();
        let prepare = (self.values).prepare(chain, id, found.version, data, &layout, unique);
        // A chain of fragments has a single replica. Others do not wait for
        // its return.
        let stripe = match tokio::time::timeout(PREPARE, prepare).await {
            Ok(Ok(stripe)) => stripe,
            failed => {
                let full = matches!(failed, Ok(Err(e)) if e.code() == StatusCode::NoSpace);
                self.stripes.pause(chain, full);
                return Ok(false);
            }
        };
        // Like any update, the seal applies only to the version it names. If
        // its outcome stays unknown, this looks whether the key names the
        // stripe. If not, a normal write settles the matter.
        let sealed = self.values.seal(chain, id, &stripe).await;
        Ok(matches!(sealed, Ok(Sealed::Yes)))
    }

    /// Decide a guarded update.
    async fn guarded(
        &self,
        chain: ChainId,
        id: ChunkId,
        expect: Expect,
        op: Mutation,
    ) -> Result<Decision> {
        let group = self.group();
        let mut patience = Patience::new(group.retry_for);
        loop {
            let guard = match expect {
                Expect::Version(version) => Guard::Version(version),
                Expect::Absent if !B::DELAYED => Guard::Absent,
                Expect::Absent => {
                    // A delayed copy must not apply after a later removal.
                    let found = group.versioned(chain, &id, 0, 1).await?;
                    if !matches!(found.content, Content::Absent) {
                        return Ok(Decision::Conflict);
                    }
                    Guard::Version(found.version)
                }
            };
            let Settled { result, doubt } = group.update(chain, &id, guard, op.clone()).await;
            match result {
                Ok(version) => return Ok(Decision::Applied(version)),
                Err(error) if error.code() != StatusCode::PreconditionFailed => return Err(error),
                Err(_) => {}
            }
            let Some(doubt) = doubt else {
                if expect == Expect::Absent && B::DELAYED {
                    // Written since the check, but perhaps removed again.
                    if patience.wait().await {
                        continue;
                    }
                    return Err(ThreeFsError::new(
                        StatusCode::TransactionConflict,
                        "chunk changes too often",
                    ));
                }
                return Ok(Decision::Conflict);
            };
            // An earlier attempt may be what broke the guard.
            let current = group.whole(chain, &id).await?;
            let ours = shows(&current.content, &op);
            return match guard {
                Guard::Version(ChunkVer(old)) if current.version.get() == old + 1 => {
                    // Exactly one update followed the expected version.
                    Ok(if ours {
                        Decision::Applied(current.version)
                    } else {
                        Decision::Conflict
                    })
                }
                // An absent key shows the floor of its chain if that is higher, so
                // the version cannot tell how many updates there were. This only
                // says that the named value is gone and the key is absent now. In
                // between, someone may have replaced the value and removed that.
                Guard::Version(old) if ours && current.version > old && op == Mutation::Remove => {
                    Ok(Decision::Applied(current.version))
                }
                // Versions only grow, so the expected one never existed.
                Guard::Version(old) if current.version <= old => Ok(Decision::Conflict),
                Guard::Absent if ours => Ok(Decision::Applied(current.version)),
                _ => Err(doubt),
            };
        }
    }
}

impl<B: Coordinators> Group<B> {
    fn is_transient(error: &ThreeFsError) -> bool {
        match error.code() {
            StatusCode::Unavailable | StatusCode::TimedOut | StatusCode::TransactionConflict => {
                true
            }
            // Servers and routing disagree for a moment while a chain changes.
            StatusCode::VersionMismatch => B::DELAYED,
            _ => false,
        }
    }

    fn known(&self, chain: ChainId, id: &ChunkId) -> Option<ChunkVer> {
        let versions = self.versions.lock().expect("version lock");
        versions.get(&(chain, id.clone())).copied()
    }

    fn learn(&self, chain: ChainId, id: &ChunkId, version: ChunkVer) {
        if !B::DELAYED {
            return;
        }
        let mut versions = self.versions.lock().expect("version lock");
        if versions.len() >= VERSIONS {
            versions.clear();
        }
        versions.insert((chain, id.clone()), version);
    }

    fn forget(&self, chain: ChainId, id: &ChunkId) {
        if B::DELAYED {
            let mut versions = self.versions.lock().expect("version lock");
            versions.remove(&(chain, id.clone()));
        }
    }

    /// Repeat an update until its outcome is certain or the time is over.
    async fn update(&self, chain: ChainId, id: &ChunkId, guard: Guard, op: Mutation) -> Settled {
        debug_assert!(!B::DELAYED || matches!(guard, Guard::Version(_)));
        let mut patience = Patience::new(self.retry_for);
        let mut doubt = None;
        loop {
            let failed = match self.backend.update(chain, id, guard, op.clone()).await {
                Ok(version) => {
                    // A partial write has to see first that this is a stripe.
                    if matches!(op, Mutation::Seal(_)) {
                        self.forget(chain, id);
                    } else {
                        self.learn(chain, id, version);
                    }
                    let result = Ok(version);
                    return Settled { result, doubt };
                }
                Err(failed) => failed,
            };
            let transient = Self::is_transient(&failed.error);
            if transient && !failed.harmless {
                doubt = Some(failed.error.clone());
            }
            if !transient || !patience.wait().await {
                self.forget(chain, id);
                let result = Err(failed.error);
                return Settled { result, doubt };
            }
        }
    }

    async fn read(&self, chain: ChainId, ranges: &[ReadRange]) -> Result<Vec<Stored>> {
        let mut rotation = self.rotation(chain)?;
        loop {
            match self.backend.read(chain, rotation.turn, ranges).await {
                Err(error) if Self::is_transient(&error) => rotation.advance(error).await?,
                result => return result,
            }
        }
    }

    async fn page(&self, chain: ChainId, query: &ListQuery) -> Result<ListPage> {
        bounded(self.retry_for, async {
            let mut rotation = self.rotation(chain)?;
            loop {
                match self.backend.list(chain, rotation.turn, query).await {
                    Err(error) if Self::is_transient(&error) => rotation.advance(error).await?,
                    result => return result,
                }
            }
        })
        .await
    }

    fn rotation(&self, chain: ChainId) -> Result<Rotation> {
        Ok(Rotation {
            turn: self.turn.fetch_add(1, Ordering::Relaxed),
            choices: self.backend.choices(chain)?.max(1),
            failures: 0,
            patience: Patience::new(self.retry_for),
        })
    }

    async fn versioned(
        &self,
        chain: ChainId,
        id: &ChunkId,
        offset: u32,
        len: u32,
    ) -> Result<Stored> {
        let limit = MAX_VALUE as u32;
        let range = ReadRange {
            id: id.clone(),
            offset: offset.min(limit),
            // Storage has no empty ranges.
            len: len.clamp(1, limit),
        };
        Ok(self.read(chain, &[range]).await?.remove(0))
    }

    async fn whole(&self, chain: ChainId, id: &ChunkId) -> Result<Stored> {
        self.versioned(chain, id, 0, MAX_VALUE as u32).await
    }
}

/// The replica to ask next.
struct Rotation {
    turn: usize,
    choices: usize,
    failures: usize,
    patience: Patience,
}

impl Rotation {
    /// Turn to another replica, after a pause once all have failed. Returns
    /// the error when the time is over.
    async fn advance(&mut self, error: ThreeFsError) -> Result<()> {
        self.turn = self.turn.wrapping_add(1);
        self.failures += 1;
        if self.failures.is_multiple_of(self.choices) && !self.patience.wait().await {
            return Err(error);
        }
        Ok(())
    }
}

/// What reading and restoring stripes needs.
impl<B: Coordinators> Chains for Group<B> {
    fn available(&self, chain: ChainId) -> bool {
        self.backend.available(chain)
    }

    async fn read(
        &self,
        chain: ChainId,
        id: &ChunkId,
        offset: u32,
        len: u32,
    ) -> Result<threefs_ec::Versioned> {
        let found = self.versioned(chain, id, offset, len).await?;
        Ok(threefs_ec::Versioned {
            version: found.version,
            state: match found.content {
                Content::Absent => State::Absent,
                Content::Data(_) if len == 0 => State::Data(Bytes::new()),
                Content::Data(data) => State::Data(data),
                Content::Sealed(descriptor) => State::Sealed(descriptor),
            },
        })
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        change: Change,
    ) -> Result<ChunkVer> {
        let op = match change {
            Change::Put(data) => Mutation::Put(data),
            Change::Seal(descriptor) => Mutation::Seal(descriptor),
            Change::Remove => Mutation::Remove,
        };
        let guard = Guard::Version(expected);
        Self::update(self, chain, id, guard, op).await.result
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<&ChunkId>,
        limit: u16,
    ) -> Result<(Vec<Row>, Option<ChunkId>)> {
        let query = ListQuery {
            prefix: Bytes::copy_from_slice(prefix),
            after: after.cloned(),
            limit: limit.clamp(1, MAX_LIST_ROWS),
            tombstones: false,
            reverse: false,
            peek: None,
        };
        let page = self.page(chain, &query).await?;
        let rows = page.entries.into_iter().map(|entry| {
            Ok(Row {
                state: match entry.state {
                    EntryState::Removed => RowState::Absent,
                    EntryState::Live(len) => RowState::Data(len),
                    EntryState::Sealed(descriptor) => RowState::Sealed(descriptor),
                    EntryState::Damaged => return Err(damaged()),
                },
                id: entry.id,
                version: entry.version,
            })
        });
        Ok((rows.collect::<Result<_>>()?, page.next))
    }
}

impl<B: Coordinators> ChunkStore for ChainStore<B> {
    async fn read(&self, chain: ChainId, ranges: Vec<ReadRange>) -> Result<Vec<Option<Versioned>>> {
        bounded(self.group().retry_for, self.fetch(chain, ranges)).await
    }

    async fn put(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
        expect: Expect,
    ) -> Result<Decision> {
        let put = self.guarded(chain, id, expect, Mutation::Put(data));
        bounded(self.group().retry_for, put).await
    }

    async fn remove(&self, chain: ChainId, id: ChunkId, version: ChunkVer) -> Result<Decision> {
        let expect = Expect::Version(version);
        let remove = self.guarded(chain, id, expect, Mutation::Remove);
        bounded(self.group().retry_for, remove).await
    }

    // Only the IDs matter here, not whether the values are intact.
    async fn list(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Vec<ChunkId>> {
        let rows = self.rows(chain, prefix, after, limit, 0).await?;
        Ok(rows.into_iter().map(|entry| entry.id).collect())
    }

    async fn survey(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
        len: u32,
    ) -> Result<Vec<Surveyed>> {
        let rows = self.rows(chain, prefix, after, limit, len).await?;
        let rows = rows.into_iter().map(|entry| Surveyed {
            id: entry.id,
            version: entry.version,
            unverified: matches!(entry.state, EntryState::Live(_)).then_some(entry.unverified),
        });
        Ok(rows.collect())
    }
}

impl<B: Coordinators> ChainStore<B> {
    async fn fetch(
        &self,
        chain: ChainId,
        ranges: Vec<ReadRange>,
    ) -> Result<Vec<Option<Versioned>>> {
        let found = self.group().read(chain, &ranges).await?;
        let mut values = Vec::with_capacity(found.len());
        let mut striped: Vec<Task<'_, _>> = Vec::new();
        for (index, found) in found.into_iter().enumerate() {
            let version = found.version;
            values.push(match found.content {
                Content::Absent => None,
                Content::Data(data) => Some(Versioned { version, data }),
                Content::Sealed(_) => {
                    let range = &ranges[index];
                    striped.push(Box::pin(async move {
                        let ReadRange { id, offset, len } = range;
                        let value = self.values.read_range(chain, id, *offset, *len).await;
                        (index, value)
                    }));
                    None
                }
            });
        }
        for (index, value) in join_all(STRIPES, striped).await {
            let value = value?;
            let version = value.version;
            values[index] = value.data.map(|data| Versioned { version, data });
        }
        Ok(values)
    }

    async fn rows(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
        peek: u32,
    ) -> Result<Vec<ListEntry>> {
        let mut query = ListQuery {
            prefix: prefix.into(),
            after,
            limit: 0,
            tombstones: false,
            reverse: false,
            peek: Some(peek),
        };
        let mut rows = Vec::new();
        while rows.len() < limit {
            query.limit = (limit - rows.len()).min(usize::from(MAX_LIST_ROWS)) as u16;
            let page = self.group().page(chain, &query).await?;
            rows.extend(page.entries);
            if page.next.is_none() {
                break;
            }
            query.after = page.next;
        }
        Ok(rows)
    }
}

impl<B: Coordinators> FileStore for ChainStore<B> {
    async fn write(&self, chain: ChainId, id: ChunkId, offset: u32, data: Bytes) -> Result<()> {
        let write = self.edit(chain, &id, Mutation::Write { offset, data });
        bounded(self.group().retry_for, write).await
    }

    async fn write_full(&self, chain: ChainId, id: ChunkId, data: Bytes) -> Result<()> {
        bounded(self.group().retry_for, async {
            if self.stripe(chain, &id, &data).await? {
                return Ok(());
            }
            let write = Mutation::Write { offset: 0, data };
            self.edit(chain, &id, write).await
        })
        .await
    }

    async fn resize(&self, chain: ChainId, id: ChunkId, len: u32) -> Result<()> {
        let resize = self.edit(chain, &id, Mutation::Resize(len));
        bounded(self.group().retry_for, resize).await
    }

    async fn discard(&self, chain: ChainId, id: ChunkId) -> Result<()> {
        let remove = self.edit(chain, &id, Mutation::Remove);
        match bounded(self.group().retry_for, remove).await {
            Err(error) if error.code() == StatusCode::NotFound => Ok(()),
            result => result,
        }
    }

    async fn last(&self, chain: ChainId, prefix: Vec<u8>) -> Result<Option<(ChunkId, u32)>> {
        let mut query = ListQuery {
            prefix: prefix.into(),
            after: None,
            limit: 1,
            tombstones: false,
            reverse: true,
            peek: None,
        };
        // A page can be empty within a run of removed chunks.
        let last = loop {
            let mut page = self.group().page(chain, &query).await?;
            if !page.entries.is_empty() || page.next.is_none() {
                break page.entries.pop();
            }
            query.after = page.next;
        };
        last.map(|entry| match entry.state {
            EntryState::Live(len) => Ok((entry.id, len)),
            EntryState::Sealed(descriptor) => Ok((entry.id, Descriptor::decode(&descriptor)?.len)),
            EntryState::Damaged => Err(damaged()),
            EntryState::Removed => Err(ThreeFsError::new(
                StatusCode::Internal,
                "unrequested tombstone in a listing",
            )),
        })
        .transpose()
    }

    async fn stats(&self, chains: &[ChainId]) -> Result<FilesystemStats> {
        let spaces = chains.iter().map(|&chain| self.backend().space(chain));
        let spaces = stream::iter(spaces.collect::<Vec<_>>())
            .buffer_unordered(SPACES)
            .try_collect::<Vec<_>>();
        let mut stats = FilesystemStats {
            capacity_bytes: 0,
            free_bytes: 0,
        };
        for space in spaces.await? {
            stats.capacity_bytes = stats.capacity_bytes.saturating_add(space.capacity);
            stats.free_bytes = stats.free_bytes.saturating_add(space.free);
        }
        Ok(stats)
    }
}

fn damaged() -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, "damaged chunk in a listing")
}
