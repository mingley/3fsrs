//! [`FileStore`] on replicated chains whose coordinators run in this process,
//! including values that erasure coding moved into stripes.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError,
};
use threefs_ec::{Chains, Change, Descriptor, EcStore, Row, RowState, State};
use threefs_net::{TcpMesh, Transport};
use threefs_proto::services::FilesystemStats;
use threefs_storage::{
    Chain, Content, EntryState, Guard, ListPage, ListQuery, LocalChain, MAX_LIST_ROWS, MAX_VALUE,
    Mutation, ReadRange, RequestId,
};

use crate::store::{ChunkStore, Decision, Expect, FileStore, Task, Versioned, join_all};

/// One chain and its members in order.
pub trait Replicas: Send + Sync {
    type Transport: Transport;

    fn chain(&self) -> &Chain<Self::Transport>;
    fn peers(&self) -> Vec<NodeId>;
}

impl Replicas for LocalChain {
    type Transport = TcpMesh;

    fn chain(&self) -> &Chain<TcpMesh> {
        self.chain()
    }

    fn peers(&self) -> Vec<NodeId> {
        self.route().peers.to_vec()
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
}

/// Chains by ID. Reads rotate over the replicas and pass over failed ones.
/// Failed calls are repeated for a limited time.
///
/// Updates leave no retry receipts, because a chunk has room for only 256
/// clients in its lifetime. That is safe while each chain has one coordinator
/// that this store calls directly: an attempt that returned cannot take effect
/// after a later update of the same key. Do not put a network between the two.
///
/// After a lost reply, a guarded update counts as applied if the key holds
/// exactly what it would have left behind. Someone else may have written the
/// same value. Values that must tell their writers apart have to differ.
///
/// Values that erasure coding moved into stripes read like any other, also
/// with fragments missing. A partial write brings the value back first. The
/// chains of the fragments must be here as well.
pub struct ReplicatedStore<C>(EcStore<Group<C>>);

struct Group<C> {
    chains: BTreeMap<ChainId, Arc<C>>,
    retry_for: Duration,
    turn: AtomicUsize,
}

/// Times that a value may turn into a stripe again during one partial write.
const RESTORES: usize = 8;
/// Stripes of one batch that are read at the same time.
const STRIPES: usize = 16;

fn is_transient(error: &ThreeFsError) -> bool {
    matches!(
        error.code(),
        StatusCode::Unavailable | StatusCode::TimedOut | StatusCode::TransactionConflict
    )
}

/// Ask one replica after the other until one answers.
macro_rules! read {
    ($store:expr, $chain:expr, |$at:ident| $call:expr) => {{
        let mut rotation = $store.rotation($chain)?;
        loop {
            let $at = rotation.at();
            match $call.await {
                Err(error) if is_transient(&error) => rotation.advance(error).await?,
                result => break result,
            }
        }
    }};
}

/// An update that was decided, and whether an earlier attempt had an unknown
/// outcome.
struct Settled {
    result: Result<ChunkVer>,
    doubt: Option<ThreeFsError>,
}

impl<C: Replicas> ReplicatedStore<C> {
    pub fn new(chains: impl IntoIterator<Item = (ChainId, Arc<C>)>, retry_for: Duration) -> Self {
        Self(EcStore::new(Group {
            chains: chains.into_iter().collect(),
            retry_for,
            turn: AtomicUsize::new(0),
        }))
    }

    fn group(&self) -> &Group<C> {
        self.0.chains()
    }

    /// An unguarded update that storage refuses on a striped value.
    async fn edit(&self, chain: ChainId, id: &ChunkId, op: Mutation) -> Result<()> {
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
            self.0.replicate(chain, id).await?;
            restores += 1;
        }
    }
}

impl<C: Replicas> Group<C> {
    fn chain(&self, id: ChainId) -> Result<&C> {
        self.chains.get(&id).map(|chain| &**chain).ok_or_else(|| {
            ThreeFsError::new(StatusCode::VersionMismatch, format!("no chain {id:?} here"))
        })
    }

    async fn update(&self, chain: ChainId, id: &ChunkId, guard: Guard, op: Mutation) -> Settled {
        let chain = match self.chain(chain) {
            Ok(chain) => chain.chain(),
            Err(error) => {
                return Settled {
                    result: Err(error),
                    doubt: None,
                };
            }
        };
        // Unused without receipts.
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(1),
        };
        let end = Instant::now() + self.retry_for;
        let mut pause = Duration::from_millis(1);
        let mut doubt = None;
        loop {
            let flags = FeatureFlags::SKIP_DEDUPLICATION;
            let result = chain.update_if(id, request, guard, op.clone(), flags).await;
            match result {
                Err(error) if is_transient(&error) && Instant::now() + pause < end => {
                    doubt = Some(error);
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_millis(500));
                }
                result => return Settled { result, doubt },
            }
        }
    }

    /// Decide a guarded update. `data` is the value it leaves behind.
    async fn guarded(
        &self,
        chain: ChainId,
        id: ChunkId,
        expect: Expect,
        op: Mutation,
        data: Option<Bytes>,
    ) -> Result<Decision> {
        let guard = match expect {
            Expect::Absent => Guard::Absent,
            Expect::Version(version) => Guard::Version(version),
        };
        let Settled { result, doubt } = self.update(chain, &id, guard, op).await;
        match result {
            Ok(version) => return Ok(Decision::Applied(version)),
            Err(error) if error.code() != StatusCode::PreconditionFailed => return Err(error),
            Err(_) => {}
        }
        let Some(doubt) = doubt else {
            return Ok(Decision::Conflict);
        };
        // An earlier attempt may be what broke the guard.
        let current = self.whole(chain, &id).await?;
        let ours = match (&current.content, &data) {
            (Content::Absent, None) => true,
            (Content::Data(found), Some(data)) => found == data,
            _ => false,
        };
        match expect {
            Expect::Version(ChunkVer(old)) if current.version.get() == old + 1 => {
                // Exactly one update followed the expected version.
                Ok(if ours {
                    Decision::Applied(current.version)
                } else {
                    Decision::Conflict
                })
            }
            // Versions only grow, so the expected one never existed.
            Expect::Version(old) if current.version <= old => Ok(Decision::Conflict),
            Expect::Absent if ours => Ok(Decision::Applied(current.version)),
            _ => Err(doubt),
        }
    }

    fn rotation(&self, chain: &C) -> Result<Rotation> {
        let peers = chain.peers();
        if peers.is_empty() {
            return Err(ThreeFsError::new(StatusCode::Unavailable, "empty chain"));
        }
        Ok(Rotation {
            turn: self.turn.fetch_add(1, Ordering::Relaxed) % peers.len(),
            peers,
            failures: 0,
            end: Instant::now() + self.retry_for,
            pause: Duration::from_millis(1),
        })
    }

    async fn whole(&self, chain: ChainId, id: &ChunkId) -> Result<threefs_storage::Versioned> {
        let chain = self.chain(chain)?;
        read!(self, chain, |at| chain.chain().read_versioned(at, id))
    }

    async fn versioned(
        &self,
        chain: ChainId,
        id: &ChunkId,
        offset: u32,
        len: u32,
    ) -> Result<threefs_storage::Versioned> {
        let limit = MAX_VALUE as u32;
        let ranges = [ReadRange {
            id: id.clone(),
            offset: offset.min(limit),
            // Storage has no empty ranges.
            len: len.clamp(1, limit),
        }];
        let chain = self.chain(chain)?;
        let mut found = read!(self, chain, |at| chain
            .chain()
            .read_batch_versioned(at, &ranges))?;
        Ok(found.remove(0))
    }

    async fn page(&self, chain: ChainId, query: &ListQuery) -> Result<ListPage> {
        let chain = self.chain(chain)?;
        read!(self, chain, |at| chain.chain().list(at, query))
    }
}

/// The replica to ask next.
struct Rotation {
    peers: Vec<NodeId>,
    turn: usize,
    failures: usize,
    end: Instant,
    pause: Duration,
}

impl Rotation {
    fn at(&self) -> NodeId {
        self.peers[self.turn]
    }

    /// Turn to another replica, after a pause once all have failed. Returns
    /// the error when the time is over.
    async fn advance(&mut self, error: ThreeFsError) -> Result<()> {
        self.turn = (self.turn + 1) % self.peers.len();
        self.failures += 1;
        if self.failures.is_multiple_of(self.peers.len()) {
            if Instant::now() + self.pause >= self.end {
                return Err(error);
            }
            tokio::time::sleep(self.pause).await;
            self.pause = (self.pause * 2).min(Duration::from_millis(500));
        }
        Ok(())
    }
}

/// What reading and restoring stripes needs.
impl<C: Replicas> Chains for Group<C> {
    fn available(&self, chain: ChainId) -> bool {
        self.chains.contains_key(&chain)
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
        };
        let page = self.page(chain, &query).await?;
        let rows = page.entries.into_iter().map(|entry| Row {
            id: entry.id,
            version: entry.version,
            state: match entry.state {
                EntryState::Removed => RowState::Absent,
                EntryState::Live(len) => RowState::Data(len),
                EntryState::Sealed(descriptor) => RowState::Sealed(descriptor),
            },
        });
        Ok((rows.collect(), page.next))
    }
}

impl<C: Replicas> ChunkStore for ReplicatedStore<C> {
    async fn read(&self, chain: ChainId, ranges: Vec<ReadRange>) -> Result<Vec<Option<Versioned>>> {
        let group = self.group();
        let replicas = group.chain(chain)?;
        let found = read!(group, replicas, |at| replicas
            .chain()
            .read_batch_versioned(at, &ranges))?;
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
                        let value = self.0.read_range(chain, id, *offset, *len).await;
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

    async fn put(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
        expect: Expect,
    ) -> Result<Decision> {
        let op = Mutation::Put(data.clone());
        self.group()
            .guarded(chain, id, expect, op, Some(data))
            .await
    }

    async fn remove(&self, chain: ChainId, id: ChunkId, version: ChunkVer) -> Result<Decision> {
        let expect = Expect::Version(version);
        let op = Mutation::Remove;
        self.group().guarded(chain, id, expect, op, None).await
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Vec<ChunkId>> {
        let mut query = ListQuery {
            prefix: prefix.into(),
            after,
            limit: 0,
            tombstones: false,
        };
        let mut ids = Vec::new();
        while ids.len() < limit {
            query.limit = (limit - ids.len()).min(usize::from(MAX_LIST_ROWS)) as u16;
            let page = self.group().page(chain, &query).await?;
            ids.extend(page.entries.into_iter().map(|entry| entry.id));
            if page.next.is_none() {
                break;
            }
            query.after = page.next;
        }
        Ok(ids)
    }
}

impl<C: Replicas> FileStore for ReplicatedStore<C> {
    async fn write(&self, chain: ChainId, id: ChunkId, offset: u32, data: Bytes) -> Result<()> {
        self.edit(chain, &id, Mutation::Write { offset, data })
            .await
    }

    async fn resize(&self, chain: ChainId, id: ChunkId, len: u32) -> Result<()> {
        loop {
            match self.edit(chain, &id, Mutation::Truncate(len)).await {
                Err(error) if error.code() == StatusCode::NotFound => {}
                result => return result.map(|_| ()),
            }
            let zeros = Mutation::Put(vec![0; len as usize].into());
            match self
                .group()
                .update(chain, &id, Guard::Absent, zeros)
                .await
                .result
            {
                // Someone created it meanwhile, possibly an earlier attempt.
                Err(error) if error.code() == StatusCode::PreconditionFailed => {}
                result => return result.map(|_| ()),
            }
        }
    }

    async fn discard(&self, chain: ChainId, id: ChunkId) -> Result<()> {
        let removed = self
            .group()
            .update(chain, &id, Guard::Any, Mutation::Remove)
            .await;
        match removed.result {
            Err(error) if error.code() == StatusCode::NotFound => Ok(()),
            result => result.map(|_| ()),
        }
    }

    /// Lists the whole prefix, because storage has no reverse listing yet.
    async fn last(&self, chain: ChainId, prefix: Vec<u8>) -> Result<Option<(ChunkId, u32)>> {
        let mut query = ListQuery {
            prefix: prefix.into(),
            after: None,
            limit: MAX_LIST_ROWS,
            tombstones: false,
        };
        let mut last = None;
        loop {
            let page = self.group().page(chain, &query).await?;
            last = page.entries.into_iter().next_back().or(last);
            if page.next.is_none() {
                break;
            }
            query.after = page.next;
        }
        last.map(|entry| match entry.state {
            EntryState::Live(len) => Ok((entry.id, len)),
            EntryState::Sealed(descriptor) => Ok((entry.id, Descriptor::decode(&descriptor)?.len)),
            EntryState::Removed => Err(ThreeFsError::new(
                StatusCode::Internal,
                "unrequested tombstone in a listing",
            )),
        })
        .transpose()
    }

    async fn stats(&self) -> Result<FilesystemStats> {
        Err(ThreeFsError::unimplemented(
            "free space of replicated chains",
        ))
    }
}
