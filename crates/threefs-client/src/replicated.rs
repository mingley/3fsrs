//! [`FileStore`] on replicated chains whose coordinators run in this process.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError,
};
use threefs_net::{TcpMesh, Transport};
use threefs_proto::services::FilesystemStats;
use threefs_storage::{
    Chain, Content, EntryState, Guard, ListPage, ListQuery, LocalChain, MAX_LIST_ROWS, Mutation,
    ReadRange, RequestId,
};

use crate::store::{ChunkStore, Decision, Expect, FileStore, Versioned};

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
pub struct ReplicatedStore<C> {
    chains: BTreeMap<ChainId, Arc<C>>,
    retry_for: Duration,
    turn: AtomicUsize,
}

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
        Self {
            chains: chains.into_iter().collect(),
            retry_for,
            turn: AtomicUsize::new(0),
        }
    }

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
        let chain = self.chain(chain)?;
        let current = read!(self, chain, |at| chain.chain().read_versioned(at, &id))?;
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

fn striped() -> ThreeFsError {
    ThreeFsError::unimplemented("reading erasure coded chunks through the client")
}

impl<C: Replicas> ChunkStore for ReplicatedStore<C> {
    async fn read(&self, chain: ChainId, ranges: Vec<ReadRange>) -> Result<Vec<Option<Versioned>>> {
        let chain = self.chain(chain)?;
        let found = read!(self, chain, |at| chain
            .chain()
            .read_batch_versioned(at, &ranges))?;
        let convert = |found: threefs_storage::Versioned| match found.content {
            Content::Absent => Ok(None),
            Content::Data(data) => Ok(Some(Versioned {
                version: found.version,
                data,
            })),
            Content::Sealed(_) => Err(striped()),
        };
        found.into_iter().map(convert).collect()
    }

    async fn put(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
        expect: Expect,
    ) -> Result<Decision> {
        let op = Mutation::Put(data.clone());
        self.guarded(chain, id, expect, op, Some(data)).await
    }

    async fn remove(&self, chain: ChainId, id: ChunkId, version: ChunkVer) -> Result<Decision> {
        let expect = Expect::Version(version);
        self.guarded(chain, id, expect, Mutation::Remove, None)
            .await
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
            let page = self.page(chain, &query).await?;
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
        let op = Mutation::Write { offset, data };
        self.update(chain, &id, Guard::Any, op).await.result?;
        Ok(())
    }

    async fn resize(&self, chain: ChainId, id: ChunkId, len: u32) -> Result<()> {
        loop {
            let cut = Mutation::Truncate(len);
            match self.update(chain, &id, Guard::Any, cut).await.result {
                Err(error) if error.code() == StatusCode::NotFound => {}
                result => return result.map(|_| ()),
            }
            let zeros = Mutation::Put(vec![0; len as usize].into());
            match self.update(chain, &id, Guard::Absent, zeros).await.result {
                // Someone created it meanwhile, possibly an earlier attempt.
                Err(error) if error.code() == StatusCode::PreconditionFailed => {}
                result => return result.map(|_| ()),
            }
        }
    }

    async fn discard(&self, chain: ChainId, id: ChunkId) -> Result<()> {
        let removed = self.update(chain, &id, Guard::Any, Mutation::Remove).await;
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
            let page = self.page(chain, &query).await?;
            last = page.entries.into_iter().next_back().or(last);
            if page.next.is_none() {
                break;
            }
            query.after = page.next;
        }
        last.map(|entry| match entry.state {
            EntryState::Live(len) => Ok((entry.id, len)),
            _ => Err(striped()),
        })
        .transpose()
    }

    async fn stats(&self) -> Result<FilesystemStats> {
        Err(ThreeFsError::unimplemented(
            "free space of replicated chains",
        ))
    }
}
