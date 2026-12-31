//! [`Chains`] over networked storage servers.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    Result, StatusCode, ThreeFsError,
};
use threefs_proto::services::{
    ChainEpoch, ChunkChange, ChunkContent, ChunkGuard, ChunkRange, ChunkSummary, ListChunks,
    ReadVersions, ReplaceChunk, UpdateTag,
};
use threefs_storage::{MAX_VALUE, RouteSource, Routed, Snapshot, StorageClient};

use crate::chains::{Chains, Change, Row, RowState, State, Versioned};

const BUDGET: Duration = Duration::from_secs(10);
/// For a chain with one replica, as fragments usually have. Rebuilding from
/// the others is faster than waiting for it to come back.
const LONE_BUDGET: Duration = Duration::from_secs(2);
/// After a lone replica failed, only one call in this time tries it again,
const AVOID: Duration = Duration::from_secs(10);
/// and gives up this soon.
const PROBE_BUDGET: Duration = Duration::from_millis(250);

/// Every chain in the routing of a storage cluster.
pub struct RemoteChains<S> {
    client: Arc<StorageClient<S>>,
    source: Arc<S>,
    budget: Duration,
    read_flags: u32,
    routing: Mutex<Arc<Snapshot>>,
    /// Lone replicas that failed, with when to try them again.
    failed: Mutex<HashMap<ChainId, Instant>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn unavailable(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, reason)
}

fn malformed() -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, "unexpected storage reply")
}

/// The storage client fills in the version.
fn at(chain: ChainId) -> ChainEpoch {
    ChainEpoch {
        chain,
        version: ChainVersion(0),
    }
}

impl<S: RouteSource> RemoteChains<S> {
    /// `source` should be the one that `client` uses.
    pub async fn connect(client: Arc<StorageClient<S>>, source: Arc<S>) -> Result<Self> {
        let routing = Mutex::new(source.snapshot().await?);
        Ok(Self {
            client,
            source,
            budget: BUDGET,
            read_flags: 0,
            routing,
            failed: Mutex::default(),
        })
    }

    /// Mark all reads as background work, for a process that serves no users.
    #[must_use]
    pub fn in_background(mut self) -> Self {
        self.read_flags = ReadVersions::BACKGROUND;
        self
    }

    /// How long one operation may take, including failovers.
    #[must_use]
    pub fn with_budget(mut self, budget: Duration) -> Self {
        self.budget = budget;
        self
    }

    /// Renew what [`Chains::available`] goes by. The operations themselves
    /// always follow routing.
    pub async fn refresh(&self) -> Result<Arc<Snapshot>> {
        let next = self.source.snapshot().await?;
        let mut routing = lock(&self.routing);
        // Concurrent refreshes can finish in either order.
        if next.version > routing.version {
            // A changed route is a new chance.
            let same = |chain: &ChainId| next.chains.get(chain) == routing.chains.get(chain);
            lock(&self.failed).retain(|chain, _| same(chain));
            *routing = next;
        }
        Ok(Arc::clone(&routing))
    }

    fn replicas(&self, chain: ChainId) -> usize {
        let routing = lock(&self.routing);
        let route = routing.chains.get(&chain);
        route.map_or(0, |route| route.serving().count())
    }

    async fn query<R: Routed>(&self, chain: ChainId, request: R) -> Result<R::Response> {
        if self.replicas(chain) > 1 {
            return self.client.call(request, self.budget).await;
        }
        let mut budget = LONE_BUDGET;
        if let Some(retry) = lock(&self.failed).get_mut(&chain) {
            let now = Instant::now();
            if now < *retry {
                return Err(unavailable("the only replica failed a moment ago"));
            }
            *retry = now + AVOID;
            budget = PROBE_BUDGET;
        }
        let result = self.client.call(request, budget.min(self.budget)).await;
        let lost = result.as_ref().is_err_and(|error| {
            matches!(error.code(), StatusCode::Unavailable | StatusCode::TimedOut)
        });
        if lost {
            lock(&self.failed).insert(chain, Instant::now() + AVOID);
        } else {
            lock(&self.failed).remove(&chain);
        }
        result
    }
}

impl<S: RouteSource> Chains for RemoteChains<S> {
    fn available(&self, chain: ChainId) -> bool {
        self.replicas(chain) > 0
    }

    async fn read(&self, chain: ChainId, id: &ChunkId, offset: u32, len: u32) -> Result<Versioned> {
        let limit = MAX_VALUE as u32;
        let request = ReadVersions {
            at: at(chain),
            flags: self.read_flags,
            ranges: vec![ChunkRange {
                chunk: id.clone(),
                offset: offset.min(limit),
                // Storage has no empty ranges.
                len: len.clamp(1, limit),
            }],
        };
        let mut values = self.query(chain, request).await?.values;
        let (Some(value), true) = (values.pop(), values.is_empty()) else {
            return Err(malformed());
        };
        Ok(Versioned {
            version: value.version,
            state: match value.content {
                ChunkContent::Absent => State::Absent,
                ChunkContent::Data(_) if len == 0 => State::Data(Bytes::new()),
                ChunkContent::Data(data) => State::Data(data),
                ChunkContent::Sealed(descriptor) => State::Sealed(descriptor),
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
        let request = ReplaceChunk {
            at: at(chain),
            chunk: id.clone(),
            // The guard admits a change once, so it needs no receipt.
            tag: UpdateTag {
                client: ClientId(0),
                channel: ChannelId(0),
                sequence: ChannelSeqNum(0),
            },
            flags: FeatureFlags::SKIP_DEDUPLICATION.bits(),
            guard: ChunkGuard::Version(expected),
            change: match change {
                Change::Put(data) => ChunkChange::Put(data),
                Change::Seal(descriptor) => ChunkChange::Seal(descriptor),
                Change::Remove => ChunkChange::Remove,
            },
        };
        Ok(self.client.call(request, self.budget).await?.version)
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<&ChunkId>,
        limit: u16,
    ) -> Result<(Vec<Row>, Option<ChunkId>)> {
        let request = ListChunks {
            at: at(chain),
            prefix: Bytes::copy_from_slice(prefix),
            after: after.cloned(),
            limit,
            tombstones: false,
            reverse: false,
            peek: None,
        };
        let page = self.query(chain, request).await?;
        // Without progress, a caller that follows the cursor never finishes.
        let mut last = after;
        for row in &page.rows {
            if last.is_some_and(|last| row.chunk <= *last) {
                return Err(malformed());
            }
            last = Some(&row.chunk);
        }
        if page.next.is_some() && (page.next.as_ref() < last || page.next.as_ref() == after) {
            return Err(malformed());
        }
        let rows = page.rows.iter().map(|row| Row {
            id: row.chunk.clone(),
            version: row.version,
            state: match &row.summary {
                ChunkSummary::Removed => RowState::Absent,
                ChunkSummary::Data(len) => RowState::Data(*len),
                ChunkSummary::Sealed(descriptor) => RowState::Sealed(descriptor.clone()),
                ChunkSummary::Damaged => RowState::Damaged,
            },
        });
        Ok((rows.collect(), page.next))
    }
}
