//! [`Chains`] over networked storage servers.

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError, crc32c,
};
use threefs_net::{TcpTransport, Transport};
use threefs_proto::services::{
    ChainEpoch, ChunkChange, ChunkContent, ChunkGuard, ChunkRange, ChunkSummary, ListChunks,
    ReadVersions, ReplaceChunk, RpcRequest, UpdateTag,
};
use threefs_storage::{ChainRoute, MAX_VALUE, Member, Snapshot};

use crate::chains::{Chains, Change, Row, RowState, State, Versioned};
use crate::replicated::damaged;

/// Where routing comes from.
pub trait Directory: Send + Sync {
    fn snapshot(&self) -> impl Future<Output = Result<Arc<Snapshot>>> + Send;
}

/// How often one operation follows a routing change before it gives up.
const REROUTES: usize = 3;

/// A client of every chain in the routing snapshot. Servers check the chain
/// version of each request, so an outdated snapshot costs a retry and never
/// returns or changes the wrong data.
pub struct RemoteChains<D> {
    directory: D,
    local: NodeId,
    read_flags: u32,
    routing: Mutex<Arc<Snapshot>>,
    links: Mutex<HashMap<SocketAddr, Arc<TcpTransport>>>,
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

async fn call<R: RpcRequest>(
    link: &TcpTransport,
    member: &Member,
    request: &R,
) -> Result<R::Response> {
    let reply = link.call(member.node, request.encode_request(1)?).await?;
    R::decode_response(1, &reply)
}

impl<D: Directory> RemoteChains<D> {
    /// `local` only names this process to its peers.
    pub async fn connect(directory: D, local: NodeId) -> Result<Self> {
        let routing = Mutex::new(directory.snapshot().await?);
        Ok(Self {
            directory,
            local,
            read_flags: 0,
            routing,
            links: Mutex::default(),
        })
    }

    /// Mark all reads as background work, for a process that serves no users.
    #[must_use]
    pub fn in_background(mut self) -> Self {
        self.read_flags = ReadVersions::BACKGROUND;
        self
    }

    pub fn directory(&self) -> &D {
        &self.directory
    }

    /// Fetch the current routing. Operations also do this when a server
    /// refuses their chain version, but [`Chains::available`] only follows
    /// routing through this call.
    pub async fn refresh(&self) -> Result<Arc<Snapshot>> {
        let next = self.directory.snapshot().await?;
        let (dropped, current) = {
            let mut routing = lock(&self.routing);
            if next.cluster != routing.cluster {
                return Err(ThreeFsError::new(
                    StatusCode::VersionMismatch,
                    "routing snapshot of another cluster",
                ));
            }
            // Concurrent refreshes can finish in either order.
            if next.version > routing.version {
                *routing = next;
            }
            let current = Arc::clone(&routing);
            let mut links = lock(&self.links);
            let used = |address: &SocketAddr| {
                let mut members = current.chains.values().flat_map(|route| &route.members);
                members.any(|member| member.client == *address)
            };
            let dropped: Vec<_> = links.extract_if(|address, _| !used(address)).collect();
            (dropped, current)
        };
        drop(dropped);
        Ok(current)
    }

    fn route(&self, chain: ChainId) -> Result<ChainRoute> {
        let routing = Arc::clone(&lock(&self.routing));
        let route = routing.chains.get(&chain).cloned();
        route
            .filter(|route| route.serving().next().is_some())
            .ok_or_else(|| unavailable("chain is not serving"))
    }

    /// A failure here means that the member received nothing.
    async fn link(&self, member: &Member) -> Result<Arc<TcpTransport>> {
        let known = lock(&self.links).get(&member.client).cloned();
        if let Some(link) = known.filter(|link| link.is_connected()) {
            return Ok(link);
        }
        let link = TcpTransport::connect(self.local, member.node, member.client).await?;
        let link = Arc::new(link);
        lock(&self.links).insert(member.client, Arc::clone(&link));
        Ok(link)
    }

    async fn ask<R: RpcRequest>(&self, member: &Member, request: &R) -> Result<R::Response> {
        let link = self.link(member).await?;
        call(&link, member, request).await
    }

    /// Ask one serving replica after another, starting with a different one
    /// for each `spread`. Follow routing when all of them fail.
    async fn query<R: RpcRequest + Send + Sync>(
        &self,
        chain: ChainId,
        spread: usize,
        request: impl Fn(ChainEpoch) -> R + Send + Sync,
    ) -> Result<R::Response>
    where
        R::Response: Send,
    {
        let mut attempts = 0..REROUTES;
        loop {
            let route = self.route(chain)?;
            let version = route.version;
            let request = request(ChainEpoch { chain, version });
            let mut members: Vec<_> = route.serving().collect();
            let first = spread % members.len();
            members.rotate_left(first);
            let mut failure = unavailable("no replica");
            for member in members {
                match self.ask(member, &request).await {
                    Ok(reply) => return Ok(reply),
                    Err(error) => failure = error,
                }
            }
            if attempts.next().is_none() || !self.moved(chain, &route).await {
                return Err(failure);
            }
        }
    }

    /// Whether fresh routing gives another way to reach the chain.
    async fn moved(&self, chain: ChainId, old: &ChainRoute) -> bool {
        self.refresh().await.is_ok_and(|current| {
            let route = current.chains.get(&chain);
            route.is_some_and(|route| route != old)
        })
    }
}

impl<D: Directory> Chains for RemoteChains<D> {
    fn available(&self, chain: ChainId) -> bool {
        self.route(chain).is_ok()
    }

    async fn read(&self, chain: ChainId, id: &ChunkId, offset: u32, len: u32) -> Result<Versioned> {
        let limit = MAX_VALUE as u32;
        let range = ChunkRange {
            chunk: id.clone(),
            offset: offset.min(limit),
            // Storage has no empty ranges.
            len: len.clamp(1, limit),
        };
        let request = |at| ReadVersions {
            at,
            flags: self.read_flags,
            ranges: vec![range.clone()],
        };
        let spread = crc32c(id.as_bytes()) as usize;
        let mut values = self.query(chain, spread, request).await?.values;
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
        let change = match change {
            Change::Put(data) => ChunkChange::Put(data),
            Change::Seal(descriptor) => ChunkChange::Seal(descriptor),
            Change::Remove => ChunkChange::Remove,
        };
        let mut attempts = 0..REROUTES;
        loop {
            let route = self.route(chain)?;
            let head = route.serving().next().expect("checked by route");
            let request = ReplaceChunk {
                at: ChainEpoch {
                    chain,
                    version: route.version,
                },
                chunk: id.clone(),
                // The guard admits a change once, so it needs no receipt.
                tag: UpdateTag {
                    client: ClientId(0),
                    channel: ChannelId(0),
                    sequence: ChannelSeqNum(0),
                },
                flags: FeatureFlags::SKIP_DEDUPLICATION.bits(),
                guard: ChunkGuard::Version(expected),
                change: change.clone(),
            };
            // Only repeat what certainly had no effect. After any other error a
            // repetition could report a success as a failed condition.
            let (error, harmless) = match self.link(head).await {
                Ok(link) => match call(&link, head, &request).await {
                    Ok(reply) => return Ok(reply.version),
                    Err(error) => {
                        let refused = error.code() == StatusCode::VersionMismatch;
                        (error, refused)
                    }
                },
                Err(error) => (error, true),
            };
            if !harmless || attempts.next().is_none() || !self.moved(chain, &route).await {
                return Err(error);
            }
        }
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<&ChunkId>,
        limit: u16,
    ) -> Result<(Vec<Row>, Option<ChunkId>)> {
        let prefix = Bytes::copy_from_slice(prefix);
        let request = |at| ListChunks {
            at,
            prefix: prefix.clone(),
            after: after.cloned(),
            limit,
            tombstones: false,
            reverse: false,
        };
        let page = self.query(chain, 0, request).await?;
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
        let rows = page.rows.iter().map(|row| {
            Ok(Row {
                id: row.chunk.clone(),
                version: row.version,
                state: match &row.summary {
                    ChunkSummary::Removed => RowState::Absent,
                    ChunkSummary::Data(len) => RowState::Data(*len),
                    ChunkSummary::Sealed(descriptor) => RowState::Sealed(descriptor.clone()),
                    ChunkSummary::Damaged => return Err(damaged(&row.chunk)),
                },
            })
        });
        Ok((rows.collect::<Result<_>>()?, page.next))
    }
}
