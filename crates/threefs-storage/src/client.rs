//! A client that follows chains through failovers. It sends mutations to the
//! head and spreads reads over the serving replicas. After a failure it looks
//! up the routing again and repeats the request as it was, including its
//! [`UpdateTag`], until the caller's time is over.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{
    ChainId, ChannelId, ChannelSeqNum, ClientId, FeatureFlags, NodeId, Result, RoutingInfoVersion,
    StatusCode, ThreeFsError,
};
use threefs_net::{Clock, Role, Security, TcpTransport, Transport};
use threefs_proto::services::{
    ChainEpoch, ChainSpace, ExtendChunk, ListChunks, QuerySpace, ReadChunks, ReadVersions,
    RemoveChunk, ReplaceChunk, RpcRequest, TruncateChunk, UpdateTag, WriteChunk,
};
use tokio::time::{Instant, sleep, timeout_at};

use crate::membership::{ChainRoute, Member, RouteSource, Snapshot};
use crate::route::nonce;

const PAUSE: Duration = Duration::from_millis(5);
const MAX_PAUSE: Duration = Duration::from_millis(250);
/// Reads avoid a replica for this long after it failed to answer.
const AVOID: Duration = Duration::from_secs(2);
/// Clients have no ID of their own in the cluster.
const CLIENT: NodeId = NodeId(0);

/// A request to one chain. The client fills in the current chain version.
pub trait Routed: RpcRequest + Send + Sync {
    /// Only the head accepts it, and repeating it needs an [`UpdateTag`].
    const MUTATES: bool;

    fn at(&mut self) -> &mut ChainEpoch;

    /// Whether servers recognize a repetition of this mutation. Without a
    /// receipt it is not repeated once it may have taken effect.
    fn has_receipt(&self) -> bool;
}

/// Mutations carry feature flags, reads do not repeat any effect.
macro_rules! routed {
    (mutations: $($request:ident),+) => {$(
        impl Routed for $request {
            const MUTATES: bool = true;

            fn at(&mut self) -> &mut ChainEpoch {
                &mut self.at
            }

            fn has_receipt(&self) -> bool {
                self.flags & FeatureFlags::SKIP_DEDUPLICATION.bits() == 0
            }
        }
    )+};
    (reads: $($request:ident),+) => {$(
        impl Routed for $request {
            const MUTATES: bool = false;

            fn at(&mut self) -> &mut ChainEpoch {
                &mut self.at
            }

            fn has_receipt(&self) -> bool {
                false
            }
        }
    )+};
}

routed!(mutations: WriteChunk, TruncateChunk, ExtendChunk, RemoveChunk, ReplaceChunk);
routed!(reads: ReadChunks, ReadVersions, ListChunks);

#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Longest wait for one server before asking again elsewhere.
    pub attempt: Duration,
    /// Connections to each server. All calls share them.
    pub connections: usize,
    /// The certificate of this process, if the cluster uses them.
    pub security: Security,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            attempt: Duration::from_secs(3),
            connections: 2,
            security: Security::trusted_network(),
        }
    }
}

#[derive(Default)]
struct Routes {
    latest: Option<Arc<Snapshot>>,
    fetches: u64,
}

/// Connections to one server, opened by the first call that needs them.
#[derive(Default)]
struct Link(tokio::sync::Mutex<Option<TcpTransport>>);

struct Lanes {
    client: ClientId,
    sequence: AtomicU64,
    /// Channels returned by their last user, and the number ever used.
    free: Mutex<(BTreeSet<u16>, u16)>,
}

/// One channel for mutations that follow each other. Run mutations of the
/// same chunk at the same time on different lanes, because a server refuses
/// a tag that is older than the last one of its channel.
pub struct Lane(Arc<Lanes>, ChannelId);

impl Lane {
    /// A tag for the next mutation. Keep it to repeat that mutation.
    #[must_use]
    pub fn tag(&self) -> UpdateTag {
        UpdateTag {
            client: self.0.client,
            channel: self.1,
            sequence: ChannelSeqNum(self.0.sequence.fetch_add(1, Ordering::Relaxed)),
        }
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        self.0.free.lock().unwrap().0.insert(self.1.get());
    }
}

/// Share it behind an `Arc`.
pub struct StorageClient<S> {
    source: Arc<S>,
    config: ClientConfig,
    routes: Mutex<Routes>,
    fetching: tokio::sync::Mutex<()>,
    links: Mutex<BTreeMap<(NodeId, SocketAddr), Arc<Link>>>,
    avoid: Mutex<BTreeMap<NodeId, Instant>>,
    turn: AtomicUsize,
    lanes: Arc<Lanes>,
    jitter: RandomState,
}

fn expired() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, "storage request timed out")
}

fn unavailable(reason: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, reason)
}

async fn within<T>(limit: Instant, work: impl Future<Output = Result<T>>) -> Result<T> {
    timeout_at(limit, work).await.map_err(|_| expired())?
}

/// How far an attempt got.
#[derive(Default)]
struct Progress {
    based_on: Option<RoutingInfoVersion>,
    /// The server may have received the request.
    sent: bool,
}

/// Callers only need to know that nobody took the request in time. A mismatch
/// between two versions of a chain would mean nothing to them, or something
/// else, and they would not try again.
fn refused(error: ThreeFsError) -> ThreeFsError {
    match error.code() {
        StatusCode::NotAdmitted | StatusCode::VersionMismatch => unavailable(error.message()),
        _ => error,
    }
}

/// A failure that another server or a later attempt can avoid.
fn transient(error: &ThreeFsError) -> bool {
    matches!(
        error.code(),
        StatusCode::VersionMismatch
            | StatusCode::NotAdmitted
            | StatusCode::Unavailable
            | StatusCode::TimedOut
    )
}

impl<S: RouteSource> StorageClient<S> {
    /// Identifies itself with a random number, so its tags never repeat.
    pub fn new(source: Arc<S>, config: ClientConfig) -> Result<Self> {
        if config.attempt.is_zero() || config.connections == 0 {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "storage client needs an attempt timeout and a connection",
            ));
        }
        Ok(Self {
            source,
            config,
            routes: Mutex::default(),
            fetching: tokio::sync::Mutex::default(),
            links: Mutex::default(),
            avoid: Mutex::default(),
            turn: AtomicUsize::new(0),
            lanes: Arc::new(Lanes {
                client: ClientId(u128::from_be_bytes(nonce()?)),
                sequence: AtomicU64::new(1),
                free: Mutex::default(),
            }),
            jitter: RandomState::new(),
        })
    }

    /// The lowest channel that is not in use. Each chunk keeps a record of
    /// every channel that changed it, and the number of those is limited.
    pub fn lane(&self) -> Result<Lane> {
        let mut free = self.lanes.free.lock().unwrap();
        let channel = match free.0.pop_first() {
            Some(channel) => channel,
            None => {
                let next = free.1;
                free.1 = next
                    .checked_add(1)
                    .ok_or_else(|| unavailable("too many mutations at the same time"))?;
                next
            }
        };
        Ok(Lane(Arc::clone(&self.lanes), ChannelId(channel)))
    }

    /// Send a request to its chain and return the final answer. The version
    /// in the request is ignored.
    ///
    /// `TimedOut` from a mutation means that it may or may not take effect,
    /// even later. Call again with the same request to find out. Any other
    /// error means that it had no effect, unless an earlier call timed out.
    ///
    /// A mutation that skips deduplication returns `TimedOut` as soon as its
    /// outcome is unknown. A server that refuses it with `NotAdmitted` or
    /// `VersionMismatch` did nothing, so those are still retried. Give it a guard on the version it replaces, and
    /// read the chunk to find out. A guard also stops a late duplicate.
    pub async fn call<R: Routed>(&self, mut request: R, budget: Duration) -> Result<R::Response> {
        let deadline = Instant::now() + budget;
        let turn = self.turn.fetch_add(1, Ordering::Relaxed);
        let mut failures = 0;
        let mut damaged = 0;
        let mut uncertain = false;
        let mut failed_at = None;
        loop {
            let mut progress = Progress::default();
            let error = match self
                .attempt(
                    &mut request,
                    turn + damaged,
                    failed_at,
                    deadline,
                    &mut progress,
                )
                .await
            {
                Ok(reply) => return Ok(reply),
                Err(error) => error,
            };
            failed_at = progress.based_on.or(failed_at);
            let lost = matches!(error.code(), StatusCode::Unavailable | StatusCode::TimedOut);
            uncertain |= R::MUTATES && progress.sent && lost;
            // Another replica may still have an intact copy.
            let copy = !R::MUTATES
                && damaged < 2
                && matches!(
                    error.code(),
                    StatusCode::ChecksumMismatch | StatusCode::Internal
                );
            damaged += usize::from(copy);
            let pause = self.pause(turn, failures);
            failures += 1;
            let repeatable = !uncertain || request.has_receipt();
            if !(transient(&error) || copy) || !repeatable || Instant::now() + pause >= deadline {
                // A lost attempt could still arrive after this answer.
                return Err(if uncertain {
                    ThreeFsError::new(
                        StatusCode::TimedOut,
                        format!("the mutation may have taken effect: {error}"),
                    )
                } else {
                    refused(error)
                });
            }
            sleep(pause).await;
        }
    }

    /// Random, so that the clients of a failed server do not return at once.
    fn pause(&self, turn: usize, failures: u32) -> Duration {
        let longest = PAUSE
            .saturating_mul(1 << failures.min(10))
            .min(MAX_PAUSE)
            .as_micros() as u64;
        let random = self.jitter.hash_one((turn, failures));
        Duration::from_micros(longest / 2 + random % (longest / 2 + 1))
    }

    /// One request to one server.
    async fn attempt<R: Routed>(
        &self,
        request: &mut R,
        turn: usize,
        failed_at: Option<RoutingInfoVersion>,
        deadline: Instant,
        progress: &mut Progress,
    ) -> Result<R::Response> {
        let limit = deadline.min(Instant::now() + self.config.attempt);
        let chain = request.at().chain;
        let mut snapshot = within(limit, self.snapshot(failed_at)).await?;
        if !snapshot.chains.contains_key(&chain) {
            snapshot = within(limit, self.snapshot(Some(snapshot.version))).await?;
        }
        progress.based_on = Some(snapshot.version);
        let route = snapshot.chains.get(&chain).ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, format!("{chain} does not exist"))
        })?;
        route.validate()?;
        let member = self.choose::<R>(route, turn)?;
        request.at().version = route.version;
        self.send(member, request, limit, &mut progress.sent).await
    }

    /// Ask one particular replica, once. For questions about the replica
    /// itself, which no other one can answer. The caller takes the member and
    /// the chain version in the request from the same routing snapshot, and
    /// starts over with a new one after an error.
    pub async fn ask<R: RpcRequest>(
        &self,
        member: &Member,
        request: &R,
        budget: Duration,
    ) -> Result<R::Response> {
        let limit = Instant::now() + budget.min(self.config.attempt);
        self.send(member, request, limit, &mut false).await
    }

    /// Room of a chain, which is that of its fullest serving replica.
    pub async fn space(&self, chain: ChainId, budget: Duration) -> Result<ChainSpace> {
        let deadline = Instant::now() + budget;
        let turn = self.turn.fetch_add(1, Ordering::Relaxed);
        let mut failed_at = None;
        let mut failures = 0;
        loop {
            let error = match self.fullest(chain, &mut failed_at, deadline).await {
                Ok(space) => return Ok(space),
                Err(error) => error,
            };
            let pause = self.pause(turn, failures);
            failures += 1;
            if !transient(&error) || Instant::now() + pause >= deadline {
                return Err(refused(error));
            }
            sleep(pause).await;
        }
    }

    async fn fullest(
        &self,
        chain: ChainId,
        failed_at: &mut Option<RoutingInfoVersion>,
        deadline: Instant,
    ) -> Result<ChainSpace> {
        let limit = deadline.min(Instant::now() + self.config.attempt);
        let mut snapshot = within(limit, self.snapshot(*failed_at)).await?;
        if !snapshot.chains.contains_key(&chain) {
            snapshot = within(limit, self.snapshot(Some(snapshot.version))).await?;
        }
        *failed_at = Some(snapshot.version);
        let route = snapshot.chains.get(&chain).ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, format!("{chain} does not exist"))
        })?;
        let request = QuerySpace {
            at: ChainEpoch {
                chain,
                version: route.version,
            },
        };
        let mut fullest: Option<ChainSpace> = None;
        for member in route.serving() {
            let left = deadline.saturating_duration_since(Instant::now());
            let space = self.ask(member, &request, left).await?;
            let free = |space: &ChainSpace| {
                let slots = space.slots.saturating_sub(space.used);
                slots.saturating_mul(space.slot_bytes.into())
            };
            if fullest.as_ref().is_none_or(|old| free(&space) < free(old)) {
                fullest = Some(space);
            }
        }
        fullest.ok_or_else(|| unavailable("no replica of this chain serves"))
    }

    async fn send<R: RpcRequest>(
        &self,
        member: &Member,
        request: &R,
        limit: Instant,
        sent: &mut bool,
    ) -> Result<R::Response> {
        let mut packet = request.encode_request(1)?;
        let transport = within(limit, self.connection(member))
            .await
            .inspect_err(|_| self.shun(member.node))?;
        // The connection has a clock of its own.
        let left = limit.saturating_duration_since(Instant::now());
        packet.header.deadline_micros = transport.now_micros() + left.as_micros().max(1) as u64;
        *sent = true;
        let reply = transport
            .call(member.node, packet)
            .await
            .inspect_err(|error| {
                if transient(error) && error.code() != StatusCode::VersionMismatch {
                    self.shun(member.node);
                }
            })?;
        R::decode_response(1, &reply)
    }

    fn shun(&self, node: NodeId) {
        let until = Instant::now() + AVOID;
        self.avoid.lock().unwrap().insert(node, until);
    }

    fn choose<'a, R: Routed>(&self, route: &'a ChainRoute, turn: usize) -> Result<&'a Member> {
        let serving: Vec<_> = route.serving().collect();
        if R::MUTATES || serving.len() < 2 {
            return serving
                .first()
                .copied()
                .ok_or_else(|| unavailable("no replica of this chain serves"));
        }
        let now = Instant::now();
        let mut avoid = self.avoid.lock().unwrap();
        avoid.retain(|_, until| *until > now);
        let start = turn % serving.len();
        let mut order = serving[start..].iter().chain(&serving[..start]);
        let healthy = order.find(|member| !avoid.contains_key(&member.node));
        // If all failed recently, prefer the one that did so first.
        let oldest = serving.iter().min_by_key(|member| avoid.get(&member.node));
        Ok(healthy.or(oldest).expect("serving replicas"))
    }

    /// The latest routing, newer than `failed_at` if there is any. Without
    /// an answer from the managers the last known one has to do.
    async fn snapshot(&self, failed_at: Option<RoutingInfoVersion>) -> Result<Arc<Snapshot>> {
        let (known, fetches) = {
            let routes = self.routes.lock().unwrap();
            (routes.latest.clone(), routes.fetches)
        };
        if let Some(known) = &known
            && failed_at.is_none_or(|version| known.version > version)
        {
            return Ok(Arc::clone(known));
        }
        let _one = self.fetching.lock().await;
        {
            let routes = self.routes.lock().unwrap();
            if routes.fetches != fetches
                && let Some(latest) = &routes.latest
            {
                return Ok(Arc::clone(latest));
            }
        }
        let next = match (self.source.snapshot().await, known) {
            (Ok(next), _) => next,
            (Err(_), Some(known)) => return Ok(known),
            (Err(error), None) => return Err(error),
        };
        let used: BTreeSet<_> = next
            .chains
            .values()
            .flat_map(|route| &route.members)
            .map(|member| (member.node, member.client))
            .collect();
        self.links
            .lock()
            .unwrap()
            .retain(|key, _| used.contains(key));
        let mut routes = self.routes.lock().unwrap();
        routes.fetches += 1;
        if routes
            .latest
            .as_ref()
            .is_none_or(|old| old.version < next.version)
        {
            routes.latest = Some(next);
        }
        Ok(routes.latest.clone().expect("just set"))
    }

    async fn connection(&self, member: &Member) -> Result<TcpTransport> {
        let key = (member.node, member.client);
        let link = Arc::clone(self.links.lock().unwrap().entry(key).or_default());
        let mut open = link.0.lock().await;
        if let Some(transport) = open.as_ref().filter(|transport| transport.is_connected()) {
            return Ok(transport.clone());
        }
        let count = self.config.connections;
        let transport = TcpTransport::connect_secure(
            &self.config.security,
            CLIENT,
            member.node,
            true,
            Role::Storage,
            member.client,
            count,
        )
        .await
        // Whatever the reason, this server cannot be reached.
        .map_err(|error| unavailable(error.message()))?;
        Ok(open.insert(transport).clone())
    }
}
