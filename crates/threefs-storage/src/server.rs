//! The storage daemon: one process per host with one engine per disk. Clients
//! use the typed API on one address. Other storage servers replicate through
//! a second address, which must not be reachable by clients. The two listeners
//! also have separate limits, so waiting client writes cannot use up the slots
//! that their own replication needs.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, FeatureFlags, LocalTargetState, NodeId,
    PublicTargetState, Result, StatusCode, TargetId, ThreeFsError, crc32c,
};
use threefs_net::{Clock, Role, Security, ServerLimits, TcpServer};
use threefs_proto::MessagePacket;
use threefs_proto::services::{
    AccessesListed, ChainEpoch, ChainSpace, ChunkAccess, ChunkChange, ChunkContent, ChunkGuard,
    ChunkMetadata, ChunkRange, ChunkRow, ChunkSummary, ChunkUpdated, ChunkVersion, ChunksListed,
    ChunksRead, EpochAdopted, ExtendChunk, FinishSync, ListAccesses, ListChunks, QueryChunk,
    QueryEpoch, QuerySpace, ReadChunks, ReadVersions, RemoveChunk, ReplaceChunk, RpcRequest,
    StoragePeerService, StorageService, SyncFinished, TruncateChunk, Unreachable, UpdateTag,
    VersionsRead, WriteChunk,
};
use tokio::sync::{Notify, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout, timeout_at};

use crate::ChainRoute;
use crate::comeback::{Closed, Comeback, Job, too_early};
use crate::epoch::{Epoch, not_admitted, unavailable};
use crate::health::Health;
use crate::links::{BUSY, Links};
use crate::membership::{Claim, Lease, Membership, Registration, Snapshot};
use crate::reach::{Neighbours, Reach};
use crate::relays::Relays;
use crate::repair::Step;
use crate::replica::Hot;
use crate::room;
use crate::target::Target;
use crate::wire::{Reply, Request};
use crate::{
    Content, EntryState, Guard, ListQuery, MAX_LIST_ROWS, Mutation, ReadRange, RequestId, value,
};

/// How long to try to register without some of the targets. Longer than it takes
/// the managers to notice that a server is gone.
const START_BUDGET: Duration = Duration::from_secs(30);
const RETRY: Duration = Duration::from_millis(5);
/// Between two looks at damaged chunks, and at those that need another one.
const CHUNK_PAUSE: Duration = Duration::from_millis(50);
const CHUNK_RETRY: Duration = Duration::from_secs(10);
/// Bytes to read at a time, and the shortest time from one scrub to the next.
const SCRUB_STEP: u64 = 1 << 20;
const SCRUB_PERIOD: Duration = Duration::from_secs(24 * 3600);
const MAX_RETRY: Duration = Duration::from_secs(1);
/// Between two looks for old tombstones. One look can take many of them.
const FORGET_INTERVAL: Duration = Duration::from_secs(10);

/// The formatted directory of one target.
#[derive(Debug, Clone)]
pub struct TargetPath {
    pub id: TargetId,
    pub path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct StorageConfig {
    /// Must match the managers and the formatted targets.
    pub cluster: u64,
    pub node: NodeId,
    /// Listening address of the client API.
    pub client: SocketAddr,
    /// Listening address for trusted storage servers.
    pub peer: SocketAddr,
    /// Client and peer address to announce, if they differ from the above.
    pub advertise: Option<(SocketAddr, SocketAddr)>,
    /// Clients and peers use separate slots. Other storage servers open up to
    /// two connections each, and this one opens one to itself.
    pub client_limits: ServerLimits,
    pub peer_limits: ServerLimits,
    pub targets: Vec<TargetPath>,
    /// Limits each call to another storage server.
    pub peer_timeout: Duration,
    /// A disk operation that takes longer means that the disk is lost. The
    /// same limit applies to a target that does not answer its peers. A server
    /// also starts without the targets that take longer to open.
    pub disk_timeout: Duration,
    /// Bytes per second that each target reads in the background to look for
    /// damaged chunks, about once a day. Zero turns it off. Damage that a
    /// request runs into is repaired in any case.
    pub scrub: u64,
    /// Forget removed chunks completely after this time, which frees their
    /// tombstones. Zero means never. A client that repeats an unguarded request
    /// for longer than this could apply it twice, if the chunk was removed in
    /// between. The time counts from the start of the server for older ones.
    pub forget_after: Duration,
    /// Send heartbeats and follow routing changes in the background. Without
    /// it the caller drives [`StorageServer::heartbeat`] and
    /// [`StorageServer::advance`], for instance with a simulated clock.
    pub background: bool,
    /// The certificate of this node, if the cluster uses them.
    pub security: Security,
}

/// What happened to the chunks of a target since its server started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChunkCounters {
    /// Found with bytes that are wrong or cannot be read.
    pub damaged: u64,
    /// Restored from another replica. A client may also have replaced some.
    pub repaired: u64,
    /// Damaged at the moment, and could not be restored yet.
    pub open: u64,
    /// Read to look for damage, and how often that covered all chunks.
    pub scrubbed: u64,
    pub passes: u64,
    /// Tombstones known at the moment, and those forgotten.
    pub tombstones: u64,
    pub forgotten: u64,
}

/// Bytes on the disk of a target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Usage {
    pub capacity: u64,
    pub free: u64,
    /// Taken by chunks. What is neither this nor free is lost at the end of
    /// regions.
    pub used: u64,
    pub log: u64,
}

/// What a hosted target is doing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetStatus {
    pub target: TargetId,
    /// The chain version it takes part in, if any.
    pub epoch: Option<(ChainId, ChainVersion)>,
    pub reads: bool,
    pub writes: bool,
    /// It leads a chain that refuses writes because a member is full.
    pub full: bool,
    pub chunks: ChunkCounters,
    /// What the engine uses, until the disk is released. The file system below
    /// may have less left.
    pub usage: Option<Usage>,
    /// It failed and only an operator can bring it back.
    pub waiting: bool,
    /// How often it came back without a restart of the server.
    pub returns: u64,
    /// Why it is not in service, or not completely.
    pub trouble: Option<ThreeFsError>,
}

struct Host {
    id: TargetId,
    /// Taken on shutdown, and while the target is out of its chain for longer.
    target: Mutex<Option<Arc<Target>>>,
    comeback: Comeback,
    current: Mutex<Option<Arc<Epoch>>>,
    trouble: Mutex<Option<ThreeFsError>>,
    reach: Reach,
    neighbours: Neighbours,
    /// A chain version that this target must not take part in, because it is
    /// about to report that it left. Changed only with the routing locked.
    left: Mutex<Option<(ChainId, ChainVersion)>>,
    /// Held while changing or advancing the chain version.
    transition: tokio::sync::Mutex<()>,
    wake: Notify,
}

impl Host {
    /// Why it cannot serve, and whether that lasts until an operator helps.
    fn failure(&self) -> Option<(ThreeFsError, bool)> {
        let target = self.target.lock().unwrap().clone();
        match target {
            Some(target) => Some((target.health.failure()?, target.health.is_lasting())),
            None => self.comeback.closed().map(|c| (c.failure, c.lasting)),
        }
    }

    fn claim(&self) -> Option<Claim> {
        // In this order, as the target is replaced the other way round.
        let target = self.target.lock().unwrap();
        match &*target {
            Some(target) => Some(target.claim()),
            None => self.comeback.closed().and_then(|closed| closed.claim),
        }
    }
}

/// The request may work later, and may have taken effect.
fn is_temporary(error: &ThreeFsError) -> bool {
    matches!(error.code(), StatusCode::Unavailable | StatusCode::TimedOut)
}

fn aborted(_: tokio::task::JoinError) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Internal, "storage task aborted")
}

/// Close a disk that nothing uses yet, which may take long.
fn close(target: Arc<Target>) -> Job {
    Job::Closing(tokio::task::spawn_blocking(move || {
        drop(target);
        Ok(())
    }))
}

/// Whether the managers know that this target left its chain.
fn is_out(routing: &Snapshot, target: TargetId) -> bool {
    routing.find(target).is_none_or(|(_, _, member)| {
        matches!(
            member.state,
            PublicTargetState::Offline | PublicTargetState::LastSrv
        )
    })
}

struct Node<M> {
    config: StorageConfig,
    membership: Arc<M>,
    /// Announced client and peer address.
    addresses: OnceLock<(SocketAddr, SocketAddr)>,
    /// See [`Registration::alone`].
    alone: OnceLock<bool>,
    /// Where this process finds its own peer port, whatever it announced.
    own_peer: OnceLock<SocketAddr>,
    lease: Arc<Lease>,
    links: Arc<Links>,
    hosts: Vec<Arc<Host>>,
    /// The latest routing. Locked while publishing an epoch, so that a newer
    /// snapshot cannot miss one that is about to start.
    routing: Mutex<Option<Arc<Snapshot>>>,
    active: RwLock<BTreeMap<ChainId, Arc<Epoch>>>,
    heartbeats: tokio::sync::Mutex<()>,
    wake: Notify,
    relays: Relays,
    closing: AtomicBool,
    /// Client calls in progress hold it shared, shutdown exclusively.
    calls: tokio::sync::RwLock<()>,
    /// Updates run to completion even if their client goes away.
    updates: Mutex<JoinSet<()>>,
}

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

fn stale(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, reason)
}

const STOPPING: &str = "storage server is shutting down";

fn stopping() -> ThreeFsError {
    unavailable(STOPPING)
}

impl<M: Membership> Node<M> {
    fn claims(&self) -> Vec<Claim> {
        self.hosts.iter().filter_map(|host| host.claim()).collect()
    }

    fn complaints(&self) -> Vec<Unreachable> {
        let of = |host: &Arc<Host>| {
            let target = host.id;
            let unreachable = host.neighbours.unreachable().into_iter();
            unreachable.map(move |(peer, (chain, chain_version))| Unreachable {
                target,
                peer,
                chain,
                chain_version,
            })
        };
        self.hosts.iter().flat_map(of).collect()
    }

    fn registration(&self) -> Result<Registration> {
        let (client, peer) = *self
            .addresses
            .get()
            .ok_or_else(|| unavailable("not started"))?;
        Ok(Registration {
            node: self.config.node,
            client,
            peer,
            claims: self.claims(),
            alone: self.alone.get().is_some_and(|alone| *alone),
        })
    }

    /// Renew the lease. Returns its duration.
    async fn heartbeat(&self) -> Result<Duration> {
        let _one = self.heartbeats.lock().await;
        if self.closing.load(Ordering::SeqCst) {
            return Err(stopping());
        }
        let sent = self.lease.now();
        let unreachable = self.complaints();
        let node = self.config.node;
        let beat = self.membership.heartbeat(node, self.claims(), unreachable);
        let grant = match beat.await {
            Err(error)
                if matches!(
                    error.code(),
                    StatusCode::VersionMismatch | StatusCode::NotFound
                ) =>
            {
                // Possibly only by a delayed copy of our own registration.
                // If a different disk serves now, registering fails.
                self.lease.revoke();
                self.membership.register(self.registration()?).await?;
                return Err(error);
            }
            result => result?,
        };
        let known = self.routing.lock().unwrap().as_ref().map(|s| s.version);
        if known > Some(grant.routing) {
            return Err(stale("management service lost routing changes"));
        }
        if known < Some(grant.routing) {
            let next = self.membership.snapshot().await?;
            if next.cluster != self.config.cluster || next.version < grant.routing {
                return Err(stale("routing snapshot of another cluster or time"));
            }
            self.install(next);
        }
        // Everything still open is part of the routing that this lease was
        // granted under. Extending it earlier could revive a replica that
        // was replaced while it had no lease.
        self.lease.extend(sent, grant.lease_micros);
        for order in grant.leave {
            for host in self.hosts.iter().filter(|host| host.id == order.target) {
                host.neighbours.order((order.chain, order.chain_version));
            }
        }
        Ok(Duration::from_micros(grant.lease_micros))
    }

    fn install(&self, next: Arc<Snapshot>) {
        let members = next.chains.values().flat_map(|route| &route.members);
        let mut peers: BTreeMap<_, _> = members.map(|m| (m.node, m.peer)).collect();
        peers.extend(self.own_peer.get().map(|&own| (self.config.node, own)));
        self.links.update(peers);
        let mut routing = self.routing.lock().unwrap();
        for (chain, epoch) in self.active.read().unwrap().iter() {
            if next.chains.get(chain).map(|route| route.version) != Some(epoch.version()) {
                epoch.close();
            }
        }
        *routing = Some(next);
        drop(routing);
        for host in &self.hosts {
            host.wake.notify_one();
        }
    }

    /// Bring one target in line with the latest routing. Returns false if the
    /// target is not at its destination, and waits for others to act.
    async fn advance(&self, host: &Host) -> Result<bool> {
        let _one = host.transition.lock().await;
        let result = self.step(host).await;
        *host.trouble.lock().unwrap() = result.as_ref().err().cloned();
        result
    }

    async fn step(&self, host: &Host) -> Result<bool> {
        if self.closing.load(Ordering::SeqCst) {
            return Err(stopping());
        }
        let Some(snapshot) = self.routing.lock().unwrap().clone() else {
            return Err(unavailable("no routing information yet"));
        };
        let disabled = snapshot.find(host.id).is_some_and(|(_, _, m)| m.disabled);
        if disabled {
            self.retire(host).await;
            self.give_up(host.id).await?;
            // Meanwhile the disk can be taken out.
            host.comeback.disabled();
            self.stop_opening(host).await?;
            self.release(host).await?;
            return Ok(true);
        }
        if let Some((_, _, member)) = snapshot.find(host.id) {
            let out = host.failure().is_some();
            host.comeback.enabled(member.enabled, out);
        }
        let target = self.present(host, &snapshot).await?;
        let Some((chain, route, member)) = snapshot.find(host.id) else {
            self.retire(host).await;
            return Ok(true);
        };
        route.validate()?;
        let current = host.current.lock().unwrap().clone();
        let current = current.filter(|e| e.core.chain == chain && e.version() == route.version);
        let epoch = match current {
            Some(epoch) => epoch,
            None => {
                self.retire(host).await;
                let (disk, version, role) = (Arc::clone(&target), route.version, member.state);
                let caught_up = target
                    .health
                    .run(move || disk.adopt(chain, version, role))
                    .await?;
                // The authority should soon know what this disk recorded.
                self.wake.notify_one();
                match member.state {
                    PublicTargetState::Serving | PublicTargetState::Syncing => {}
                    PublicTargetState::Waiting => return Ok(false),
                    PublicTargetState::Offline | PublicTargetState::LastSrv => {
                        return self
                            .report(host.id, chain, version, LocalTargetState::Online)
                            .await;
                    }
                }
                let epoch = Arc::new(Epoch::new(
                    chain,
                    route.clone(),
                    self.config.node,
                    target,
                    Arc::clone(&self.lease),
                    Arc::clone(&self.links),
                    caught_up,
                )?);
                let latest = self.routing.lock().unwrap();
                let version = latest.as_ref().and_then(|s| s.chains.get(&chain));
                if version.map(|r| r.version) != Some(epoch.version())
                    || self.closing.load(Ordering::SeqCst)
                {
                    return Err(unavailable("routing changed again"));
                }
                if *host.left.lock().unwrap() == Some((chain, epoch.version())) {
                    return Err(unavailable("leaving this chain version"));
                }
                // Isolating a target takes the same lock.
                if let Some(error) = epoch.core.target.health.failure() {
                    return Err(error);
                }
                self.active
                    .write()
                    .unwrap()
                    .insert(chain, Arc::clone(&epoch));
                *host.current.lock().unwrap() = Some(Arc::clone(&epoch));
                epoch
            }
        };
        epoch.advance().await?;
        if epoch.core.role == PublicTargetState::Syncing {
            if !epoch.caught_up.load(Ordering::SeqCst) {
                return Ok(false);
            }
            return self
                .report(host.id, chain, epoch.version(), LocalTargetState::UpToDate)
                .await;
        }
        Ok(true)
    }

    async fn report(
        &self,
        target: TargetId,
        chain: ChainId,
        version: ChainVersion,
        state: LocalTargetState,
    ) -> Result<bool> {
        if self.closing.load(Ordering::SeqCst) {
            return Err(stopping());
        }
        if let Some(error) = self.lost(target) {
            return Err(error);
        }
        let result = self.membership.report(target, chain, version, state).await;
        self.wake.notify_one();
        match result {
            Ok(()) => Ok(false),
            // The chain changed in the meantime. Follow it first.
            Err(error) if error.code() == StatusCode::VersionMismatch => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Tell the authority that a retired target no longer serves. That is
    /// true under any chain version, so follow changes made by others.
    async fn give_up(&self, target: TargetId) -> Result<()> {
        let mut attempts = 0..8;
        loop {
            let snapshot = self.membership.snapshot().await?;
            let Some((chain, route, member)) = snapshot.find(target) else {
                return Ok(());
            };
            if matches!(
                member.state,
                PublicTargetState::Offline | PublicTargetState::LastSrv
            ) {
                return Ok(());
            }
            let offline = LocalTargetState::Offline;
            match self
                .membership
                .report(target, chain, route.version, offline)
                .await
            {
                Err(error)
                    if error.code() == StatusCode::VersionMismatch && attempts.next().is_some() => {
                }
                result => return result,
            }
        }
    }

    fn lost(&self, target: TargetId) -> Option<ThreeFsError> {
        let host = self.hosts.iter().find(|host| host.id == target)?;
        host.failure().map(|(error, _)| error)
    }

    /// The target, if it may take part in a chain. One that had to leave is
    /// opened again once that is allowed. See `comeback.rs`.
    async fn present(&self, host: &Host, routing: &Snapshot) -> Result<Arc<Target>> {
        let target = host.target.lock().unwrap().clone();
        if let Some(target) = target.filter(|target| target.health.failure().is_none()) {
            return Ok(target);
        }
        self.isolate(host);
        host.comeback.left(self.lease.now());
        let claim = host.claim();
        // Managers that lost their record hide a chain until they know its state.
        let adopted = claim.and_then(|claim| claim.adopted);
        if adopted.is_some() && routing.find(host.id).is_none() {
            return Err(unavailable("its chain is not in the routing"));
        }
        if !is_out(routing, host.id) {
            return Err(unavailable("leaving the chain"));
        }
        self.release(host).await?;
        let asked = host.comeback.due(self.lease.now())?;
        if !asked && claim.is_some() {
            self.check_way_back(host, routing).await?;
        }
        let target = self.reopen(host, asked).await?;
        if claim.is_none() {
            match self.introduce(host, target.claim()).await {
                Ok(Ok(())) => {}
                Ok(Err(refused)) => {
                    *host.comeback.job.lock().await = Some(close(target));
                    return Err(refused);
                }
                Err(error) => {
                    *host.comeback.job.lock().await = Some(Job::Opened(target));
                    return Err(error);
                }
            }
        }
        // The other way round it would be missing for a moment.
        *host.target.lock().unwrap() = Some(Arc::clone(&target));
        host.comeback.returned(self.lease.now());
        host.reach.reset();
        self.wake.notify_one();
        Ok(target)
    }

    /// Show the managers a disk that this process has not had in use before. They
    /// may refuse it, which is the inner error. After the outer one, try again.
    async fn introduce(&self, host: &Host, claim: Claim) -> Result<Result<()>> {
        // Until this is over, no heartbeat may belong to either registration.
        let _one = self.heartbeats.lock().await;
        let before = self.registration()?;
        let mut with = before.clone();
        with.claims.push(claim);
        match self.membership.register(with).await {
            Ok(()) => {
                host.comeback.found(claim);
                Ok(Ok(()))
            }
            // If it took effect, the next heartbeat registers the rest again.
            Err(error) if is_temporary(&error) => Err(error),
            Err(error) => {
                // The managers hold a refused disk against the whole server.
                // Take it back, and repeat all of this if that fails.
                self.membership.register(before).await?;
                host.comeback.failed(&error);
                Ok(Err(error))
            }
        }
    }

    /// Close a disk that was opened for a target which is not wanted now.
    async fn stop_opening(&self, host: &Host) -> Result<()> {
        let mut job = host.comeback.job.lock().await;
        let opened = match job.take() {
            Some(Job::Opening(opening)) if !opening.is_finished() => {
                *job = Some(Job::Opening(opening));
                return Err(unavailable("the disk is still being opened"));
            }
            Some(Job::Opening(opening)) => {
                let opened = opening.await.ok();
                opened.and_then(|o| o.flatten().ok()).map(Arc::new)
            }
            Some(Job::Opened(target)) => Some(target),
            other => {
                *job = other;
                None
            }
        };
        if let Some(target) = opened {
            *job = Some(close(target));
        }
        Ok(())
    }

    /// Drop the engine of a target that left, and everything that it knew.
    async fn release(&self, host: &Host) -> Result<()> {
        let mut job = host.comeback.job.lock().await;
        let until = Instant::now() + CHUNK_PAUSE;
        loop {
            let busy = {
                let mut slot = host.target.lock().unwrap();
                match slot.take().map(Target::into_parts) {
                    None => false,
                    Some(Err(target)) => {
                        *slot = Some(target);
                        true
                    }
                    Some(Ok(target)) => {
                        // Work that ended only now may have found the disk bad.
                        if let Err(error) = target.engine.ensure_healthy() {
                            target.health.fail(error.message());
                        }
                        if let Some(reason) = target.ledger.verdict() {
                            target.health.fail(&reason);
                        }
                        let failure = target.health.failure();
                        host.comeback.close(Closed {
                            claim: Some(target.claim()),
                            lasting: target.health.is_lasting() || failure.is_none(),
                            failure: failure.unwrap_or_else(|| unavailable("target is disabled")),
                            ledger: Arc::clone(&target.ledger),
                        });
                        let close = move || {
                            let flushed = target.engine.ensure_healthy();
                            flushed.and_then(|()| target.engine.flush())
                        };
                        *job = Some(Job::Closing(tokio::task::spawn_blocking(close)));
                        false
                    }
                }
            };
            if !busy {
                break;
            }
            if Instant::now() >= until {
                return Err(unavailable("earlier work on the disk has not ended"));
            }
            sleep(Duration::from_millis(1)).await;
        }
        let Some(Job::Closing(closing)) = &mut *job else {
            return Ok(());
        };
        let result = timeout(self.config.disk_timeout, closing)
            .await
            .map_err(|_| unavailable("the disk is still being closed"))?;
        *job = None;
        let result = result.map_err(|_| unavailable("closing the disk was aborted"))?;
        if let (Err(failure), Some(closed)) = (result, host.comeback.closed())
            && !closed.lasting
        {
            host.comeback.close(Closed {
                failure,
                lasting: true,
                ..closed
            });
        }
        Ok(())
    }

    /// A target that cannot reach the others would only block the chain again.
    async fn check_way_back(&self, host: &Host, routing: &Snapshot) -> Result<()> {
        let patience = Reach::interval(self.config.disk_timeout).min(self.config.peer_timeout);
        let Some((chain, route, _)) = routing.find(host.id) else {
            return Ok(());
        };
        let query = QueryEpoch {
            at: ChainEpoch {
                chain,
                version: route.version,
            },
        };
        let ask = async |node| {
            let answer = timeout(patience, self.links.ask(node, &query)).await;
            answer.unwrap_or_else(|_| Err(ThreeFsError::new(StatusCode::TimedOut, "no answer")))
        };
        // It takes part in nothing, so any answer will do.
        if let Err(error) = ask(self.config.node).await
            && error.code() == StatusCode::TimedOut
        {
            return Err(unavailable("this server does not answer its peers"));
        }
        for member in route.serving().filter(|member| member.target != host.id) {
            ask(member.node)
                .await
                .map_err(|error| unavailable(format!("cannot reach {}: {error}", member.node)))?;
        }
        Ok(())
    }

    async fn reopen(&self, host: &Host, asked: bool) -> Result<Arc<Target>> {
        let closed = host.comeback.closed().ok_or_else(stopping)?;
        let mut job = host.comeback.job.lock().await;
        // It is looked at again soon.
        let mut patience = CHUNK_PAUSE;
        if job.is_none() {
            let disk = self.config.targets.iter().find(|disk| disk.id == host.id);
            let (id, path) = (host.id, disk.expect("has a host").path.clone());
            let (cluster, limit) = (self.config.cluster, self.config.disk_timeout);
            if asked {
                closed.ledger.forgive(self.config.scrub > 0);
            }
            let (before, ledger) = (closed.claim, closed.ledger);
            let open = move || Target::reopen(&path, cluster, id, limit, before.as_ref(), ledger);
            let open = tokio::task::spawn_blocking(move || Ok(open()));
            *job = Some(Job::Opening(open));
            patience = limit;
        }
        let result = match &mut *job {
            Some(Job::Opening(opening)) => timeout(patience, opening)
                .await
                .map_err(|_| unavailable("the disk is still being opened"))?,
            Some(Job::Opened(target)) => {
                let target = Arc::clone(target);
                *job = None;
                return Ok(target);
            }
            _ => return Err(unavailable("the disk is still being closed")),
        };
        *job = None;
        let result = result.map_err(|_| unavailable("opening the disk was aborted"))?;
        result.flatten().map(Arc::new).inspect_err(|error| {
            // Without a claim nothing of this process can still use it.
            if !too_early(error) || closed.claim.is_none() {
                host.comeback.failed(error);
            }
        })
    }

    /// Look after the disks. A lost one stops serving at once, so that the
    /// chain can go on without it while the other targets keep the lease.
    async fn check_disks(&self) -> Result<()> {
        let mut lost = Vec::new();
        for host in &self.hosts {
            let Some(target) = host.target.lock().unwrap().clone() else {
                // A report from before could still bring it back into a chain.
                if host.comeback.closed().is_some() {
                    lost.push(host.id);
                }
                continue;
            };
            let engine = target.engine.ensure_healthy();
            target.health.examine(self.lease.now(), engine);
            if target.health.failure().is_some() {
                self.isolate(host);
                lost.push(host.id);
            } else {
                target.tidy_if_idle();
            }
        }
        let routing = self.routing.lock().unwrap().clone();
        let mut result = Ok(());
        for target in lost {
            // Repeat it if an earlier report of ours, still under way when
            // the disk failed, brought the target back.
            let given_up = routing.as_ref().is_some_and(|r| is_out(r, target));
            // It may be open again by now.
            if !given_up && self.lost(target).is_some() {
                result = result.and(self.give_up(target).await);
                self.wake.notify_one();
            }
        }
        result
    }

    /// Test whether a target answers its peers, and give it up after a while
    /// if it does not. See `reach.rs`.
    async fn check_replication(&self, host: &Host) -> Result<()> {
        let patience = Reach::interval(self.config.disk_timeout).min(self.config.peer_timeout);
        let Some((target, chain, version)) = self.dispensable(host) else {
            host.reach.reset();
            // The only one that serves stays, but it may have to complain
            // about a replica that catches up.
            match self.taking_part(host) {
                Some((_, chain, route)) => {
                    let at = (chain, route.version);
                    self.check_neighbours(host, at, patience).await;
                }
                None => host.neighbours.update(0, Default::default(), &[]),
            }
            return Ok(());
        };
        if host.neighbours.ordered() == Some((chain, version)) {
            let reason = "another member of the chain cannot be reached";
            return self
                .leave(host, &target, (chain, version), reason, false)
                .await;
        }
        let at = ChainEpoch { chain, version };
        let Err(error) = timeout(patience, self.ask_itself(at))
            .await
            .unwrap_or_else(|_| Err(unavailable("no answer")))
        else {
            host.reach.reset();
            self.check_neighbours(host, (chain, version), patience)
                .await;
            return Ok(());
        };
        if !host.reach.failed(self.lease.now(), (chain, version)) {
            return Ok(());
        }
        let reason = format!("replication hangs: {error}");
        self.leave(host, &target, (chain, version), &reason, false)
            .await
    }

    /// Ask everyone else in the chain, all at the same time.
    async fn check_neighbours(&self, host: &Host, at: (ChainId, ChainVersion), patience: Duration) {
        let epoch = host.current.lock().unwrap().clone();
        let Some(epoch) = epoch.filter(|e| (e.core.chain, e.version()) == at) else {
            return;
        };
        let mut asked = JoinSet::new();
        let route = &epoch.core.route;
        for member in route.serving().chain(route.syncing()) {
            let (target, node) = (member.target, member.node);
            if target != host.id {
                let epoch = Arc::clone(&epoch);
                asked.spawn(async move {
                    let answer = timeout(patience, epoch.query(node)).await;
                    (target, matches!(answer, Ok(Ok(_))))
                });
            }
        }
        let answers = asked.join_all().await;
        host.neighbours.update(self.lease.now(), at, &answers);
    }

    /// The target if the others in its chain can do without it. Never the last
    /// serving member.
    fn dispensable(&self, host: &Host) -> Option<(Arc<Target>, ChainId, ChainVersion)> {
        let (target, chain, route) = self.taking_part(host)?;
        let others = route.serving().any(|other| other.target != host.id);
        others.then_some((target, chain, route.version))
    }

    /// A healthy target that serves in its chain or catches up.
    fn taking_part(&self, host: &Host) -> Option<(Arc<Target>, ChainId, ChainRoute)> {
        let target = host.target.lock().unwrap().clone();
        let target = target.filter(|target| target.health.failure().is_none())?;
        let routing = self.routing.lock().unwrap().clone()?;
        let (chain, route, member) = routing.find(host.id)?;
        let expected = matches!(
            member.state,
            PublicTargetState::Serving | PublicTargetState::Syncing
        );
        let fits = expected
            && !member.disabled
            && route.validate().is_ok()
            && self.lease.check().is_ok()
            && !self.closing.load(Ordering::SeqCst);
        fits.then(|| (target, chain, route.clone()))
    }

    /// Take a target out of this very chain version. If several members want
    /// to go at once, the others then find out whether they are the last one.
    /// If it is `lasting`, the target does not return by itself.
    async fn leave(
        &self,
        host: &Host,
        target: &Target,
        (chain, version): (ChainId, ChainVersion),
        reason: &str,
        lasting: bool,
    ) -> Result<()> {
        {
            // Stop first. Nothing may start again under this version.
            let _routing = self.routing.lock().unwrap();
            *host.left.lock().unwrap() = Some((chain, version));
            if let Some(epoch) = host.current.lock().unwrap().as_ref() {
                epoch.close();
            }
        }
        let offline = LocalTargetState::Offline;
        let report = self.membership.report(host.id, chain, version, offline);
        match report.await {
            Ok(()) => {
                match lasting {
                    true => target.health.fail(reason),
                    false => target.health.fail_for_now(reason),
                }
                self.isolate(host);
                self.wake.notify_one();
                Ok(())
            }
            // The chain changed first. Follow it.
            Err(error) if error.code() == StatusCode::VersionMismatch => {
                host.reach.reset();
                self.wake.notify_one();
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Restore chunks that could not be read, and give up the disk if it is
    /// getting worse. See `ledger.rs`.
    async fn check_chunks(&self, host: &Host, all: bool) -> Result<()> {
        let Some(target) = host.target.lock().unwrap().clone() else {
            return Ok(());
        };
        let ledger = &target.ledger;
        let epoch = host.current.lock().unwrap().clone();
        let mut result = Ok(());
        if let Some(epoch) = epoch.filter(|epoch| epoch.joined() && epoch.check().is_ok()) {
            for id in ledger.take_suspects(all) {
                if let Err(error) = epoch.repair(&id).await {
                    ledger.postpone(id);
                    result = Err(error);
                }
            }
        }
        if let Some(reason) = ledger.verdict()
            && let Some((target, chain, version)) = self.dispensable(host)
        {
            return self
                .leave(host, &target, (chain, version), &reason, true)
                .await;
        }
        result
    }

    /// `None` if the target takes part in no chain at the moment.
    async fn scrub(&self, host: &Host, bytes: u64) -> Result<Option<Step>> {
        let epoch = host.current.lock().unwrap().clone();
        match epoch.filter(|epoch| epoch.joined() && epoch.check().is_ok()) {
            Some(epoch) => epoch.scrub(bytes).await.map(Some),
            None => Ok(None),
        }
    }

    /// What a neighbour needs from a target of this server, by the same way.
    async fn ask_itself(&self, at: ChainEpoch) -> Result<()> {
        let node = self.config.node;
        let adopted = self.links.ask(node, &QueryEpoch { at: at.clone() }).await?;
        if adopted.version != at.version {
            return Err(unavailable(format!("still at {}", adopted.version)));
        }
        let request = Request::Inspect.packet(at.chain, at.version, &ChunkId::new(b"_"), 1)?;
        let reply = self.links.send(node, request).await?;
        Reply::decode(&reply).map(drop)
    }

    /// Its disk work may still go on, but nobody will hear of it. That is as
    /// good as a crash.
    fn isolate(&self, host: &Host) {
        let _routing = self.routing.lock().unwrap();
        let current = host.current.lock().unwrap().take();
        if let Some(epoch) = current {
            epoch.close();
            self.forget(&epoch);
        }
    }

    fn forget(&self, epoch: &Arc<Epoch>) {
        let mut active = self.active.write().unwrap();
        if active
            .get(&epoch.core.chain)
            .is_some_and(|other| Arc::ptr_eq(other, epoch))
        {
            active.remove(&epoch.core.chain);
        }
    }

    async fn retire(&self, host: &Host) {
        let current = host.current.lock().unwrap().clone();
        if let Some(epoch) = current {
            // Keep it visible until its work is drained, then forget it. In
            // between it answers that it is unavailable.
            tokio::select! {
                () = epoch.retire() => {}
                _ = epoch.core.target.health.failed() => epoch.close(),
            }
            self.forget(&epoch);
            *host.current.lock().unwrap() = None;
        }
    }

    /// The epoch a request is meant for. Nothing has happened on an error.
    fn epoch(&self, chain: ChainId, version: Option<ChainVersion>) -> Result<Arc<Epoch>> {
        if self.closing.load(Ordering::SeqCst) {
            return Err(not_admitted(STOPPING));
        }
        let Some(epoch) = self.active.read().unwrap().get(&chain).cloned() else {
            let routing = self.routing.lock().unwrap().clone();
            let latest = routing
                .as_ref()
                .and_then(|s| Some(s.chains.get(&chain)?.version));
            let hosted = routing.is_none_or(|s| {
                let members = s.chains.get(&chain).map(|r| &r.members[..]);
                members
                    .unwrap_or_default()
                    .iter()
                    .any(|m| m.node == self.config.node)
            });
            return Err(if hosted {
                self.wake.notify_one();
                not_admitted("target is not in service")
            } else {
                // The caller may know a chain that is new to this server.
                let known = version.is_none() || version <= latest;
                if !known {
                    self.wake.notify_one();
                }
                stale("chain is not hosted here, refresh routing")
            });
        };
        if let Some(version) = version
            && version != epoch.version()
        {
            if version > epoch.version() {
                self.wake.notify_one();
            }
            return Err(stale(format!(
                "{chain} is at {}, not {version}",
                epoch.version()
            )));
        }
        epoch
            .check()
            .map_err(|error| not_admitted(error.message()))?;
        Ok(epoch)
    }

    async fn update(
        self: &Arc<Self>,
        at: ChainEpoch,
        id: ChunkId,
        tag: UpdateTag,
        flags: u32,
        guard: Guard,
        op: Mutation,
    ) -> Result<ChunkUpdated> {
        let flags = FeatureFlags::from_bits(flags)?;
        let epoch = self.epoch(at.chain, Some(at.version))?;
        let request = RequestId {
            client: tag.client,
            channel: tag.channel,
            sequence: tag.sequence,
        };
        epoch.admit_update()?;
        let (done, outcome) = oneshot::channel();
        {
            let mut updates = self.updates.lock().unwrap();
            while updates.try_join_next().is_some() {}
            if self.closing.load(Ordering::SeqCst) {
                return Err(not_admitted(STOPPING));
            }
            let node = Arc::clone(self);
            updates.spawn(async move {
                let result = epoch.update(&id, request, guard, op, flags).await;
                if epoch.unfinished.load(Ordering::SeqCst) {
                    node.wake_target(epoch.target());
                }
                let _ = done.send(result);
            });
        }
        let version = outcome.await.map_err(|_| stopping())??;
        Ok(ChunkUpdated { version })
    }

    /// Targets on the same file system, including this one.
    fn sharing(&self, target: &Target) -> usize {
        let same = |host: &&Arc<Host>| {
            let other = host.target.lock().unwrap();
            other
                .as_ref()
                .is_some_and(|other| other.device == target.device)
        };
        self.hosts.iter().filter(same).count()
    }

    /// Learn how full the chain is, if this target leads it.
    async fn check_space(&self, host: &Host) -> Result<()> {
        let epoch = host.current.lock().unwrap().clone();
        match epoch.filter(|epoch| epoch.is_head() && epoch.joined() && epoch.check().is_ok()) {
            Some(epoch) => epoch.measure().await,
            None => Ok(()),
        }
    }

    /// Forget old tombstones of the chain, if this target leads it. Returns
    /// whether there may be more right away.
    async fn forget_old(&self, host: &Host) -> Result<bool> {
        let epoch = host.current.lock().unwrap().clone();
        let age = Some(self.config.forget_after).filter(|age| !age.is_zero());
        let age = age.map(|age| u64::try_from(age.as_micros()).unwrap_or(u64::MAX));
        match epoch.filter(|epoch| epoch.joined() && epoch.check().is_ok()) {
            Some(epoch) => epoch.forget_old(self.lease.now(), age).await,
            None => Ok(false),
        }
    }

    fn wake_target(&self, target: TargetId) {
        for host in self.hosts.iter().filter(|host| host.id == target) {
            host.wake.notify_one();
        }
    }

    async fn serve_peer(self: Arc<Self>, packet: MessagePacket) -> Result<MessagePacket> {
        if matches!(
            packet.header.method_id,
            QueryEpoch::METHOD_ID | FinishSync::METHOD_ID
        ) {
            return Peer(self).dispatch(&packet).await;
        }
        if !Request::is_private(&packet) {
            // This address may have belonged to the client API of another
            // process when the caller learned it.
            return Err(stale("not a replication request, refresh routing"));
        }
        let (chain, version) = Request::address(&packet)?;
        let epoch = self.epoch(chain, Some(version))?;
        let _place = if Request::is_forward(&packet) {
            let place = self.relays.enter(epoch.core.successors());
            Some(place.ok_or_else(|| not_admitted(BUSY))?)
        } else {
            None
        };
        epoch.core.handle(packet).await
    }

    /// Stop acknowledging anything, at once.
    fn close(&self) {
        self.closing.store(true, Ordering::SeqCst);
        let _routing = self.routing.lock().unwrap();
        for epoch in self.active.read().unwrap().values() {
            epoch.close();
        }
    }
}

fn ranges(ranges: Vec<ChunkRange>) -> Vec<ReadRange> {
    let convert = |r: ChunkRange| ReadRange {
        id: r.chunk,
        offset: r.offset,
        len: r.len,
    };
    ranges.into_iter().map(convert).collect()
}

struct Client<M>(Arc<Node<M>>);

impl<M: Membership> Client<M> {
    /// Like [`StorageService::dispatch`]. Most reads are of one popular value,
    /// whose checksum is known, so its bytes are not even looked at.
    async fn serve(&self, packet: &MessagePacket) -> Result<MessagePacket> {
        let (response, hot) = match packet.header.method_id {
            ReadChunks::METHOD_ID => {
                let request = ReadChunks::decode_request(packet)?;
                let Some((_, hot)) = self.hot(&request.at, &request.ranges) else {
                    let result = self.read_chunks(request).await;
                    return ReadChunks::encode_response(packet, result);
                };
                let values = vec![Some(hot.data.clone())];
                let result = Ok(ChunksRead { values });
                (ReadChunks::encode_response(packet, result), hot)
            }
            ReadVersions::METHOD_ID => {
                let request = ReadVersions::decode_request(packet)?;
                let known = request.flags & !ReadVersions::BACKGROUND == 0;
                let hot = self.hot(&request.at, &request.ranges);
                let Some((epoch, hot)) = hot.filter(|_| known) else {
                    let result = self.read_versions(request).await;
                    return ReadVersions::encode_response(packet, result);
                };
                if request.flags & ReadVersions::BACKGROUND == 0 {
                    let accesses = &epoch.core.target.accesses;
                    accesses.record(request.ranges.iter().map(|range| &range.chunk));
                }
                let values = vec![ChunkVersion {
                    version: hot.version,
                    content: ChunkContent::Data(hot.data.clone()),
                }];
                let result = Ok(VersionsRead { values });
                (ReadVersions::encode_response(packet, result), hot)
            }
            _ => return self.dispatch(packet).await,
        };
        let mut response = response?;
        if let Some(crc) = hot.crc {
            response.payload.know(&hot.data, crc);
        }
        Ok(response)
    }

    fn hot(&self, at: &ChainEpoch, ranges: &[ChunkRange]) -> Option<(Arc<Epoch>, Hot)> {
        let [range] = ranges else {
            return None;
        };
        let epoch = self.0.epoch(at.chain, Some(at.version)).ok()?;
        let hot = epoch.hot(&ReadRange {
            id: range.chunk.clone(),
            offset: range.offset,
            len: range.len,
        })?;
        Some((epoch, hot))
    }
}

impl<M: Membership> StorageService for Client<M> {
    async fn query_chunk(&self, request: QueryChunk) -> Result<ChunkMetadata> {
        let epoch = self.0.epoch(request.chain, None)?;
        let view = epoch.inspect(self.0.config.node, &request.chunk).await?;
        let latest = view.pending.as_ref().or(view.committed.as_ref());
        let updated = latest
            .ok_or_else(|| ThreeFsError::new(StatusCode::NotFound, "chunk not found"))?
            .version;
        let data = match &view.committed {
            Some(image) => match value::open(image)?.content {
                Content::Absent => Default::default(),
                Content::Data(bytes) | Content::Sealed(bytes) => bytes,
            },
            None => Default::default(),
        };
        Ok(ChunkMetadata {
            chain_version: epoch.version(),
            committed: view.committed.map_or(ChunkVer(0), |image| image.version),
            updated,
            size: data.len() as u32,
            crc32c: crc32c(&data),
        })
    }

    async fn write_chunk(&self, r: WriteChunk) -> Result<ChunkUpdated> {
        let op = Mutation::Write {
            offset: r.offset,
            data: r.data,
        };
        self.0
            .update(r.at, r.chunk, r.tag, r.flags, Guard::Any, op)
            .await
    }

    async fn truncate_chunk(&self, r: TruncateChunk) -> Result<ChunkUpdated> {
        let op = Mutation::Truncate(r.len);
        self.0
            .update(r.at, r.chunk, r.tag, r.flags, Guard::Any, op)
            .await
    }

    async fn extend_chunk(&self, r: ExtendChunk) -> Result<ChunkUpdated> {
        let op = Mutation::Extend(r.len);
        self.0
            .update(r.at, r.chunk, r.tag, r.flags, Guard::Any, op)
            .await
    }

    async fn remove_chunk(&self, r: RemoveChunk) -> Result<ChunkUpdated> {
        let op = Mutation::Remove;
        self.0
            .update(r.at, r.chunk, r.tag, r.flags, Guard::Any, op)
            .await
    }

    async fn read_chunks(&self, request: ReadChunks) -> Result<ChunksRead> {
        let epoch = self.0.epoch(request.at.chain, Some(request.at.version))?;
        let values = epoch.read(&ranges(request.ranges)).await?;
        Ok(ChunksRead { values })
    }

    async fn replace_chunk(&self, r: ReplaceChunk) -> Result<ChunkUpdated> {
        let guard = match r.guard {
            ChunkGuard::Any => Guard::Any,
            ChunkGuard::Absent => Guard::Absent,
            ChunkGuard::Version(version) => Guard::Version(version),
        };
        let op = match r.change {
            ChunkChange::Put(data) => Mutation::Put(data),
            ChunkChange::Seal(descriptor) => Mutation::Seal(descriptor),
            ChunkChange::Remove => Mutation::Remove,
            ChunkChange::Write(offset, data) => Mutation::Write { offset, data },
            ChunkChange::Truncate(len) => Mutation::Truncate(len),
            ChunkChange::Resize(len) => Mutation::Resize(len),
        };
        self.0
            .update(r.at, r.chunk, r.tag, r.flags, guard, op)
            .await
    }

    async fn read_versions(&self, request: ReadVersions) -> Result<VersionsRead> {
        if request.flags & !ReadVersions::BACKGROUND != 0 {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "unsupported read flags",
            ));
        }
        let epoch = self.0.epoch(request.at.chain, Some(request.at.version))?;
        let ranges = ranges(request.ranges);
        let values = epoch.read_versioned(&ranges).await?;
        if request.flags & ReadVersions::BACKGROUND == 0 {
            let found = ranges.iter().zip(&values);
            let found = found.filter(|(_, value)| !matches!(value.content, Content::Absent));
            let accesses = &epoch.core.target.accesses;
            accesses.record(found.map(|(range, _)| &range.id));
        }
        let values = values.into_iter().map(|value| ChunkVersion {
            version: value.version,
            content: match value.content {
                Content::Absent => ChunkContent::Absent,
                Content::Data(data) => ChunkContent::Data(data),
                Content::Sealed(descriptor) => ChunkContent::Sealed(descriptor),
            },
        });
        Ok(VersionsRead {
            values: values.collect(),
        })
    }

    async fn list_chunks(&self, request: ListChunks) -> Result<ChunksListed> {
        let epoch = self.0.epoch(request.at.chain, Some(request.at.version))?;
        let query = ListQuery {
            prefix: request.prefix,
            after: request.after,
            limit: request.limit,
            tombstones: request.tombstones,
            reverse: request.reverse,
            peek: request.peek,
        };
        let page = epoch.list(&query).await?;
        let rows = page.entries.into_iter().map(|entry| ChunkRow {
            chunk: entry.id,
            version: entry.version,
            unverified: entry.unverified,
            summary: match entry.state {
                EntryState::Removed => ChunkSummary::Removed,
                EntryState::Live(len) => ChunkSummary::Data(len),
                EntryState::Sealed(descriptor) => ChunkSummary::Sealed(descriptor),
                EntryState::Damaged => ChunkSummary::Damaged,
            },
        });
        Ok(ChunksListed {
            rows: rows.collect(),
            next: page.next,
        })
    }

    async fn list_accesses(&self, request: ListAccesses) -> Result<AccessesListed> {
        // Also useful from a replica that does not serve yet or any more.
        let epoch = self.0.epoch(request.at.chain, Some(request.at.version))?;
        if request.chunks.len() > usize::from(MAX_LIST_ROWS) {
            return Err(invalid("too many chunks in one request"));
        }
        let accesses = request.chunks.iter().map(|chunk| {
            let access = epoch.core.target.accesses.get(chunk);
            ChunkAccess {
                last: access.last,
                count: access.count,
            }
        });
        Ok(AccessesListed {
            accesses: accesses.collect(),
        })
    }

    async fn query_space(&self, request: QuerySpace) -> Result<ChainSpace> {
        let epoch = self.0.epoch(request.at.chain, Some(request.at.version))?;
        let target = Arc::clone(&epoch.core.target);
        let sharing = self.0.sharing(&target);
        let health = Arc::clone(&target.health);
        health.run(move || target.space(sharing)).await
    }
}

/// Whether a listener takes all connections to this address, so that no other
/// process on this host can.
fn is_bound(listener: SocketAddr, address: SocketAddr) -> bool {
    let (ip, any) = (address.ip(), listener.ip().is_unspecified());
    // Another host may have the address, or a router in front of this one.
    let is_ours = || std::net::UdpSocket::bind((ip, 0)).is_ok();
    listener.port() == address.port()
        && !ip.is_unspecified()
        && (listener.ip() == ip || any && listener.is_ipv4() == ip.is_ipv4() && is_ours())
}

/// An address for connections within this host.
fn local(mut address: SocketAddr) -> SocketAddr {
    if address.ip().is_unspecified() {
        address.set_ip(match address.ip() {
            IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
        });
    }
    address
}

struct Peer<M>(Arc<Node<M>>);

impl<M: Membership> StoragePeerService for Peer<M> {
    async fn query_epoch(&self, request: QueryEpoch) -> Result<EpochAdopted> {
        // The version is a durable fact and needs no lease. A closed epoch
        // still has work in progress, though its record is just as binding.
        let epoch = {
            let active = self.0.active.read().unwrap();
            active.get(&request.at.chain).cloned()
        };
        if epoch.as_ref().map(|e| e.version()) < Some(request.at.version) {
            self.0.wake.notify_one();
        }
        let epoch = epoch.ok_or_else(|| unavailable("no chain version adopted"))?;
        let target = Arc::clone(&epoch.core.target);
        let sharing = self.0.sharing(&target);
        let health = Arc::clone(&target.health);
        Ok(EpochAdopted {
            version: epoch.version(),
            max_chunk: target.engine.config().max_chunk,
            floor: target.graves.floor(),
            room: health.run(move || target.room(sharing)).await?,
        })
    }

    async fn finish_sync(&self, request: FinishSync) -> Result<SyncFinished> {
        let epoch = self.0.epoch(request.at.chain, Some(request.at.version))?;
        if epoch.core.role != PublicTargetState::Syncing || !epoch.joined() {
            return Err(unavailable("replica is not catching up"));
        }
        let (target, version) = (Arc::clone(&epoch.core.target), epoch.version());
        let health = Arc::clone(&target.health);
        health.run(move || target.caught_up(version)).await?;
        epoch.caught_up.store(true, Ordering::SeqCst);
        self.0.wake_target(epoch.target());
        Ok(SyncFinished {})
    }
}

/// A running storage server. Dropping it stops all service at once, like a
/// crash. Use [`Self::shutdown`] to hand over without waiting for a lease.
pub struct StorageServer<M: Membership> {
    node: Arc<Node<M>>,
    client: Option<TcpServer>,
    peer: Option<TcpServer>,
    loops: Vec<JoinHandle<()>>,
}

impl<M: Membership> StorageServer<M> {
    /// Open and check all disks, start listening and register. The server
    /// refuses all requests until it holds a lease and has joined its chains.
    ///
    /// It starts without the disks that are missing or broken, unless all are.
    /// [`Self::status`] tells why, and [`Self::reopen_target`] brings them in
    /// later. Nothing is written to their directories. It also starts without
    /// those that take longer than [`StorageConfig::disk_timeout`] to open, even
    /// if none is left. They join by themselves when they are ready. But it fails
    /// if a directory holds the disk of another target, if another process uses a
    /// disk, or if the authority does not accept one that could be opened.
    pub async fn start(
        config: StorageConfig,
        membership: Arc<M>,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> Result<Self> {
        let ids: BTreeSet<_> = config.targets.iter().map(|t| t.id).collect();
        if ids.is_empty()
            || ids.len() != config.targets.len()
            || config.peer_timeout.is_zero()
            || config.disk_timeout.is_zero()
        {
            return Err(invalid("expected distinct targets and timeouts above zero"));
        }
        config.security.expect(Role::Storage, config.node)?;
        let limit = config.disk_timeout;
        let opening: Vec<_> = config
            .targets
            .iter()
            .map(|disk| {
                let (path, id, cluster) = (disk.path.clone(), disk.id, config.cluster);
                tokio::task::spawn_blocking(move || Target::start(&path, cluster, id, limit))
            })
            .collect();
        let until = Instant::now() + limit;
        let (mut hosts, mut failures) = (Vec::new(), Vec::new());
        for (disk, mut opening) in config.targets.iter().zip(opening) {
            let (target, comeback) = match timeout_at(until, &mut opening).await {
                Ok(result) => match result.map_err(aborted)?? {
                    Ok(target) => (Some(Arc::new(target)), Comeback::new(limit)),
                    Err(error) => {
                        let comeback = Comeback::without_disk(limit, &error);
                        failures.push(error);
                        (None, comeback)
                    }
                },
                Err(_) => (None, Comeback::slow(limit, opening)),
            };
            hosts.push(Arc::new(Host {
                id: disk.id,
                target: Mutex::new(target),
                comeback,
                current: Mutex::default(),
                trouble: Mutex::default(),
                reach: Reach::new(limit),
                neighbours: Neighbours::new(limit),
                left: Mutex::default(),
                transition: tokio::sync::Mutex::default(),
                wake: Notify::new(),
            }));
        }
        if failures.len() == hosts.len() {
            let reasons: Vec<_> = failures.iter().map(ThreeFsError::message).collect();
            let reasons = format!("no target can be opened: {}", reasons.join("; "));
            return Err(ThreeFsError::new(failures[0].code(), reasons));
        }
        let node = Arc::new(Node {
            membership,
            addresses: OnceLock::new(),
            alone: OnceLock::new(),
            own_peer: OnceLock::new(),
            lease: Arc::new(Lease::new(clock)),
            links: Arc::new(Links::new(
                config.security.clone(),
                config.node,
                config.peer_timeout,
            )),
            hosts,
            routing: Mutex::default(),
            active: RwLock::default(),
            heartbeats: tokio::sync::Mutex::default(),
            wake: Notify::new(),
            relays: Relays::new(config.peer_limits),
            closing: AtomicBool::new(false),
            calls: tokio::sync::RwLock::default(),
            updates: Mutex::default(),
            config,
        });
        let service = Arc::clone(&node);
        let client = TcpServer::bind_secure(
            node.config.client,
            node.config.client_limits,
            &node.config.security,
            move |_, packet| {
                let node = Arc::clone(&service);
                async move {
                    let _call = node.calls.read().await;
                    Client(Arc::clone(&node)).serve(&packet).await
                }
            },
        )
        .await?;
        let service = Arc::clone(&node);
        let peer = TcpServer::bind_secure(
            node.config.peer,
            node.config.peer_limits,
            &node.config.security,
            move |_, packet| Arc::clone(&service).serve_peer(packet),
        )
        .await?;
        let addresses = node
            .config
            .advertise
            .unwrap_or((client.local_addr(), peer.local_addr()));
        node.addresses.get_or_init(|| addresses);
        let alone = is_bound(client.local_addr(), addresses.0);
        node.alone.get_or_init(|| alone);
        node.own_peer.get_or_init(|| local(peer.local_addr()));
        let incomplete = node.claims().len() < node.hosts.len();
        let until = Instant::now() + START_BUDGET;
        loop {
            match node.membership.register(node.registration()?).await {
                // In some cases the managers give up a target only after the
                // lease of the process before this one, see `managed.rs`. Or
                // they are about to elect a leader.
                Err(error) if incomplete && is_temporary(&error) && Instant::now() < until => {
                    sleep(MAX_RETRY).await;
                }
                result => break result?,
            }
        }
        let mut server = Self {
            node,
            client: Some(client),
            peer: Some(peer),
            loops: Vec::new(),
        };
        if server.node.config.background {
            let node = Arc::clone(&server.node);
            server.loops.push(tokio::spawn(send_heartbeats(node)));
            let node = Arc::clone(&server.node);
            server.loops.push(tokio::spawn(watch_disks(node)));
            for host in &server.node.hosts {
                let node = Arc::clone(&server.node);
                let task = follow_routing(node, Arc::clone(host));
                server.loops.push(tokio::spawn(task));
                let node = Arc::clone(&server.node);
                let task = watch_replication(node, Arc::clone(host));
                server.loops.push(tokio::spawn(task));
                let node = Arc::clone(&server.node);
                let task = watch_space(node, Arc::clone(host));
                server.loops.push(tokio::spawn(task));
                let node = Arc::clone(&server.node);
                let task = watch_chunks(node, Arc::clone(host));
                server.loops.push(tokio::spawn(task));
                let node = Arc::clone(&server.node);
                let task = watch_tombstones(node, Arc::clone(host));
                server.loops.push(tokio::spawn(task));
            }
        }
        Ok(server)
    }

    /// Announced client and peer addresses.
    #[must_use]
    pub fn addresses(&self) -> (SocketAddr, SocketAddr) {
        *self.node.addresses.get().expect("set on start")
    }

    /// Renew the lease and stop serving any chain version that was replaced.
    pub async fn heartbeat(&self) -> Result<()> {
        self.node.heartbeat().await.map(drop)
    }

    /// Move all targets towards the latest known routing. Returns true once
    /// all of them are in service or unused. On an error call it again later.
    /// Otherwise it is enough to call it after the next change of routing or
    /// after the predecessor of a returning replica has finished its copy.
    pub async fn advance(&self) -> Result<bool> {
        let mut tasks = JoinSet::new();
        for host in &self.node.hosts {
            let (node, host) = (Arc::clone(&self.node), Arc::clone(host));
            tasks.spawn(async move { node.advance(&host).await });
        }
        let mut done = Ok(true);
        while let Some(result) = tasks.join_next().await {
            let result = result.map_err(|_| {
                ThreeFsError::new(StatusCode::Internal, "target transition aborted")
            })?;
            done = done.and_then(|all| Ok(result? && all));
        }
        done
    }

    /// Take targets with a lost disk out of service. The background tasks do
    /// this by themselves.
    pub async fn check_disks(&self) -> Result<()> {
        self.node.check_disks().await
    }

    /// Test whether all targets answer their peers. One that has not done so
    /// for [`StorageConfig::disk_timeout`] is given up, unless it is the last
    /// serving member of its chain. The background tasks do this by themselves.
    pub async fn check_replication(&self) -> Result<()> {
        let mut result = Ok(());
        for host in &self.node.hosts {
            result = result.and(self.node.check_replication(host).await);
        }
        result
    }

    /// Restore every chunk that a request or a scrub could not read from
    /// another replica. A target whose disk
    /// damages many of them, or does not accept writes, is given up, unless it
    /// is the last serving member of its chain. The background tasks do this by
    /// themselves.
    pub async fn check_chunks(&self) -> Result<()> {
        let mut result = Ok(());
        for host in &self.node.hosts {
            result = result.and(self.node.check_chunks(host, true).await);
        }
        result
    }

    /// Read about this many bytes of chunks on each target to look for damage.
    /// The next call continues there. Returns whether all targets are through.
    /// [`Self::check_chunks`] then restores what it found. The background tasks
    /// do this at the rate of [`StorageConfig::scrub`].
    pub async fn scrub(&self, bytes: u64) -> Result<bool> {
        let mut done = true;
        for host in &self.node.hosts {
            let step = self.node.scrub(host, bytes).await?;
            done &= step.is_none_or(|step| step.done);
        }
        Ok(done)
    }

    /// Ask the members of each chain that starts here how much space they have
    /// left. If one is nearly full, the chain refuses writes that need more
    /// with `NoSpace`. The background tasks do this by themselves.
    pub async fn check_space(&self) -> Result<()> {
        let mut result = Ok(());
        for host in &self.node.hosts {
            result = result.and(self.node.check_space(host).await);
        }
        result
    }

    /// Look once for removed chunks to forget, after the time in
    /// [`StorageConfig::forget_after`]. Returns whether there may be more right
    /// away. The background tasks do this by themselves.
    pub async fn forget_removed(&self) -> Result<bool> {
        let mut result = Ok(false);
        for host in &self.node.hosts {
            let more = self.node.forget_old(host).await;
            result = result.and_then(|other| Ok(more? || other));
        }
        result
    }

    /// Give up a target as if its disk had failed, for instance to replace a
    /// disk that is about to. It serves again after a restart or
    /// [`Self::reopen_target`]. On an error
    /// the target has stopped, but the management service does not know yet
    /// and will be told by the next [`Self::check_disks`].
    pub async fn fail_target(&self, target: TargetId, reason: &str) -> Result<()> {
        let host = self.host(target)?;
        let open = host.target.lock().unwrap().clone();
        match open {
            Some(target) => target.health.fail(reason),
            None => host.comeback.stay(),
        }
        self.node.check_disks().await
    }

    /// Open the disk of a target that left its chain again and let it catch up,
    /// whatever was wrong. This only asks for it. [`Self::advance`] or the
    /// background tasks do it once the management service knows that the target
    /// left and all earlier work on the disk has ended. If the disk cannot be
    /// opened, [`Self::status`] says why, and it takes another request.
    pub fn reopen_target(&self, target: TargetId) -> Result<()> {
        let host = self.host(target)?;
        if host.failure().is_none() {
            return Err(invalid("target has not failed"));
        }
        host.comeback.ask();
        host.wake.notify_one();
        Ok(())
    }

    fn host(&self, target: TargetId) -> Result<&Arc<Host>> {
        let host = self.node.hosts.iter().find(|host| host.id == target);
        host.ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, format!("{target} is not hosted here"))
        })
    }

    #[cfg(feature = "fault-injection")]
    fn hosted(&self, target: TargetId) -> Result<Arc<Target>> {
        let host = self.host(target)?;
        let disk = host.target.lock().unwrap().clone();
        disk.ok_or_else(|| host.failure().map_or_else(stopping, |(error, _)| error))
    }

    /// Let an operation on this disk hang until the returned sender is used or
    /// dropped. If the target was given up by then, the operation still stages an
    /// invalid write of `late`, and reports through the receiver whether that
    /// worked.
    #[cfg(feature = "fault-injection")]
    pub fn hang(
        &self,
        target: TargetId,
        late: Option<ChunkId>,
    ) -> Result<(std::sync::mpsc::Sender<()>, oneshot::Receiver<bool>)> {
        let target = self.hosted(target)?;
        let (release, held) = std::sync::mpsc::channel();
        let (done, ended) = oneshot::channel();
        let health = Arc::clone(&target.health);
        tokio::spawn(async move {
            let work = move || {
                let _ = held.recv();
                if let Some(error) = target.health.failure().is_none().then(stopping) {
                    return Err(error);
                }
                let Some(chunk) = late else {
                    return Ok(());
                };
                let next = ChunkVer(target.engine.get(&chunk)?.meta().version.get() + 1);
                let staged = target.engine.stage(chunk, next, b"late");
                let _ = done.send(staged.is_ok());
                Ok(())
            };
            health.run(work).await
        });
        Ok((release, ended))
    }

    /// From now on, every write of new data to this target fails like this.
    #[cfg(feature = "fault-injection")]
    pub fn fail_writes(&self, target: TargetId, fault: Option<crate::WriteFault>) -> Result<()> {
        crate::faults::plan::fail_writes(&self.hosted(target)?.engine, fault);
        Ok(())
    }

    /// Let nothing reach another server from here, or let it through again.
    #[cfg(feature = "fault-injection")]
    pub fn cut_off(&self, peer: NodeId, cut: bool) {
        let mut peers = self.node.links.cut.lock().unwrap();
        if cut {
            peers.insert(peer);
        } else {
            peers.remove(&peer);
        }
    }

    /// The committed version of this chunk cannot be read any more. Later ones
    /// can, and so can this one after a restart.
    #[cfg(feature = "fault-injection")]
    pub async fn fail_reads(&self, target: TargetId, chunk: &ChunkId) -> Result<()> {
        crate::faults::plan::fail_reads(&self.hosted(target)?.engine.get(chunk)?);
        for host in self.node.hosts.iter().filter(|host| host.id == target) {
            let epoch = host.current.lock().unwrap().clone();
            if let Some(epoch) = epoch {
                epoch.clear_cache().await;
            }
        }
        Ok(())
    }

    /// The state of every hosted target.
    #[must_use]
    pub fn status(&self) -> Vec<TargetStatus> {
        self.node
            .hosts
            .iter()
            .map(|host| {
                let epoch = host.current.lock().unwrap().clone();
                let blocked = epoch.as_ref().and_then(|epoch| epoch.check().err());
                let live = epoch.as_ref().filter(|_| blocked.is_none());
                let target = host.target.lock().unwrap().clone();
                let closed = host.comeback.closed();
                let failure = host.failure();
                let waiting = failure
                    .as_ref()
                    .is_some_and(|(_, lasting)| host.comeback.is_stuck(*lasting));
                let trouble = match failure {
                    Some((error, lasting)) => {
                        let outlook = host.comeback.outlook(lasting);
                        let message = format!("{}, {outlook}", error.message());
                        Some(ThreeFsError::new(error.code(), message))
                    }
                    None => blocked.or_else(|| host.trouble.lock().unwrap().clone()),
                };
                let usage = target.as_ref().map(|t| {
                    let space = t.engine.space();
                    Usage {
                        capacity: space.capacity,
                        free: space.free,
                        used: space.used,
                        log: t.engine.log_stats().bytes,
                    }
                });
                let chunks = target.map(|t| {
                    let (forgotten, tombstones) = t.graves.counts();
                    ChunkCounters {
                        tombstones,
                        forgotten,
                        ..t.ledger.counters()
                    }
                });
                let chunks = chunks.or(closed.map(|closed| closed.ledger.counters()));
                let chunks = chunks.unwrap_or_default();
                TargetStatus {
                    target: host.id,
                    epoch: epoch.as_ref().map(|e| (e.core.chain, e.version())),
                    reads: live
                        .is_some_and(|e| e.joined() && e.core.role == PublicTargetState::Serving),
                    writes: live.is_some_and(|e| e.is_head() && e.leading()),
                    full: live.is_some_and(|e| e.is_head() && e.coordinator.room.is_full()),
                    chunks,
                    trouble,
                    usage,
                    waiting,
                    returns: host.comeback.total(),
                }
            })
            .collect()
    }

    /// Finish the client calls in progress, stop serving, then give up all
    /// roles so that the chains can continue without waiting for the lease.
    /// The disks are released on return. An error from the management service
    /// means that the lease has to run out instead, which is just as safe.
    pub async fn shutdown(mut self) -> Result<()> {
        let node = Arc::clone(&self.node);
        // Queued calls find the server closing. A call that exceeds this
        // limit has already failed at its own peer timeout.
        let drained = timeout(node.config.peer_timeout, node.calls.write()).await;
        node.close();
        drop(drained);
        self.stop_tasks().await;
        let mut handover = Ok(());
        for host in &node.hosts {
            let _one = host.transition.lock().await;
            let current = host.current.lock().unwrap().clone();
            // Nobody watches the disks any more.
            let retired = timeout(node.config.disk_timeout, node.retire(host)).await;
            if retired.is_err() {
                node.isolate(host);
            }
            if current.is_some() {
                handover = handover.and(node.give_up(host.id).await);
            }
        }
        self.release_disks().await?;
        handover
    }

    async fn stop_tasks(&mut self) {
        for task in self.loops.drain(..) {
            task.abort();
            let _ = task.await;
        }
        let mut updates = std::mem::take(&mut *self.node.updates.lock().unwrap());
        updates.shutdown().await;
        self.client = None;
        self.peer = None;
    }

    /// Wait for blocking tasks and connections that still hold an engine.
    async fn release_disks(&self) -> Result<()> {
        let engines: Vec<_> = self
            .node
            .hosts
            .iter()
            .filter_map(|host| host.target.lock().unwrap().take())
            .map(|target| Arc::downgrade(&target.engine))
            .collect();
        let deadline = Instant::now() + self.node.config.peer_timeout;
        while engines.iter().any(|engine| engine.strong_count() > 0) {
            if Instant::now() >= deadline {
                return Err(unavailable("storage work did not finish in time"));
            }
            sleep(Duration::from_millis(1)).await;
        }
        for host in &self.node.hosts {
            let job = timeout_at(deadline, host.comeback.job.lock()).await;
            let ended = match job.ok().and_then(|mut job| job.take()) {
                None => true,
                Some(Job::Closing(job)) => timeout_at(deadline, job).await.is_ok(),
                Some(Job::Opening(job)) => {
                    // Given up already, so nobody waits for this disk.
                    let ended = timeout_at(deadline, job).await;
                    ended.map(drop).map_err(|_| {
                        unavailable(format!("the disk of {} is still being opened", host.id))
                    })?;
                    true
                }
                Some(Job::Opened(_)) => true,
            };
            if !ended {
                return Err(unavailable("storage work did not finish in time"));
            }
        }
        Ok(())
    }
}

impl<M: Membership> Drop for StorageServer<M> {
    fn drop(&mut self) {
        self.node.close();
        for task in &self.loops {
            task.abort();
        }
        self.node.updates.lock().unwrap().abort_all();
    }
}

/// Three attempts fit into each lease. A request for a newer chain version
/// causes one early.
async fn send_heartbeats<M: Membership>(node: Arc<Node<M>>) {
    let mut retry = RETRY;
    loop {
        let wait = match node.heartbeat().await {
            Ok(lease) => {
                retry = RETRY;
                lease / 3
            }
            Err(_) => {
                retry = (retry * 2).min(MAX_RETRY);
                retry
            }
        };
        let _ = timeout(wait, node.wake.notified()).await;
        // Bound the rate when peers or clients keep asking for a version
        // that the authority does not know.
        sleep(RETRY).await;
    }
}

async fn watch_disks<M: Membership>(node: Arc<Node<M>>) {
    let interval = Health::interval(node.config.disk_timeout);
    loop {
        // An error repeats until the managers know.
        let _ = node.check_disks().await;
        sleep(interval).await;
    }
}

async fn watch_replication<M: Membership>(node: Arc<Node<M>>, host: Arc<Host>) {
    let interval = Reach::interval(node.config.disk_timeout);
    loop {
        // An error repeats until the managers know.
        let _ = node.check_replication(&host).await;
        sleep(interval).await;
    }
}

async fn watch_space<M: Membership>(node: Arc<Node<M>>, host: Arc<Host>) {
    loop {
        // Without an answer the last one stays valid.
        let _ = node.check_space(&host).await;
        sleep(room::INTERVAL).await;
    }
}

async fn watch_chunks<M: Membership>(node: Arc<Node<M>>, host: Arc<Host>) {
    // The same one as long as the server runs.
    let ledger = match &*host.target.lock().unwrap() {
        Some(target) => Some(Arc::clone(&target.ledger)),
        None => host.comeback.closed().map(|closed| closed.ledger),
    };
    let Some(ledger) = ledger else {
        return;
    };
    let rate = node.config.scrub;
    let mut began = Instant::now();
    let (mut next, mut retry) = (began, began);
    loop {
        // An error repeats until the managers know.
        let all = Instant::now() >= retry;
        let _ = node.check_chunks(&host, all).await;
        if all {
            retry = Instant::now() + CHUNK_RETRY;
        }
        if ledger.hurries() {
            began = Instant::now();
            next = began;
        }
        if rate > 0 && Instant::now() >= next {
            next = Instant::now();
            match node.scrub(&host, SCRUB_STEP).await {
                Ok(Some(step)) => {
                    next += Duration::from_micros(step.bytes.saturating_mul(1_000_000) / rate);
                    if step.done {
                        next = next.max(began + SCRUB_PERIOD);
                        began = next;
                    }
                }
                _ => next += MAX_RETRY,
            }
        }
        sleep(CHUNK_PAUSE).await;
        let until = if rate > 0 { retry.min(next) } else { retry };
        let _ = timeout_at(until, ledger.wake.notified()).await;
    }
}

async fn watch_tombstones<M: Membership>(node: Arc<Node<M>>, host: Arc<Host>) {
    // A short time should not have to wait for the next look.
    let interval = node.config.forget_after / 8;
    let interval = match interval.is_zero() {
        true => FORGET_INTERVAL,
        false => interval.clamp(MAX_RETRY, FORGET_INTERVAL),
    };
    loop {
        // After an error the members may not agree about absent chunks.
        let wait = match node.forget_old(&host).await {
            Ok(false) => interval,
            _ => MAX_RETRY,
        };
        sleep(wait).await;
    }
}

async fn follow_routing<M: Membership>(node: Arc<Node<M>>, host: Arc<Host>) {
    let mut retry = RETRY;
    loop {
        match node.advance(&host).await {
            Ok(_) => {
                retry = RETRY;
                host.wake.notified().await;
            }
            Err(_) => {
                let _ = timeout(retry, host.wake.notified()).await;
                retry = (retry * 2).min(MAX_RETRY);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::is_bound;

    #[test]
    fn only_an_address_of_this_host_that_it_listens_on_is_bound() {
        for (listener, address, bound) in [
            ("127.0.0.1:80", "127.0.0.1:80", true),
            ("0.0.0.0:80", "127.0.0.1:80", true),
            // Behind a router, or on another host (RFC 5737).
            ("127.0.0.1:80", "127.0.0.1:81", false),
            ("127.0.0.1:80", "192.0.2.1:80", false),
            ("0.0.0.0:80", "192.0.2.1:80", false),
            ("0.0.0.0:80", "0.0.0.0:80", false),
            ("0.0.0.0:80", "[::1]:80", false),
        ] {
            let found = is_bound(listener.parse().unwrap(), address.parse().unwrap());
            assert_eq!(found, bound, "{listener} for {address}");
        }
    }
}
