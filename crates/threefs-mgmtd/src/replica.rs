//! One of several managers that share the routing table. The consensus leader
//! is the management primary, so losing it needs one election and no expiry
//! in a separate database. This type has no tasks and no timers. A driver
//! delivers messages and calls [`Replica::tick`].
//!
//! Heartbeats grant serving leases to storage nodes. The leader takes a node
//! offline only once every lease it could hold has ended:
//!
//! - Only a leader with its own lease grants one. A successor starts later,
//!   and gives every online node a full interval before it expires any.
//! - The node counts its lease from before it sent the heartbeat, and the
//!   manager waits a third longer from when it arrived.
//! - A node gets no further lease once its expiry was proposed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::{BufMut, Bytes, BytesMut};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use threefs_core::{NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_net::Clock;
use threefs_proto::MAX_PAYLOAD_LEN;
use tokio::sync::oneshot;

use crate::changes::History;
use crate::cluster::{MAX_GROUP_BYTES, MAX_SHARED_BYTES};
use crate::consensus::{
    Change, Core, Disk, Envelope, FileDisk, Identity, Member, Membership, Outgoing, Payload, Reply,
    Sent, Snapshot, Stored, Timing,
};
use crate::{
    ClusterChange, ClusterState, Command, Export, Observation, RoutingInfo, RoutingSource,
};

/// One message has to carry a snapshot. The rest of it holds shared
/// configuration, members, and the adopted version of every target, which
/// takes less than half as much as that target's part of the routing table.
pub const MAX_ROUTING_BYTES: usize =
    (MAX_PAYLOAD_LEN - 128 * 1024 - MAX_SHARED_BYTES - MAX_GROUP_BYTES) / 3 * 2;
const MAX_STATE_BYTES: usize = MAX_PAYLOAD_LEN - 64 * 1024;
pub const MAX_COMMAND_BYTES: usize = 2 * 1024 * 1024;
const COMPACT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct ReplicaConfig {
    pub timing: Timing,
    /// Silence after which a storage node goes offline.
    pub node_timeout_micros: u64,
    /// Applied entries that trigger a snapshot. A quarter stays in the log
    /// for followers that are slightly behind.
    pub compact_entries: u64,
    /// Decorrelates the election timeouts of different managers.
    pub seed: u64,
}

impl Default for ReplicaConfig {
    /// Suited to managers in one site with disks that sync in well under a
    /// second. A failover takes about two to three seconds.
    fn default() -> Self {
        Self {
            timing: Timing {
                heartbeat_micros: 250_000,
                election_micros: 1_500_000,
            },
            node_timeout_micros: 10_000_000,
            compact_entries: 4096,
            seed: std::hash::BuildHasher::hash_one(
                &std::hash::RandomState::new(),
                std::process::id(),
            ),
        }
    }
}

impl ReplicaConfig {
    /// Leave a quarter for differences in clock rate.
    fn node_lease(&self) -> u64 {
        self.node_timeout_micros / 4 * 3
    }
}

/// A replicated change. All managers must decide identically from the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Operation {
    Route {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected: Option<RoutingInfoVersion>,
        command: Command,
    },
    Share(ClusterChange),
    Import(Box<Export>),
}

/// Everything that a snapshot holds.
#[derive(Serialize, Deserialize)]
struct Snapshotted<R, C> {
    routing: R,
    cluster: C,
}

/// Whoever waits for a command. Counted until it has an answer.
struct Waiter {
    sender: oneshot::Sender<Result<Applied>>,
    _counted: Counted,
}

impl Waiter {
    fn send(self, result: Result<Applied>) {
        // The caller may have given up.
        let _ = self.sender.send(result);
    }
}

struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
/// `Unavailable` means that the change had no effect. After `TimedOut` or a
/// dropped sender it may still take effect.
pub type Pending = oneshot::Receiver<Result<Applied>>;

#[derive(Debug, Clone)]
pub struct Applied {
    pub version: RoutingInfoVersion,
    /// Of the affected node, for commands that name one.
    pub incarnation: u64,
    /// Published by [`ClusterChange::SetConfig`].
    pub config_version: u64,
}

#[derive(Debug, Default)]
struct Outcome {
    incarnation: u64,
    config_version: u64,
}

#[derive(Debug)]
pub struct Beat {
    pub node: NodeId,
    pub incarnation: u64,
    pub reports: Vec<Observation>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeLease {
    pub version: RoutingInfoVersion,
    pub lease_micros: u64,
}

pub enum Heard {
    Lease(NodeLease),
    /// Wait for the change, then ask [`Replica::grant`].
    Pending(Pending),
}

#[derive(Debug, Clone)]
pub struct Status {
    pub cluster: u64,
    pub node: NodeId,
    pub term: u64,
    pub leader: Option<NodeId>,
    /// This manager can serve, not only win elections.
    pub active: bool,
    pub commit: u64,
    /// Requests that wait until their command is committed, including those
    /// whose caller gave up. If this is above zero on the leader while `commit`
    /// stands still, no change gets through.
    pub waiting: usize,
    pub membership: Arc<Membership>,
}

struct Inner {
    identity: Identity,
    core: Core,
    disk: Box<dyn Disk>,
    routing: Arc<RoutingInfo>,
    cluster: Arc<ClusterState>,
    applied: u64,
    log_bytes: usize,
    waiters: BTreeMap<u64, (u64, Waiter)>,
    /// Results to announce after readers can see their effects.
    done: Vec<(Waiter, Result<Applied>)>,
    failed: Option<ThreeFsError>,
}

/// Everything that reads and routine heartbeats need, so that they never wait
/// for a disk write.
struct View {
    routing: Arc<RoutingInfo>,
    history: History,
    cluster: Arc<ClusterState>,
    lease_until: u64,
    /// Term for which `seen` is valid.
    term: u64,
    seen: BTreeMap<NodeId, u64>,
    expiring: BTreeSet<NodeId>,
    status: Status,
}

type Queued = (Bytes, Option<Waiter>);

pub struct Replica {
    identity: Identity,
    config: ReplicaConfig,
    clock: Box<dyn Clock + Send + Sync>,
    queue: Mutex<Vec<Queued>>,
    waiting: Arc<AtomicUsize>,
    inner: Mutex<Inner>,
    view: Mutex<View>,
}

fn unavailable(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, message)
}

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

/// Another manager leads, or none does. The request had no effect.
pub(crate) const NOT_LEADER: &str = "not the management leader";

fn not_leader() -> ThreeFsError {
    unavailable(NOT_LEADER)
}

fn encode(value: &impl Serialize, limit: usize) -> Result<Bytes> {
    let mut out = BytesMut::new();
    serde_json::to_writer((&mut out).limit(limit).writer(), value)
        .map_err(|_| invalid("management state exceeds the size limit"))?;
    Ok(out.freeze())
}

fn encode_state(routing: &RoutingInfo, cluster: &ClusterState) -> Result<Bytes> {
    encode(&Snapshotted { routing, cluster }, MAX_STATE_BYTES)
}

/// Decode JSON, but refuse fields that this build does not know. Ignoring one
/// could mean to ignore a condition, and this manager would then diverge from
/// those that know it.
pub(crate) fn strict<T: DeserializeOwned>(bytes: &[u8]) -> std::result::Result<T, String> {
    let mut unknown = None;
    let mut json = serde_json::Deserializer::from_slice(bytes);
    let value = serde_ignored::deserialize(&mut json, |path| {
        unknown.get_or_insert_with(|| path.to_string());
    })
    .map_err(|error| error.to_string())?;
    json.end().map_err(|error| error.to_string())?;
    match unknown {
        Some(path) => Err(format!("unknown field {path}")),
        None => Ok(value),
    }
}

fn decode_state(bytes: &[u8]) -> Result<(Arc<RoutingInfo>, Arc<ClusterState>)> {
    let state: Snapshotted<RoutingInfo, ClusterState> = strict(bytes).map_err(|error| {
        let message = format!("unknown management snapshot: {error}");
        ThreeFsError::new(StatusCode::VersionMismatch, message)
    })?;
    state.routing.validate()?;
    Ok((Arc::new(state.routing), Arc::new(state.cluster)))
}

/// The state before the first command, for formatting a new manager. Every
/// founding manager gets the same members. One that joins later gets none,
/// and learns them from the leader.
pub fn initial_snapshot(members: BTreeMap<NodeId, Member>) -> Result<Snapshot> {
    if members.len() > crate::consensus::MAX_MEMBERS
        || (!members.is_empty() && !members.values().any(|member| member.voter))
    {
        return Err(invalid("invalid founding managers"));
    }
    Ok(Snapshot {
        index: 0,
        term: 0,
        membership: Membership {
            members,
            ..Membership::default()
        },
        data: encode_state(&RoutingInfo::default(), &ClusterState::default())?,
    })
}

impl Replica {
    pub fn open(
        root: &std::path::Path,
        config: ReplicaConfig,
        clock: impl Clock + Send + Sync + 'static,
    ) -> Result<Self> {
        let (disk, identity, stored) = FileDisk::open(root)?;
        Self::new(identity, stored, disk, config, clock)
    }

    pub fn new(
        identity: Identity,
        stored: Stored,
        disk: impl Disk + 'static,
        config: ReplicaConfig,
        clock: impl Clock + Send + Sync + 'static,
    ) -> Result<Self> {
        if config.node_timeout_micros < config.timing.heartbeat_micros {
            return Err(invalid("node timeout is too short"));
        }
        let (routing, cluster) = decode_state(&stored.snapshot.data)?;
        let applied = stored.snapshot.index;
        let core = Core::new(
            identity.node,
            config.timing,
            config.seed,
            stored,
            clock.now_micros(),
        )?;
        let status = Status {
            cluster: identity.cluster,
            node: identity.node,
            term: core.term(),
            leader: None,
            active: false,
            waiting: 0,
            commit: core.commit(),
            membership: Arc::clone(core.membership()),
        };
        Ok(Self {
            identity,
            config,
            clock: Box::new(clock),
            queue: Mutex::default(),
            waiting: Arc::default(),
            view: Mutex::new(View {
                routing: Arc::clone(&routing),
                history: History::default(),
                cluster: Arc::clone(&cluster),
                lease_until: 0,
                term: 0,
                seen: BTreeMap::new(),
                expiring: BTreeSet::new(),
                status,
            }),
            inner: Mutex::new(Inner {
                identity,
                core,
                disk: Box::new(disk),
                routing,
                cluster,
                applied,
                log_bytes: 0,
                waiters: BTreeMap::new(),
                done: Vec::new(),
                failed: None,
            }),
        })
    }

    pub fn identity(&self) -> Identity {
        self.identity
    }

    pub fn config(&self) -> &ReplicaConfig {
        &self.config
    }

    pub fn status(&self) -> Status {
        let now = self.clock.now_micros();
        let view = self.view();
        Status {
            active: now < view.lease_until,
            waiting: self.waiting.load(Ordering::Relaxed),
            ..view.status.clone()
        }
    }

    /// Latest routing known here. It can be outdated on any manager, unlike
    /// [`RoutingSource::confirmed_snapshot`].
    pub fn snapshot(&self) -> Arc<RoutingInfo> {
        Arc::clone(&self.view().routing)
    }

    /// Shared configuration, client labels and adopted versions, confirmed
    /// like [`RoutingSource::confirmed_snapshot`].
    pub fn confirmed_cluster(&self) -> Result<Arc<ClusterState>> {
        let view = self.view();
        if self.clock.now_micros() >= view.lease_until {
            return Err(not_leader());
        }
        Ok(Arc::clone(&view.cluster))
    }

    pub(crate) fn config_version(&self, kind: &str) -> u64 {
        let view = self.view();
        view.cluster
            .config(kind, 0)
            .map_or(0, |(version, _)| version)
    }

    pub(crate) fn now(&self) -> u64 {
        self.clock.now_micros()
    }

    /// The term in which this manager currently leads, and the time.
    pub(crate) fn leading(&self) -> Result<(u64, u64)> {
        let view = self.view();
        let now = self.clock.now_micros();
        if now >= view.lease_until {
            return Err(not_leader());
        }
        Ok((view.term, now))
    }

    /// Set once this manager can no longer trust its own state. The process
    /// must exit and recover from disk.
    pub fn failure(&self) -> Option<ThreeFsError> {
        self.inner.lock().unwrap().failed.clone()
    }

    fn view(&self) -> MutexGuard<'_, View> {
        self.view.lock().unwrap()
    }

    /// Run one step of the protocol, make its effects durable, then apply
    /// what became committed. Any error is final for this process.
    fn step<T>(&self, act: impl FnOnce(&mut Core, u64) -> Result<T>) -> Result<(T, Vec<Outgoing>)> {
        let mut inner = self.inner.lock().unwrap();
        self.step_locked(&mut inner, act)
    }

    fn step_locked<T>(
        &self,
        inner: &mut Inner,
        act: impl FnOnce(&mut Core, u64) -> Result<T>,
    ) -> Result<(T, Vec<Outgoing>)> {
        if let Some(error) = &inner.failed {
            return Err(error.clone());
        }
        let now = self.clock.now_micros();
        let result = act(&mut inner.core, now).and_then(|value| {
            let expired = self.settle(inner)?;
            self.publish(inner, &expired);
            for (waiter, result) in inner.done.drain(..) {
                waiter.send(result);
            }
            Ok(value)
        });
        match result {
            Ok(value) => Ok((value, inner.core.take_outgoing())),
            Err(error) => {
                inner.failed = Some(error.clone());
                // Dropping a waiter reports an unknown outcome.
                inner.waiters.clear();
                inner.done.clear();
                self.view().lease_until = 0;
                Err(error)
            }
        }
    }

    /// Returns the nodes whose expiry was applied.
    fn settle(&self, inner: &mut Inner) -> Result<Vec<NodeId>> {
        let mut expired = Vec::new();
        loop {
            if let Some(writes) = inner.core.take_writes() {
                inner.disk.write(&writes)?;
                inner.core.written(self.clock.now_micros());
            }
            let snapshot = Arc::clone(&inner.core.stored().snapshot);
            if inner.applied < snapshot.index {
                (inner.routing, inner.cluster) = decode_state(&snapshot.data)?;
                inner.applied = snapshot.index;
                inner.log_bytes = 0;
                let later = inner.waiters.split_off(&(snapshot.index + 1));
                let skipped = std::mem::replace(&mut inner.waiters, later);
                inner.abandon(skipped);
            }
            while inner.applied < inner.core.commit() {
                inner.apply_next(&mut expired)?;
            }
            let behind = inner.applied - inner.core.stored().snapshot.index;
            if behind >= self.config.compact_entries.max(1) || inner.log_bytes >= COMPACT_BYTES {
                let data = encode_state(&inner.routing, &inner.cluster)?;
                inner
                    .core
                    .compact(inner.applied, data, self.config.compact_entries / 4)?;
                inner.log_bytes = 0;
                continue;
            }
            if !inner.core.is_leader() {
                let open = std::mem::take(&mut inner.waiters);
                inner.abandon(open);
            }
            return Ok(expired);
        }
    }

    fn publish(&self, inner: &Inner, expired: &[NodeId]) {
        let now = self.clock.now_micros();
        let mut view = self.view();
        let lease = inner.core.lease_until(now);
        view.lease_until = lease.unwrap_or(0);
        let term = inner.core.term();
        view.status.term = term;
        view.status.leader = inner.core.leader();
        view.status.commit = inner.core.commit();
        view.status.membership = Arc::clone(inner.core.membership());
        for node in expired {
            view.expiring.remove(node);
            view.seen.remove(node);
        }
        view.cluster = Arc::clone(&inner.cluster);
        let changed = !Arc::ptr_eq(&view.routing, &inner.routing);
        if changed {
            let before = std::mem::replace(&mut view.routing, Arc::clone(&inner.routing));
            view.history.push(before);
        }
        if lease.is_none() {
            return;
        }
        if view.term != term {
            view.term = term;
            view.seen.clear();
            view.expiring.clear();
        } else if !changed {
            return;
        }
        let View { routing, seen, .. } = &mut *view;
        seen.retain(|id, _| routing.nodes.get(id).is_some_and(|node| node.online));
        for (&id, _) in routing.nodes.iter().filter(|(_, node)| node.online) {
            seen.entry(id).or_insert(now);
        }
    }

    /// Advance time. Call this several times per heartbeat interval.
    pub fn tick(&self) -> Result<Vec<Outgoing>> {
        let ((), mut outgoing) = self.step(|core, now| {
            core.tick(now);
            Ok(())
        })?;
        let now = self.clock.now_micros();
        let expired: Vec<_> = {
            let mut view = self.view();
            if now >= view.lease_until {
                return Ok(outgoing);
            }
            let View { seen, expiring, .. } = &mut *view;
            let expired: Vec<_> = seen
                .iter()
                .filter(|(id, last)| {
                    now.saturating_sub(**last) >= self.config.node_timeout_micros
                        && !expiring.contains(id)
                })
                .map(|(&id, _)| id)
                .collect();
            expiring.extend(&expired);
            expired
        };
        if !expired.is_empty() {
            let operation = Operation::Route {
                expected: None,
                command: Command::Expire(expired),
            };
            self.enqueue(&operation, None)?;
            outgoing.extend(self.flush()?);
        }
        Ok(outgoing)
    }

    /// Answer a request from another manager.
    pub fn receive(&self, envelope: Envelope) -> Result<(Reply, Vec<Outgoing>)> {
        if envelope.cluster != self.identity.cluster || envelope.to != self.identity.node {
            return Err(invalid("message for a different manager"));
        }
        if let crate::consensus::Request::Install(snapshot) = &envelope.request {
            decode_state(&snapshot.data)?;
        }
        self.step(|core, now| core.handle(envelope.from, envelope.term, envelope.request, now))
    }

    pub fn envelope(&self, outgoing: &Outgoing) -> Envelope {
        Envelope {
            cluster: self.identity.cluster,
            from: self.identity.node,
            to: outgoing.sent.to(),
            term: outgoing.term,
            request: outgoing.request.clone(),
        }
    }

    /// Report every sent message exactly once, also if it failed.
    pub fn answer(&self, sent: Sent, reply: Option<Reply>) -> Result<Vec<Outgoing>> {
        let ((), outgoing) = self.step(|core, now| {
            core.answer(sent, reply, now);
            Ok(())
        })?;
        Ok(outgoing)
    }

    fn enqueue(&self, operation: &Operation, waiter: Option<Waiter>) -> Result<()> {
        let limit = match operation {
            Operation::Import(_) => MAX_STATE_BYTES,
            _ => MAX_COMMAND_BYTES,
        };
        let bytes = encode(operation, limit)?;
        self.queue.lock().unwrap().push((bytes, waiter));
        Ok(())
    }

    /// Queue a command. It starts with the next [`Replica::flush`], together
    /// with all others that are waiting by then.
    pub fn submit(
        &self,
        expected: Option<RoutingInfoVersion>,
        command: Command,
    ) -> Result<Pending> {
        self.queue(&Operation::Route { expected, command })
    }

    /// Everything to start new managers from.
    pub fn export(&self) -> Result<Bytes> {
        let (routing, cluster) = {
            let view = self.view();
            if self.clock.now_micros() >= view.lease_until {
                return Err(not_leader());
            }
            (Arc::clone(&view.routing), Arc::clone(&view.cluster))
        };
        let state = (Arc::unwrap_or_clone(routing), Arc::unwrap_or_clone(cluster));
        let export = Export::new(self.identity.cluster, state.0, state.1);
        encode(&export, MAX_STATE_BYTES)
    }

    /// Continue from an export. Only for managers that have no chains.
    pub fn import(&self, export: &[u8]) -> Result<Pending> {
        let export =
            strict(export).map_err(|error| invalid(&format!("invalid export: {error}")))?;
        self.queue(&Operation::Import(Box::new(export)))
    }

    /// Like [`Replica::submit`], for state besides routing.
    pub fn share(&self, change: ClusterChange) -> Result<Pending> {
        self.queue(&Operation::Share(change))
    }

    fn waiter(&self) -> (Waiter, Pending) {
        let (sender, pending) = oneshot::channel();
        self.waiting.fetch_add(1, Ordering::Relaxed);
        let _counted = Counted(Arc::clone(&self.waiting));
        (Waiter { sender, _counted }, pending)
    }

    fn queue(&self, operation: &Operation) -> Result<Pending> {
        if self.clock.now_micros() >= self.view().lease_until {
            return Err(not_leader());
        }
        let (waiter, pending) = self.waiter();
        self.enqueue(operation, Some(waiter))?;
        Ok(pending)
    }

    /// Write all queued commands with one sync. Another thread may already
    /// have taken them, so there can be nothing left to do.
    pub fn flush(&self) -> Result<Vec<Outgoing>> {
        let mut inner = self.inner.lock().unwrap();
        let (commands, waiters): (Vec<_>, Vec<_>) =
            std::mem::take(&mut *self.queue.lock().unwrap())
                .into_iter()
                .unzip();
        if commands.is_empty() {
            return Ok(Vec::new());
        }
        let now = self.clock.now_micros();
        let first = match &inner.failed {
            Some(error) => Err(error.clone()),
            None => inner.core.propose(commands, now),
        };
        let first = match first {
            Ok(first) => first,
            Err(error) => {
                for waiter in waiters.into_iter().flatten() {
                    waiter.send(Err(error.clone()));
                }
                return Ok(Vec::new());
            }
        };
        let term = inner.core.term();
        for (index, waiter) in (first..).zip(waiters) {
            if let Some(waiter) = waiter {
                inner.waiters.insert(index, (term, waiter));
            }
        }
        let ((), outgoing) = self.step_locked(&mut inner, |_, _| Ok(()))?;
        Ok(outgoing)
    }

    /// Change the managers. The result arrives once a majority agreed.
    pub fn change_manager(&self, change: Change) -> Result<(Pending, Vec<Outgoing>)> {
        let mut inner = self.inner.lock().unwrap();
        if let Some(error) = &inner.failed {
            return Err(error.clone());
        }
        let index = inner.core.change(change, self.clock.now_micros())?;
        let term = inner.core.term();
        let (waiter, pending) = self.waiter();
        inner.waiters.insert(index, (term, waiter));
        let ((), outgoing) = self.step_locked(&mut inner, |_, _| Ok(()))?;
        Ok((pending, outgoing))
    }

    /// Record a heartbeat. Only a change of state needs the other managers.
    pub fn heartbeat(&self, beat: Beat) -> Result<Heard> {
        let durable = {
            let view = self.view();
            if self.clock.now_micros() >= view.lease_until {
                return Err(not_leader());
            }
            view.routing
                .observes(beat.node, beat.incarnation, &beat.reports)?
                || view.cluster.learns(&view.routing, &beat.reports)
        };
        if !durable {
            return self.grant(beat.node, beat.incarnation).map(Heard::Lease);
        }
        self.submit(
            None,
            Command::Observe {
                node: beat.node,
                incarnation: beat.incarnation,
                reports: beat.reports,
            },
        )
        .map(Heard::Pending)
    }

    /// Extend the serving lease of a node that was just heard from.
    pub fn grant(&self, node: NodeId, incarnation: u64) -> Result<NodeLease> {
        let mut view = self.view();
        let now = self.clock.now_micros();
        if now >= view.lease_until {
            return Err(not_leader());
        }
        view.routing.observes(node, incarnation, &[])?;
        if view.expiring.contains(&node) {
            return Err(unavailable("node is being taken offline"));
        }
        let version = view.routing.version;
        let last = view
            .seen
            .get_mut(&node)
            .ok_or_else(|| unavailable("node is offline"))?;
        *last = now;
        Ok(NodeLease {
            version,
            lease_micros: self.config.node_lease(),
        })
    }
}

impl RoutingSource for Replica {
    fn confirmed_snapshot(&self) -> Result<Arc<RoutingInfo>> {
        let view = self.view();
        if self.clock.now_micros() >= view.lease_until {
            return Err(not_leader());
        }
        Ok(Arc::clone(&view.routing))
    }

    fn earlier(&self, version: RoutingInfoVersion) -> Option<Arc<RoutingInfo>> {
        self.view().history.get(version)
    }
}

fn unknown_outcome() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::TimedOut,
        "leadership changed, the command may still take effect",
    )
}

impl Inner {
    fn apply_next(&mut self, expired: &mut Vec<NodeId>) -> Result<()> {
        let index = self.applied + 1;
        let entry =
            self.core.stored().entry(index).ok_or_else(|| {
                ThreeFsError::new(StatusCode::Internal, "missing committed entry")
            })?;
        self.log_bytes += entry.payload.size();
        let term = entry.term;
        let result = match &entry.payload {
            Payload::Noop | Payload::Config(_) => Ok(Outcome::default()),
            Payload::Data(bytes) => {
                // Guessing would make this manager diverge from the others.
                let operation: Operation = strict(bytes).map_err(|error| {
                    ThreeFsError::new(
                        StatusCode::VersionMismatch,
                        format!("unknown management command in the log: {error}"),
                    )
                })?;
                if let Operation::Route {
                    command: Command::Expire(nodes),
                    ..
                } = &operation
                {
                    expired.extend(nodes);
                }
                self.apply(operation)
            }
        };
        self.applied = index;
        if let Some((proposed, waiter)) = self.waiters.remove(&index) {
            let result = if proposed == term {
                result.map(|outcome| Applied {
                    version: self.routing.version,
                    incarnation: outcome.incarnation,
                    config_version: outcome.config_version,
                })
            } else {
                Err(unavailable("another leader replaced this command"))
            };
            self.done.push((waiter, result));
        }
        Ok(())
    }

    fn abandon(&mut self, waiters: BTreeMap<u64, (u64, Waiter)>) {
        for (_, waiter) in waiters.into_values() {
            self.done.push((waiter, Err(unknown_outcome())));
        }
    }

    fn apply(&mut self, operation: Operation) -> Result<Outcome> {
        let (expected, mut command) = match operation {
            Operation::Route { expected, command } => (expected, command),
            Operation::Import(export) => {
                let cluster = self.identity.cluster;
                let (routing, state) = export.resume(cluster, &self.routing, &self.cluster)?;
                // Refuse now what could not be stored later.
                encode(&routing, MAX_ROUTING_BYTES)?;
                encode_state(&routing, &state)?;
                self.routing = Arc::new(routing);
                self.cluster = Arc::new(state);
                return Ok(Outcome::default());
            }
            Operation::Share(change) => {
                let config_version = match &change {
                    ClusterChange::SetConfig { current, .. } => current.saturating_add(1),
                    ClusterChange::TagClients { .. } | ClusterChange::SetGroup { .. } => 0,
                };
                self.cluster = Arc::new(self.cluster.changed(change)?);
                return Ok(Outcome {
                    config_version,
                    ..Outcome::default()
                });
            }
        };
        if expected.is_some_and(|version| version != self.routing.version) {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "routing changed since the expected version",
            ));
        }
        let node = match &mut command {
            Command::Join {
                node,
                targets,
                rolled_back,
                ..
            } => {
                // Decided here, where all managers know the same versions.
                *rolled_back = targets
                    .iter()
                    .filter(|target| self.cluster.is_rolled_back(&self.routing, target))
                    .map(|target| target.id)
                    .collect();
                Some(*node)
            }
            Command::Observe { node, .. } => Some(*node),
            _ => None,
        };
        let next = self.routing.updated(command.clone())?;
        if let Some(next) = &next {
            encode(next, MAX_ROUTING_BYTES)?;
        }
        let mut cluster = Arc::clone(&self.cluster);
        if cluster.affected(&self.routing, &command) {
            Arc::make_mut(&mut cluster).follow(&self.routing, &command);
            self.cluster = cluster;
        }
        if let Some(next) = next {
            self.routing = Arc::new(next);
        }
        Ok(Outcome {
            incarnation: node.map_or(0, |node| self.routing.nodes[&node].incarnation),
            ..Outcome::default()
        })
    }
}

#[cfg(test)]
mod format_tests;
