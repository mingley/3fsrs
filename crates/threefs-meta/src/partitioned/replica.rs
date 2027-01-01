//! Primary and backup copies of a store.
//!
//! One replica is the primary and runs all transactions. It sends its log to
//! the backups while it writes it itself. A commit counts once **every** member
//! of the current view has it on disk. Two copies therefore survive one
//! failure, where a majority protocol needs three. The view is a primary, its
//! backups and an epoch. An [`Arbiter`] outside of the group keeps it, and
//! replaces it only if the epoch is still the expected one.
//!
//! - **A backup fails.** The primary replaces the view by one without it, and
//!   does not confirm commits until then.
//! - **The primary fails.** Any backup in the view has every confirmed commit.
//!   The one with the longest log becomes primary of the next view.
//! - **A replica returns.** It gets the log that it missed, or a snapshot if
//!   its log is too old or contains commits that never counted. Once it has
//!   caught up, the primary adds it to the view.
//!
//! **Reads.** A backup promises with each reply not to become primary for a
//! while. The primary only answers reads while it holds such a lease from every
//! backup, counted from before it asked. The backup waits a third longer,
//! counted from its reply. Clocks have to run at rates within a quarter of each
//! other, but do not have to agree on the time.
//!
//! **Epochs.** A replica also gets a new epoch when it restarts as primary. An
//! epoch therefore never has two different logs, and a position with its epoch
//! identifies everything before it.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{Security, TcpTransport, Transport};
use threefs_proto::MessagePacket;
use threefs_proto::services::{
    ConfirmedIndex, InstallSnapshot, LogBatch, LogState, MetaReplicaService, ProbeLog, ReadIndex,
    RenewLease, RpcRequest, ShipLog,
};
use tokio::sync::{Notify, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};

use super::follower::Follower;
use super::log::{Batch, Peer, Pin, Quorum, Reader, Shared};
use super::{LogOptions, PartitionedKv, Tables, invalid, log};

/// Most log or snapshot bytes per message.
const PART: usize = 2 << 20;

/// Who has all confirmed commits. The primary is one of the members.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct View {
    pub epoch: u64,
    pub primary: NodeId,
    pub members: Vec<NodeId>,
}

/// A register for the view that survives failures of the group. It must be
/// linearizable.
pub trait Arbiter: Send + Sync + 'static {
    fn view(&self) -> impl Future<Output = Result<View>> + Send;

    /// Store `next` if the current epoch is `next.epoch - 1`. Returns whether
    /// it did. After an error it may still happen.
    fn replace(&self, next: View) -> impl Future<Output = Result<bool>> + Send;
}

/// An arbiter in this process, for tests and single-node use.
#[derive(Debug, Clone)]
pub struct LocalArbiter(Arc<Mutex<View>>);

impl LocalArbiter {
    /// Start with one member, which must be the one with the data.
    #[must_use]
    pub fn new(first: NodeId) -> Self {
        Self(Arc::new(Mutex::new(View {
            epoch: 1,
            primary: first,
            members: vec![first],
        })))
    }
}

impl Arbiter for LocalArbiter {
    async fn view(&self) -> Result<View> {
        Ok(self.0.lock().expect("view lock").clone())
    }

    async fn replace(&self, next: View) -> Result<bool> {
        let mut view = self.0.lock().expect("view lock");
        let current = view.epoch + 1 == next.epoch;
        if current {
            *view = next;
        }
        Ok(current)
    }
}

/// Sends requests to other replicas.
pub trait ReplicaNetwork: Send + Sync + 'static {
    fn call(
        &self,
        to: NodeId,
        request: MessagePacket,
    ) -> impl Future<Output = Result<MessagePacket>> + Send;
}

/// Connects to each replica when needed, and again after an error.
pub struct TcpPeers {
    security: Security,
    local: NodeId,
    addresses: HashMap<NodeId, SocketAddr>,
    connections: Mutex<HashMap<NodeId, TcpTransport>>,
}

impl TcpPeers {
    #[must_use]
    pub fn new(local: NodeId, addresses: HashMap<NodeId, SocketAddr>) -> Self {
        Self {
            security: Security::trusted_network(),
            local,
            addresses,
            connections: Mutex::default(),
        }
    }

    /// Connect with this certificate, and only to replicas that have one.
    #[must_use]
    pub fn with_security(mut self, security: Security) -> Self {
        self.security = security;
        self
    }
}

impl ReplicaNetwork for TcpPeers {
    async fn call(&self, to: NodeId, request: MessagePacket) -> Result<MessagePacket> {
        let known = self
            .connections
            .lock()
            .expect("connections lock")
            .get(&to)
            .cloned();
        let connection = match known {
            Some(connection) => connection,
            None => {
                let address = self
                    .addresses
                    .get(&to)
                    .ok_or_else(|| invalid("unknown replica"))?;
                let (security, role) = (&self.security, threefs_net::Role::Meta);
                let new =
                    TcpTransport::connect_secure(security, self.local, to, true, role, *address, 1)
                        .await?;
                self.connections
                    .lock()
                    .expect("connections lock")
                    .insert(to, new.clone());
                new
            }
        };
        let result = connection.call(to, request).await;
        if result.is_err() {
            self.connections
                .lock()
                .expect("connections lock")
                .remove(&to);
        }
        result
    }
}

#[derive(Debug, Clone)]
pub struct ReplicaOptions {
    pub node: NodeId,
    /// Every replica, also those outside of the current view.
    pub nodes: Vec<NodeId>,
    /// Identity of the store. The same for all replicas, and for no other
    /// store that they could reach by mistake.
    pub group: u64,
    pub partitions: usize,
    pub log: LogOptions,
    /// Time between lease renewals.
    pub heartbeat: Duration,
    /// How long the primary can go on without an answer from a backup. A
    /// failover takes about a third longer. At least four heartbeats.
    pub lease: Duration,
    /// Copies on disk that a commit needs. With fewer, commits wait and then
    /// fail, but reads go on.
    pub min_copies: usize,
}

impl ReplicaOptions {
    /// Defaults for a group of two or more, with one spare copy at any time.
    #[must_use]
    pub fn new(node: NodeId, nodes: Vec<NodeId>, group: u64) -> Self {
        Self {
            node,
            min_copies: nodes.len().min(2),
            nodes,
            group,
            partitions: 256,
            log: LogOptions::default(),
            heartbeat: Duration::from_millis(200),
            lease: Duration::from_millis(1500),
        }
    }

    fn validate(&self) -> Result<()> {
        if !self.nodes.contains(&self.node) {
            return Err(invalid("a replica must be one of the nodes"));
        }
        if self.min_copies == 0 || self.min_copies > self.nodes.len() {
            return Err(invalid("min_copies must be 1 to the number of nodes"));
        }
        if self.heartbeat.is_zero() || self.lease < 4 * self.heartbeat {
            return Err(invalid("the lease must be at least four heartbeats"));
        }
        Ok(())
    }

    /// How long a backup waits for its primary.
    fn grace(&self) -> Duration {
        self.lease / 3 * 4 + Duration::from_millis(1)
    }
}

enum Role {
    Following(Box<Follower>),
    Leading(PartitionedKv),
    /// Between the two, or stopped after a disk error.
    Closed,
}

/// Promises to primaries.
struct Term {
    epoch: u64,
    /// Known once it has sent something.
    primary: Option<NodeId>,
    /// This replica may have started an epoch after `epoch`. It ignores the
    /// primary of `epoch` from now on.
    ended: bool,
    granted: Instant,
}

struct Inner<A, N> {
    options: ReplicaOptions,
    root: PathBuf,
    arbiter: A,
    network: N,
    /// Held during disk writes, so only lock it on blocking threads.
    role: Mutex<Role>,
    term: Mutex<Term>,
    leading: watch::Sender<Option<PartitionedKv>>,
    /// The copy while it follows a primary.
    following: watch::Sender<Option<PartitionedKv>>,
    incarnation: u64,
    failure: watch::Sender<Option<ThreeFsError>>,
}

/// One member of a replicated store. Dropping it is like a crash.
pub struct Replica<A, N> {
    inner: Arc<Inner<A, N>>,
    task: JoinHandle<()>,
    reads: JoinHandle<()>,
}

async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| ThreeFsError::new(StatusCode::Internal, "metadata replica task failed"))
}

impl<A: Arbiter, N: ReplicaNetwork> Replica<A, N> {
    /// RPC methods of the metadata service that go to [`Replica::handle`].
    pub const METHODS: std::ops::RangeInclusive<u16> = ShipLog::METHOD_ID..=ReadIndex::METHOD_ID;

    /// Open the local copy and take part. Creates an empty copy if there is
    /// none. Needs a Tokio runtime with time.
    pub async fn start(
        root: &Path,
        arbiter: A,
        network: N,
        options: ReplicaOptions,
    ) -> Result<Self> {
        options.validate()?;
        let follower = {
            let (root, options) = (root.to_owned(), options.clone());
            blocking(move || open(&root, &options)).await??
        };
        let reader = follower.reader();
        let (_, logged) = follower.end()?;
        let inner = Arc::new(Inner {
            root: root.to_owned(),
            arbiter,
            network,
            role: Mutex::new(Role::Following(Box::new(follower))),
            term: Mutex::new(Term {
                // A primary with a lower one belongs to another history, and
                // must not replace this copy.
                epoch: logged,
                primary: None,
                ended: false,
                // It may have made a promise just before it stopped.
                granted: Instant::now(),
            }),
            leading: watch::Sender::new(None),
            following: watch::Sender::new(Some(reader)),
            incarnation: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |time| time.as_nanos() as u64),
            failure: watch::Sender::new(None),
            options,
        });
        let task = tokio::spawn(Arc::clone(&inner).run());
        let reads = tokio::spawn(Arc::clone(&inner).answer_reads());
        Ok(Self { inner, task, reads })
    }

    #[must_use]
    pub fn node(&self) -> NodeId {
        self.inner.options.node
    }

    /// The store while this replica is primary. A store from an earlier time
    /// as primary fails every transaction.
    #[must_use]
    pub fn leading(&self) -> watch::Receiver<Option<PartitionedKv>> {
        self.inner.leading.subscribe()
    }

    /// The store while this replica is a backup. Reads are as current as those
    /// of the primary, which has to be reachable. A commit with writes fails
    /// with `Unavailable` and has no effect.
    #[must_use]
    pub fn following(&self) -> watch::Receiver<Option<PartitionedKv>> {
        self.inner.following.subscribe()
    }

    /// Set once this replica stopped for good, after an error on its disk.
    #[must_use]
    pub fn failure(&self) -> watch::Receiver<Option<ThreeFsError>> {
        self.inner.failure.subscribe()
    }

    /// Answer another replica. Only pass on requests from such.
    pub fn handle(
        &self,
        packet: MessagePacket,
    ) -> impl Future<Output = Result<MessagePacket>> + Send + use<A, N> {
        let inner = Arc::clone(&self.inner);
        async move { Service(inner).dispatch(&packet).await }
    }
}

impl<A, N> Drop for Replica<A, N> {
    fn drop(&mut self) {
        self.task.abort();
        self.reads.abort();
        let role = {
            let mut role = self.inner.role.lock().expect("role lock");
            std::mem::replace(&mut *role, Role::Closed)
        };
        if let Role::Leading(kv) = role {
            kv.log.as_ref().expect("replicated").halt();
        }
    }
}

fn changing() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::Unavailable,
        "this metadata replica changes its role",
    )
}

/// The end of the log of a copy. Of several copies, the greatest has every
/// confirmed commit, if it was in the last view or is as long as one that was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogEnd {
    pub epoch: u64,
    pub position: u64,
}

/// Check and read the copy of a replica that is not running. `NotFound` if
/// there is none, and `InvalidArgument` if it belongs to another `group`.
pub fn log_end(root: &Path, group: Option<u64>) -> Result<LogEnd> {
    if !root.join("identity").try_exists()? {
        return Err(ThreeFsError::new(
            StatusCode::NotFound,
            "the directory has no copy of the metadata",
        ));
    }
    let lock = log::lock(root)?;
    // Only the log and the newest snapshot's list matter.
    let tables = Tables::new(1, 0)?;
    let journal = log::Journal::recover(root, lock, group, &tables, LogOptions::default())?;
    if journal.whole > journal.last {
        return Err(log::incomplete());
    }
    Ok(LogEnd {
        epoch: journal.epochs.last(),
        position: journal.last,
    })
}

/// The view that makes this copy the primary of a group whose arbiter forgot
/// it. Only offer it to an arbiter with a lower epoch than the copy. To give up
/// commits that the copy lacks, pass the arbiter's epoch if that is higher.
///
/// Its epoch must be new even if someone recovers again, from another copy
/// that does not know of this attempt. It therefore contains the time.
#[must_use]
pub fn recovered_view(node: NodeId, end: LogEnd) -> View {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let seconds = now.map_or(0, |time| time.as_secs());
    View {
        epoch: seconds.max((end.epoch >> 32) + 1) << 32 | 1,
        primary: node,
        members: vec![node],
    }
}

fn open(root: &Path, options: &ReplicaOptions) -> Result<Follower> {
    Follower::open(root, options.group, options.partitions, options.log)
}

struct Service<A, N>(Arc<Inner<A, N>>);

impl<A: Arbiter, N: ReplicaNetwork> Service<A, N> {
    fn refuse(&self, epoch: u64) -> Result<LogState> {
        if self.0.term().epoch > epoch {
            return Ok(self.state(false, (0, 0)));
        }
        Err(changing())
    }

    fn state(&self, accepted: bool, (last, last_epoch): (u64, u64)) -> LogState {
        LogState {
            accepted,
            epoch: self.0.term().epoch,
            incarnation: self.0.incarnation,
            last,
            last_epoch,
        }
    }

    fn group(&self, group: u64) -> Result<()> {
        if group != self.0.options.group {
            return Err(invalid("the replicas belong to different stores"));
        }
        Ok(())
    }

    /// Run on the follower, or answer that there is none. An error from its
    /// disk stops this replica.
    async fn follow(
        &self,
        epoch: Option<u64>,
        work: impl FnOnce(&mut Follower) -> Result<bool> + Send + 'static,
    ) -> Result<LogState> {
        let inner = Arc::clone(&self.0);
        let (accepted, end) = blocking(move || {
            let mut role = inner.role.lock().expect("role lock");
            let Role::Following(follower) = &mut *role else {
                return Err(changing());
            };
            // The promise can have ended while this waited for the lock.
            if epoch.is_some_and(|epoch| !inner.obeys(epoch)) {
                return Ok((false, follower.end()?));
            }
            let result = work(follower).and_then(|accepted| Ok((accepted, follower.end()?)));
            inner.publish(follower);
            if let Err(error) = &result
                && follower.end().is_err()
            {
                *role = Role::Closed;
                inner.following.send_replace(None);
                inner.fail(error);
            }
            result
        })
        .await??;
        Ok(self.state(accepted, end))
    }
}

impl<A: Arbiter, N: ReplicaNetwork> MetaReplicaService for Service<A, N> {
    async fn ship_log(&self, request: ShipLog) -> Result<LogState> {
        self.group(request.group)?;
        if !self.0.promise(request.epoch, request.from) {
            return self.refuse(request.epoch);
        }
        let batches: Vec<Batch> = request
            .batches
            .into_iter()
            .map(|batch| Batch {
                epoch: batch.epoch,
                first: batch.first,
                records: batch.records,
                body: batch.body,
            })
            .collect();
        let (previous, epoch) = (request.previous, request.previous_epoch);
        self.follow(Some(request.epoch), move |follower| {
            follower.accept(previous, epoch, &batches)
        })
        .await
    }

    async fn renew_lease(&self, request: RenewLease) -> Result<LogState> {
        self.group(request.group)?;
        // Does not wait for the disk, so the position is left out.
        if !self.0.promise(request.epoch, request.from) {
            return self.refuse(request.epoch);
        }
        Ok(self.state(true, (0, 0)))
    }

    async fn install_snapshot(&self, request: InstallSnapshot) -> Result<LogState> {
        self.group(request.group)?;
        if !self.0.promise(request.epoch, request.from) {
            return self.refuse(request.epoch);
        }
        self.follow(Some(request.epoch), move |follower| {
            follower
                .install(
                    request.position,
                    request.offset,
                    &request.data,
                    request.done,
                )
                .map(|()| true)
        })
        .await
    }

    async fn read_index(&self, request: ReadIndex) -> Result<ConfirmedIndex> {
        self.group(request.group)?;
        let kv = self.0.leading.borrow().clone().ok_or_else(changing)?;
        let (position, epoch) = kv.log.as_ref().expect("replicated").index().await?;
        Ok(ConfirmedIndex { position, epoch })
    }

    async fn probe_log(&self, request: ProbeLog) -> Result<LogState> {
        self.group(request.group)?;
        self.follow(None, |_| Ok(true)).await
    }
}

impl<A, N> Inner<A, N> {
    fn term(&self) -> MutexGuard<'_, Term> {
        self.term.lock().expect("term lock")
    }

    /// Accept this primary, and promise not to replace it for a while.
    fn promise(&self, epoch: u64, from: NodeId) -> bool {
        let mut term = self.term();
        if epoch < term.epoch || (epoch == term.epoch && term.ended) {
            return false;
        }
        if epoch > term.epoch {
            term.epoch = epoch;
            term.ended = false;
        }
        term.primary = Some(from);
        term.granted = Instant::now();
        true
    }

    /// Offer the copy for reads if it is not the one offered already.
    fn publish(&self, follower: &Follower) {
        let reader = follower.reader();
        self.following.send_if_modified(|current| {
            let same = |old: &PartitionedKv| Arc::ptr_eq(&old.tables, &reader.tables);
            let new = !current.as_ref().is_some_and(same);
            if new {
                *current = Some(reader);
            }
            new
        });
    }

    fn obeys(&self, epoch: u64) -> bool {
        let term = self.term();
        term.epoch == epoch && !term.ended
    }

    fn fail(&self, error: &ThreeFsError) {
        self.failure.send_if_modified(|failure| {
            let first = failure.is_none();
            failure.get_or_insert_with(|| error.clone());
            first
        });
    }

    fn failed(&self) -> bool {
        self.failure.borrow().is_some()
    }
}

impl<A: Arbiter, N: ReplicaNetwork> Inner<A, N> {
    async fn call<R: RpcRequest>(&self, to: NodeId, request: &R) -> Result<R::Response> {
        let packet = request.encode_request(1)?;
        let limit = self.options.lease;
        let reply = timeout(limit, self.network.call(to, packet))
            .await
            .map_err(|_| ThreeFsError::new(StatusCode::TimedOut, "a replica did not answer"))??;
        R::decode_response(1, &reply)
    }

    /// Ask the primary for whoever reads from this copy.
    async fn answer_reads(self: Arc<Self>) {
        let mut following = self.following.subscribe();
        loop {
            let copy = following.borrow_and_update().clone();
            let backup = copy.and_then(|copy| copy.backup);
            let work = async {
                if let Some(backup) = backup {
                    backup.answer(|| self.ask_index()).await;
                }
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = work => {}
                changed = following.changed() => if changed.is_err() {
                    return;
                },
            }
        }
    }

    async fn ask_index(&self) -> Result<(u64, u64)> {
        let primary = self.term().primary.ok_or_else(changing)?;
        let group = self.options.group;
        let index = self.call(primary, &ReadIndex { group }).await?;
        Ok((index.position, index.epoch))
    }

    fn others(&self) -> impl Iterator<Item = NodeId> {
        let options = &self.options;
        options
            .nodes
            .iter()
            .copied()
            .filter(|node| *node != options.node)
    }

    async fn run(self: Arc<Self>) {
        let mut deferred = 0;
        while !self.failed() {
            if let Some(view) = self.take_over(&mut deferred).await {
                if let Err(error) = Arc::clone(&self).lead(view).await {
                    self.fail(&error);
                }
                self.leading.send_replace(None);
            }
            sleep(self.options.heartbeat).await;
        }
    }

    /// Become primary in the arbiter's eyes if that is due and possible.
    async fn take_over(self: &Arc<Self>, deferred: &mut u64) -> Option<View> {
        let id = self.options.node;
        let view = self.arbiter.view().await.ok()?;
        let outdated = {
            let mut term = self.term();
            if view.epoch > term.epoch {
                term.epoch = view.epoch;
                term.ended = false;
                // The new primary gets time to show up.
                term.granted = Instant::now();
            }
            let outdated = view.epoch < term.epoch;
            if !outdated && !view.members.contains(&id) {
                return None;
            }
            // Nobody else can be active while the view still names this one.
            if !outdated && view.primary != id {
                if term.granted.elapsed() < self.options.grace() {
                    return None;
                }
                term.ended = true;
            }
            outdated
        };
        let inner = Arc::clone(self);
        let end = blocking(move || match &*inner.role.lock().expect("role lock") {
            Role::Following(follower) => follower.end(),
            _ => Err(invalid("not a backup")),
        });
        let end = end.await.ok()?.ok()?;
        if outdated && end.1 <= view.epoch {
            // A primary of a later view was faster than the arbiter's answer.
            return None;
        }
        // Every primary logs something first, except if it stops right away.
        if end.0 == 0 && view.primary != id {
            return None;
        }
        if end.0 == 0 {
            // It can have stopped several times before its first entry.
            let (root, new) = (self.root.clone(), view.epoch <= 2);
            if !blocking(move || log::is_new(&root, new)).await.ok()?.ok()? {
                self.fail(&ThreeFsError::new(
                    StatusCode::NotFound,
                    "this replica should have the metadata, but its directory is empty",
                ));
                return None;
            }
        }
        if end.1 > view.epoch {
            // The view may just be older than the log. If not, the arbiter
            // forgot epochs, and their numbers must not be used again.
            let view = self.arbiter.view().await.ok()?;
            if end.1 > view.epoch {
                self.fail(&ThreeFsError::new(
                    StatusCode::VersionMismatch,
                    "the recorded metadata view is older than this copy, \
                     see threefs meta recover",
                ));
            }
            return None;
        }
        let mut members = view.members;
        if view.primary == id {
            if self.was_rolled_back(view.epoch).await? {
                self.fail(&ThreeFsError::new(
                    StatusCode::VersionMismatch,
                    "this copy is older than when it was last the primary, \
                     see threefs meta recover",
                ));
                return None;
            }
            // Another one can have confirmed commits that this disk lost. It
            // takes over, as this one no longer renews its lease.
            if self.is_behind(&members, end).await {
                return None;
            }
        } else {
            members.retain(|member| *member != view.primary);
            // Once per epoch, and never after an attempt that can still take
            // effect. The old primary must not get another promise then.
            let first = std::mem::replace(deferred, view.epoch) != view.epoch;
            if first && self.is_behind(&members, end).await {
                // Let the other one go first. It does not have to succeed.
                let mut term = self.term();
                if term.epoch == view.epoch {
                    term.ended = false;
                    term.granted = Instant::now();
                }
                return None;
            }
        }
        let next = View {
            epoch: view.epoch + 1,
            primary: id,
            members,
        };
        self.remember(next.epoch).await.ok()?;
        match self.arbiter.replace(next.clone()).await {
            Ok(true) => Some(next),
            // If it did happen, the next round finds this replica as primary.
            _ => None,
        }
    }

    /// Only this replica proposes itself, and it remembers that first. The
    /// exceptions are the epochs that an operator starts with. `None` if the
    /// disk does not answer.
    async fn was_rolled_back(&self, epoch: u64) -> Option<bool> {
        let root = self.root.clone();
        let known = blocking(move || log::proposed(&root)).await.ok()?.ok()?;
        // Copies from before this record have none.
        Some(epoch as u32 != 1 && known.is_some_and(|known| known < epoch))
    }

    async fn remember(&self, epoch: u64) -> Result<()> {
        let root = self.root.clone();
        blocking(move || log::propose(&root, epoch)).await?
    }

    /// Whether another backup that answers has a longer log.
    async fn is_behind(&self, members: &[NodeId], (last, epoch): (u64, u64)) -> bool {
        let group = self.options.group;
        for &member in members {
            if member != self.options.node
                && let Ok(state) = self.call(member, &ProbeLog { group }).await
                && (state.last_epoch, state.last) > (epoch, last)
            {
                return true;
            }
        }
        false
    }

    /// Serve as primary until something newer is known. An error is final.
    async fn lead(self: Arc<Self>, view: View) -> Result<()> {
        let now = Instant::now();
        {
            let mut term = self.term();
            if term.epoch >= view.epoch {
                return Ok(());
            }
            term.epoch = view.epoch;
            term.ended = false;
        }
        let quorum = Quorum {
            min_copies: self.options.min_copies,
            lease: self.options.lease,
            synced: 0,
            peers: self
                .others()
                .map(|node| {
                    let peer = Peer {
                        required: view.members.contains(&node),
                        matched: 0,
                        diverged: false,
                        answered: None,
                    };
                    (node, peer)
                })
                .collect(),
        };
        let kv = {
            let (inner, epoch) = (Arc::clone(&self), view.epoch);
            blocking(move || {
                let mut role = inner.role.lock().expect("role lock");
                let Role::Following(follower) = std::mem::replace(&mut *role, Role::Closed) else {
                    return Err(invalid("not a backup"));
                };
                inner.following.send_replace(None);
                let kv = follower.lead(epoch, quorum)?;
                kv.log.as_ref().expect("replicated").begin_epoch()?;
                *role = Role::Leading(kv.clone());
                Ok(kv)
            })
            .await??
        };
        let log = Arc::clone(&kv.log.as_ref().expect("replicated").shared);
        let (epochs, epoch) = watch::channel(view.epoch);
        let mut tasks = JoinSet::new();
        for node in self.others() {
            let shipper = Shipper {
                inner: Arc::clone(&self),
                kv: kv.clone(),
                log: Arc::clone(&log),
                node,
                epoch: epoch.clone(),
                restarted: Arc::default(),
            };
            tasks.spawn(shipper.clone().renew());
            tasks.spawn(shipper.ship());
        }
        self.leading.send_replace(Some(kv.clone()));
        self.supervise(view, &log, &epochs, now).await;
        self.leading.send_replace(None);
        tasks.shutdown().await;

        let inner = Arc::clone(&self);
        blocking(move || {
            // The tables may contain commits that never counted.
            kv.log.as_ref().expect("replicated").halt();
            drop(kv);
            let mut role = inner.role.lock().expect("role lock");
            *role = Role::Closed;
            let follower = open(&inner.root, &inner.options)?;
            inner.publish(&follower);
            *role = Role::Following(Box::new(follower));
            // Forget nothing: the promise starts again as after a restart.
            inner.term().granted = Instant::now();
            Ok(())
        })
        .await?
    }

    /// Adjust the view to the replicas that work. Returns when this one is
    /// not primary any more.
    async fn supervise(
        &self,
        mut view: View,
        log: &Shared,
        epochs: &watch::Sender<u64>,
        since: Instant,
    ) {
        let id = self.options.node;
        // Everything that could have counted before this epoch.
        let start = log.quorum(|quorum| quorum.synced);
        let mut moved: BTreeMap<NodeId, (u64, Instant)> = BTreeMap::new();
        let mut proposal: Option<View> = None;
        loop {
            sleep(self.options.heartbeat).await;
            // Another replica can learn about a proposal's success first.
            let own = proposal.as_ref().map_or(view.epoch, |next| next.epoch);
            if log.check().is_err() || self.term().epoch > own {
                return;
            }
            if let Some(next) = &proposal {
                // Stick to one proposal until its fate is known. An earlier
                // attempt can still arrive.
                if self.remember(next.epoch).await.is_err() {
                    continue;
                }
                let done = match self.arbiter.replace(next.clone()).await {
                    Ok(true) => true,
                    Ok(false) => match self.arbiter.view().await {
                        Ok(current) if current == *next => true,
                        Ok(_) => return,
                        Err(_) => continue,
                    },
                    Err(_) => continue,
                };
                debug_assert!(done);
                view = next.clone();
                proposal = None;
                {
                    let mut term = self.term();
                    if term.epoch > view.epoch {
                        return;
                    }
                    term.epoch = view.epoch;
                }
                log.set_epoch(view.epoch);
                epochs.send_replace(view.epoch);
                log.quorum(|quorum| {
                    for (node, peer) in &mut quorum.peers {
                        peer.required = view.members.contains(node);
                        peer.diverged &= peer.required;
                    }
                });
                continue;
            }
            let now = Instant::now();
            let durable = log.durable_position().max(start);
            let (lost, ready) = log.quorum(|quorum| {
                let synced = quorum.synced;
                let mut lost = Vec::new();
                let mut ready = None;
                for (&node, peer) in &mut quorum.peers {
                    let last = moved.entry(node).or_insert((peer.matched, now));
                    if last.0 != peer.matched || peer.matched >= synced {
                        *last = (peer.matched, now);
                    }
                    let silent = now.saturating_duration_since(peer.answered.unwrap_or(since));
                    if peer.required {
                        // It can also answer without getting anything done.
                        let stuck = now.saturating_duration_since(last.1);
                        if peer.diverged
                            || silent > self.options.lease
                            || stuck > 4 * self.options.lease
                        {
                            lost.push(node);
                        }
                    } else if peer.answered.is_some()
                        && silent < self.options.lease / 2
                        && peer.matched >= durable
                    {
                        // From here on no commit counts without it, because it
                        // could be the next primary.
                        peer.required = true;
                        ready = Some(node);
                    }
                    if ready.is_some() {
                        break;
                    }
                }
                (lost, ready)
            });
            let mut members = view.members.clone();
            if let Some(node) = ready {
                // Commits may have counted between the two looks at it.
                let complete = log.quorum(|quorum| {
                    let peer = quorum.peers.get_mut(&node).expect("known peer");
                    peer.required = peer.matched >= log.durable_position();
                    peer.required
                });
                if !complete {
                    continue;
                }
                members.push(node);
            } else if !lost.is_empty() {
                members.retain(|member| !lost.contains(member));
            } else {
                continue;
            }
            proposal = Some(View {
                epoch: view.epoch + 1,
                primary: id,
                members,
            });
        }
    }
}

/// Keeps one other replica up to date.
struct Shipper<A, N> {
    inner: Arc<Inner<A, N>>,
    kv: PartitionedKv,
    log: Arc<Shared>,
    node: NodeId,
    epoch: watch::Receiver<u64>,
    /// Tells `ship` that the replica restarted.
    restarted: Arc<Notify>,
}

impl<A, N> Clone for Shipper<A, N> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            kv: self.kv.clone(),
            log: Arc::clone(&self.log),
            node: self.node,
            epoch: self.epoch.clone(),
            restarted: Arc::clone(&self.restarted),
        }
    }
}

impl<A: Arbiter, N: ReplicaNetwork> Shipper<A, N> {
    fn epoch(&self) -> u64 {
        *self.epoch.borrow()
    }

    /// Learn from an epoch that is newer than this primary's.
    fn observe(&self, state: &LogState) {
        let mut term = self.inner.term();
        if state.epoch > term.epoch {
            term.epoch = state.epoch;
            term.ended = false;
        }
    }

    async fn renew(self) {
        let options = &self.inner.options;
        let mut incarnation = None;
        loop {
            let sent = Instant::now();
            let request = RenewLease {
                group: options.group,
                epoch: self.epoch(),
                from: options.node,
            };
            let call = self.inner.call(self.node, &request);
            if let Ok(Ok(state)) = timeout(options.lease / 3, call).await {
                self.observe(&state);
                if state.accepted {
                    let new = incarnation.replace(state.incarnation) != Some(state.incarnation);
                    if new {
                        self.restarted.notify_one();
                    }
                    self.log.quorum(|quorum| {
                        let peer = quorum.peers.get_mut(&self.node).expect("known peer");
                        if new {
                            // It should still have everything, but ask.
                            peer.matched = 0;
                        }
                        peer.answered = peer.answered.max(Some(sent));
                    });
                }
            }
            sleep(options.heartbeat.saturating_sub(sent.elapsed())).await;
        }
    }

    fn is_required(&self) -> bool {
        self.log.quorum(|quorum| quorum.peers[&self.node].required)
    }

    async fn ship(self) {
        let mut progress = self.log.progress();
        // Position after the last one that both logs have.
        let mut next = None;
        let mut reader = None;
        let mut pin: Option<Pin> = None;
        loop {
            progress.borrow_and_update();
            let batches = match next {
                None => Vec::new(),
                Some(next) => match self.gather(next, &mut reader).await {
                    Ok(Some(batches)) => batches,
                    // The snapshot has replaced this part of the log.
                    Ok(None) if !self.is_required() => {
                        self.install(&mut pin).await;
                        reader = None;
                        Vec::new()
                    }
                    _ => {
                        sleep(self.inner.options.heartbeat).await;
                        continue;
                    }
                },
            };
            if batches.is_empty() && next.is_some() {
                if let Some(next) = next
                    && self
                        .log
                        .contains(next - 1, self.log.epoch_at(next - 1).unwrap_or(0))
                    && *progress.borrow() < next
                {
                    pin = None;
                    tokio::select! {
                        changed = progress.changed() => match changed {
                            Ok(()) => continue,
                            Err(_) => return,
                        },
                        () = self.restarted.notified() => {}
                    }
                }
                next = None;
            }
            let previous = next.map_or(0, |next| next - 1);
            let request = ShipLog {
                group: self.inner.options.group,
                epoch: self.epoch(),
                from: self.inner.options.node,
                previous,
                previous_epoch: self.log.epoch_at(previous).unwrap_or(0),
                batches,
            };
            let Ok(state) = self.inner.call(self.node, &request).await else {
                // It may or may not have them now. Ask.
                next = None;
                reader = None;
                sleep(self.inner.options.heartbeat).await;
                continue;
            };
            self.observe(&state);
            if state.epoch != request.epoch {
                sleep(self.inner.options.heartbeat).await;
                continue;
            }
            // Confirmed commits cannot be missing, except on a new disk.
            let complete = state.last >= self.log.durable_position() || !self.is_required();
            if complete && self.log.contains(state.last, state.last_epoch) {
                self.log.quorum(|quorum| {
                    let peer = quorum.peers.get_mut(&self.node).expect("known peer");
                    peer.matched = peer.matched.max(state.last);
                });
                if next != Some(state.last + 1) && !state.accepted {
                    reader = None;
                }
                next = Some(state.last + 1);
            } else if self.is_required() {
                // Its log has commits that never counted, or lost some. It has to leave the
                // view before it can lose the rest.
                self.log.quorum(|quorum| {
                    let peer = quorum.peers.get_mut(&self.node).expect("known peer");
                    peer.diverged = true;
                });
                sleep(self.inner.options.heartbeat).await;
                next = None;
            } else {
                self.install(&mut pin).await;
                next = None;
                reader = None;
            }
        }
    }

    /// Batches from `next` on, `None` if they are gone.
    async fn gather(
        &self,
        next: u64,
        reader: &mut Option<Reader>,
    ) -> Result<Option<Vec<LogBatch>>> {
        let wire = |batch: &Batch| LogBatch {
            epoch: batch.epoch,
            first: batch.first,
            records: batch.records,
            body: batch.body.clone(),
        };
        if let Some(recent) = self.log.recent(next, PART) {
            *reader = None;
            return Ok(Some(recent.iter().map(|batch| wire(batch)).collect()));
        }
        let log = Arc::clone(&self.log);
        let mut open = reader.take().filter(|reader| reader.next() == next);
        let (found, open) = blocking(move || {
            if open.is_none() {
                open = log.reader(next)?;
            }
            let Some(mut from) = open else {
                return Ok::<_, ThreeFsError>((None, None));
            };
            let (mut found, mut bytes) = (Vec::new(), 0);
            while bytes < PART
                && let Some(batch) = from.read()?
            {
                bytes += batch.body.len();
                found.push(batch);
            }
            Ok((Some(found), Some(from)))
        })
        .await??;
        *reader = open;
        Ok(found
            .filter(|found| !found.is_empty())
            .map(|found| found.iter().map(wire).collect()))
    }

    /// Send the newest snapshot. The log after it stays until `pin` is dropped.
    async fn install(&self, pin: &mut Option<Pin>) {
        if self.try_install(pin).await.is_err() {
            sleep(self.inner.options.heartbeat).await;
        }
    }

    async fn try_install(&self, pin: &mut Option<Pin>) -> Result<()> {
        let (log, kv, held) = (Arc::clone(&self.log), self.kv.clone(), pin.take());
        let (held, archive) = blocking(move || {
            let held = held.unwrap_or_else(|| log.pin());
            let archive = log.latest(&held, &kv.tables)?;
            Ok::<_, ThreeFsError>((held, Arc::new(archive)))
        })
        .await??;
        *pin = Some(held);
        let (position, length) = (archive.position, archive.length);
        let mut offset = 0;
        while offset < length {
            let source = Arc::clone(&archive);
            let data = blocking(move || {
                let mut data = vec![0; (length - offset).min(PART as u64) as usize];
                source.read_at(&mut data, offset)?;
                Ok::<_, ThreeFsError>(data)
            })
            .await??;
            let end = offset + data.len() as u64;
            let request = InstallSnapshot {
                group: self.inner.options.group,
                epoch: self.epoch(),
                from: self.inner.options.node,
                position,
                offset,
                data: data.into(),
                done: end == length,
            };
            let state = self.inner.call(self.node, &request).await?;
            self.observe(&state);
            if !state.accepted {
                return Err(invalid("the replica refused a snapshot"));
            }
            offset = end;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
