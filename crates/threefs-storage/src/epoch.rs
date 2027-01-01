//! One replica's part in one version of one chain. Everything that serves,
//! stages or acknowledges goes through here, so the lease and the version are
//! checked in a single place. A new chain version gets a new instance.
//!
//! Closing is immediate and stops replies. Retiring additionally waits for
//! disk work that was already admitted. Only then may a successor start.

use std::slice::from_ref;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, FeatureFlags, NodeId, PublicTargetState, Result,
    StatusCode, TargetId, ThreeFsError,
};
use threefs_net::{Clock, Transport};
use threefs_proto::MessagePacket;
use tokio::sync::RwLock;

use crate::batch::validate;
use crate::forget::Disk;
use crate::forward::{self, Successor};
use crate::gates::KeyGates;
use crate::links::{Links, Onward};
use crate::membership::{ChainRoute, Lease};
use crate::reconfigure::Feed;
use crate::replica::Hot;
use crate::session::{Gate, Members, serve_watched};
use crate::target::Target;
use crate::wire::{Reply, Request, Stamp, View};
use crate::{
    Chain, Guard, ListPage, ListQuery, Mutation, ReadRange, Replica, RequestId, Versioned,
};

/// Recorded on disk, but this replica's staged writes are not resolved yet.
const ADOPTED: u8 = 0;
/// All serving replicas left the previous version. Reads and replication work.
const JOINED: u8 = 1;
/// The head finished every write it found. New writes work.
const LEADING: u8 = 2;

pub(crate) fn unavailable(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, reason)
}

/// Only for refusals before a request can have had any effect.
pub(crate) fn not_admitted(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotAdmitted, reason)
}

fn unexpected() -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, "expected replica view")
}

pub(crate) struct Core {
    pub chain: ChainId,
    pub route: ChainRoute,
    pub node: NodeId,
    pub target: Arc<Target>,
    pub role: PublicTargetState,
    pub links: Arc<Links>,
    lease: Arc<Lease>,
    open: AtomicBool,
    phase: AtomicU8,
    gate: Arc<Gate>,
    next: Option<Successor<Onward>>,
    /// Orders forwarded writes and background copies of the same key. Only
    /// the predecessor of a replica that catches up has one.
    pub copies: Option<KeyGates>,
}

impl Core {
    fn check(&self) -> Result<()> {
        if !self.open.load(Ordering::SeqCst) {
            return Err(unavailable("chain version is being replaced"));
        }
        self.lease.check()
    }

    async fn local(&self, packet: MessagePacket) -> Result<MessagePacket> {
        self.check()?;
        let request = packet.clone();
        let reply = serve_watched(
            Arc::downgrade(&self.gate),
            self.node,
            packet,
            &self.target.health,
        )
        .await
        .inspect_err(|error| self.target.ledger.note(&request, error))?;
        self.check()?;
        Ok(reply)
    }

    /// How many members a write goes to after this one. Without any, no request
    /// here waits for the network.
    pub fn successors(&self) -> usize {
        let members = self.route.serving().chain(self.route.syncing());
        members.skip_while(|m| m.node != self.node).skip(1).count()
    }

    /// Serve one replication or read request addressed to this version. The
    /// permission to do so is checked again after every step, so nothing is
    /// acknowledged by a replica that others may have replaced by now.
    pub async fn handle(&self, packet: MessagePacket) -> Result<MessagePacket> {
        if self.phase.load(Ordering::SeqCst) == ADOPTED && !Request::is_inspect(&packet) {
            return Err(unavailable("replica is still joining this chain version"));
        }
        let key;
        let _key = match &self.copies {
            Some(gates) if Request::is_forward(&packet) => {
                key = Request::decode(&packet)?.2;
                Some(gates.lock(&key).await)
            }
            _ => None,
        };
        let result = forward::handle(self.next.as_ref(), packet, |msg| self.local(msg)).await;
        if self.role == PublicTargetState::Syncing
            && let Err(error) = &result
            && error.code() == StatusCode::NoSpace
        {
            // It can never catch up, and every write waits for it.
            let reason = format!("no space to catch up: {}", error.message());
            self.target.health.fail(&reason);
        }
        result
    }
}

/// How this node's coordinator reaches the members, including itself.
pub(crate) struct Port(Arc<Core>);

impl Clock for Port {
    fn now_micros(&self) -> u64 {
        self.0.lease.now()
    }
}

impl Transport for Port {
    fn local_node(&self) -> NodeId {
        self.0.node
    }

    async fn call(&self, dst: NodeId, packet: MessagePacket) -> Result<MessagePacket> {
        if dst == self.0.node {
            return self.0.handle(packet).await;
        }
        self.0.links.send(dst, packet).await
    }
}

/// See [`Epoch::holding`].
pub(crate) struct Holding {
    pub committed: Option<ChunkVer>,
    /// The images that are not damaged.
    pub intact: View,
    /// Describes a damaged intent. The committed image is then left out too.
    pub damaged_intent: Option<Stamp>,
}

pub(crate) struct Epoch {
    pub core: Arc<Core>,
    pub coordinator: Chain<Port>,
    /// The head failed a write that may have left an intent behind.
    pub unfinished: AtomicBool,
    /// Writes staged here under an earlier version, which some reader may have
    /// seen. Only kept by a replica with a successor that catches up.
    pub inherited: Mutex<Vec<(ChunkId, ChunkVer)>>,
    /// This replica received everything it had missed.
    pub caught_up: AtomicBool,
    /// This replica's successor confirmed that it received everything.
    pub fed: AtomicBool,
    /// What it has received until then.
    pub feed: tokio::sync::Mutex<Feed>,
    /// Set by a head while its members may have different floors. Locked while
    /// raising them.
    pub uneven: tokio::sync::Mutex<bool>,
    /// The head's own disk.
    pub disk: Disk,
}

impl Epoch {
    /// `caught_up` comes from the disk's record of the same version.
    pub fn new(
        chain: ChainId,
        route: ChainRoute,
        node: NodeId,
        target: Arc<Target>,
        lease: Arc<Lease>,
        links: Arc<Links>,
        caught_up: bool,
    ) -> Result<Self> {
        let serving: Vec<_> = route.serving().map(|m| m.node).collect();
        let syncing = route.syncing().map(|m| m.node);
        let order: Vec<_> = serving.iter().copied().chain(syncing).collect();
        let place = order
            .iter()
            .position(|&n| n == node)
            .ok_or_else(|| unavailable("target does not replicate this chain"))?;
        let last_serving = place + 1 == serving.len();
        let next = order.get(place + 1).map(|&peer| Successor {
            peer,
            tail: place + 2 == order.len(),
            // A replica that catches up needs the complete image, because it
            // may lack the version before.
            early: (place == 0 && syncing.is_none()).then(|| links.load.clone()),
            transport: Onward {
                links: Arc::clone(&links),
                install: syncing == Some(peer),
            },
        });
        let replica = Replica::new(
            Arc::clone(&target.engine),
            chain,
            route.version,
            last_serving && next.is_none(),
        )
        .with_graves(Arc::clone(&target.graves), syncing == Some(node));
        let disk = Disk {
            engine: Arc::clone(&target.engine),
            health: Arc::clone(&target.health),
            graves: Arc::clone(&target.graves),
        };
        let role = if syncing == Some(node) {
            PublicTargetState::Syncing
        } else {
            PublicTargetState::Serving
        };
        let version = route.version;
        let core = Arc::new(Core {
            chain,
            node,
            target,
            role,
            links,
            lease,
            open: AtomicBool::new(true),
            phase: AtomicU8::new(ADOPTED),
            gate: Arc::new(RwLock::new(Some(Members::from([(node, replica)])))),
            copies: (last_serving && next.is_some()).then(KeyGates::default),
            next,
            route,
        });
        let coordinator = Chain::new(chain, version, serving, Port(Arc::clone(&core)))?;
        let coordinator = if let Some(successor) = syncing {
            coordinator.with_syncing_successor(successor)
        } else {
            coordinator.with_forwarding()
        };
        Ok(Self {
            core,
            coordinator,
            unfinished: AtomicBool::new(false),
            inherited: Mutex::default(),
            caught_up: AtomicBool::new(caught_up),
            fed: AtomicBool::new(false),
            feed: tokio::sync::Mutex::default(),
            uneven: tokio::sync::Mutex::new(false),
            disk,
        })
    }

    pub fn version(&self) -> ChainVersion {
        self.core.route.version
    }

    pub fn target(&self) -> TargetId {
        self.core.target.id
    }

    pub fn is_head(&self) -> bool {
        self.core.role == PublicTargetState::Serving
            && self.core.route.serving().next().map(|m| m.node) == Some(self.core.node)
    }

    pub fn check(&self) -> Result<()> {
        self.core.check()
    }

    pub fn joined(&self) -> bool {
        self.core.phase.load(Ordering::SeqCst) >= JOINED
    }

    pub fn leading(&self) -> bool {
        self.core.phase.load(Ordering::SeqCst) >= LEADING
    }

    pub fn set_joined(&self) {
        self.core.phase.fetch_max(JOINED, Ordering::SeqCst);
    }

    pub fn set_leading(&self) {
        self.core.phase.fetch_max(LEADING, Ordering::SeqCst);
    }

    /// From now on nothing is acknowledged or returned to a caller.
    pub fn close(&self) {
        self.core.open.store(false, Ordering::SeqCst);
    }

    /// Wait until no disk work of this version can still happen. That can take
    /// forever on a disk that hangs.
    pub async fn retire(&self) {
        self.close();
        self.core.gate.write().await.take();
    }

    /// Let the last serving replica answer for keys with a write in progress.
    pub async fn settle(&self) {
        if let Some(members) = self.core.gate.read().await.as_ref() {
            members[&self.core.node].settle();
        }
    }

    /// All serving replicas have the floor of this one, so it may show it.
    pub async fn show_floor(&self) {
        if let Some(members) = self.core.gate.read().await.as_ref() {
            members[&self.core.node].shown().open();
        }
    }

    pub async fn shows_floor(&self) -> bool {
        let gate = self.core.gate.read().await;
        gate.as_ref()
            .is_some_and(|members| members[&self.core.node].shown().is_open())
    }

    /// Whether this replica takes client writes. Check it before anything
    /// else, so that a refusal means that the write had no effect.
    pub fn admit_update(&self) -> Result<()> {
        if !self.is_head() {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "not the head of this chain, refresh routing",
            ));
        }
        if !self.leading() {
            return Err(not_admitted("head is still recovering earlier writes"));
        }
        Ok(())
    }

    /// The caller has checked [`Self::admit_update`]. From here on an error
    /// never claims that the write was not admitted.
    pub async fn update(
        &self,
        id: &ChunkId,
        request: RequestId,
        guard: Guard,
        op: Mutation,
        flags: FeatureFlags,
    ) -> Result<ChunkVer> {
        self.check()?;
        let attempt = || {
            let op = op.clone();
            self.coordinator.update_if(id, request, guard, op, flags)
        };
        let mut result = attempt().await;
        // The head could not read the image that this write builds on. That is
        // found out before anything is staged. An image that was damaged and
        // had no write on top of it until now also proves that.
        if matches!(&result, Err(error) if error.code() == StatusCode::ChecksumMismatch)
            && matches!(self.repair(id).await, Ok(true))
        {
            result = attempt().await;
        }
        // A failed guard and a full chain are noticed at the head before
        // anything is staged.
        if result.as_ref().is_err_and(|e| {
            let refused = [StatusCode::PreconditionFailed, StatusCode::NoSpace];
            !refused.contains(&e.code())
        }) {
            self.unfinished.store(true, Ordering::SeqCst);
        }
        let version = result.map_err(|error| match error.code() {
            // The route was right. This is about the request's own sequence
            // number, which a refresh cannot fix.
            StatusCode::VersionMismatch => {
                ThreeFsError::new(StatusCode::InvalidArgument, error.message())
            }
            // A member refused its part, but others may have done theirs. Or
            // its disk failed, and the chain will soon go on without it.
            StatusCode::TransactionConflict | StatusCode::NotAdmitted | StatusCode::Internal => {
                unavailable(error.message())
            }
            _ => error,
        })?;
        self.check()?;
        Ok(version)
    }

    /// Read from one value in memory, by the rules of [`Self::read`]. `None` if
    /// that has to do it.
    pub fn hot(&self, range: &ReadRange) -> Option<Hot> {
        let serving = self.core.role == PublicTargetState::Serving && self.joined();
        if !serving || self.check().is_err() || validate(from_ref(range)).is_err() {
            return None;
        }
        let members = self.core.gate.try_read().ok()?;
        let hot = members.as_ref()?.get(&self.core.node)?.hot(range)?;
        self.check().ok()?;
        Some(hot)
    }

    pub async fn read(&self, ranges: &[ReadRange]) -> Result<Vec<Option<Bytes>>> {
        let at = self.core.node;
        self.answer(self.coordinator.read_batch(at, ranges)).await
    }

    pub async fn read_versioned(&self, ranges: &[ReadRange]) -> Result<Vec<Versioned>> {
        let at = self.core.node;
        self.answer(self.coordinator.read_batch_versioned(at, ranges))
            .await
    }

    pub async fn list(&self, query: &ListQuery) -> Result<ListPage> {
        self.answer(self.coordinator.list(self.core.node, query))
            .await
    }

    /// Run a read while this replica may serve, and check that it still may.
    async fn answer<R>(&self, work: impl Future<Output = Result<R>>) -> Result<R> {
        self.check()?;
        if self.core.role != PublicTargetState::Serving {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "target does not serve reads, refresh routing",
            ));
        }
        if !self.joined() {
            return Err(unavailable("replica is still joining this chain version"));
        }
        let values = work.await.map_err(|error| match error.code() {
            // The tail has a write that the head is about to finish.
            StatusCode::TransactionConflict => unavailable(error.message()),
            _ => error,
        })?;
        // The answer was current at some point after the call began, because
        // no version without this replica could exist until now.
        self.check()?;
        Ok(values)
    }

    /// Both images of a key at another member, or here.
    pub async fn inspect(&self, at: NodeId, id: &ChunkId) -> Result<View> {
        match self.ask(at, id, Request::Inspect).await? {
            Reply::View(view) => Ok(view),
            _ => Err(unexpected()),
        }
    }

    /// What a member holds of a key, as far as it can be read.
    pub async fn holding(&self, at: NodeId, id: &ChunkId) -> Result<Holding> {
        let mut reply = self.ask(at, id, Request::Inspect).await;
        if matches!(&reply, Err(e) if e.code() == StatusCode::ChecksumMismatch) {
            reply = self.ask(at, id, Request::Assess).await;
        }
        let none = View {
            committed: None,
            pending: None,
        };
        Ok(match reply? {
            Reply::View(view) => Holding {
                committed: view.committed.as_ref().map(|image| image.version),
                intact: view,
                damaged_intent: None,
            },
            Reply::Damaged { version, pending } => Holding {
                committed: Some(version),
                intact: View { pending, ..none },
                damaged_intent: None,
            },
            Reply::DamagedIntent { committed, intent } => Holding {
                committed,
                intact: none,
                damaged_intent: Some(intent),
            },
            _ => return Err(unexpected()),
        })
    }

    #[cfg(feature = "fault-injection")]
    pub async fn clear_cache(&self) {
        if let Some(members) = self.core.gate.read().await.as_ref() {
            members[&self.core.node].clear_cache();
        }
    }

    pub async fn ask(&self, at: NodeId, id: &ChunkId, request: Request) -> Result<Reply> {
        let packet = request.packet(self.core.chain, self.version(), id, 1)?;
        let reply = if at == self.core.node {
            self.core.handle(packet).await?
        } else {
            self.core.links.send(at, packet).await?
        };
        Reply::decode(&reply)
    }
}
