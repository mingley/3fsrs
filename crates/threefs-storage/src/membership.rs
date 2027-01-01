//! What a storage server needs from the management service: permission to
//! serve for a while, and the current routing. The server trusts the promises
//! below for safety. None of them can be checked from here.
//!
//! 1. A lease of length L is granted when a heartbeat arrives, and the server
//!    counts L from *before* it sent that heartbeat. The authority must not
//!    publish a chain version that stops a serving target from serving before
//!    L plus a margin for clock drift has passed since the last grant to its
//!    node. A target that reported itself offline needs no wait. Nor does one
//!    that a new process of this node leaves out of its registration, if that
//!    process says that it is [alone](Registration::alone).
//! 2. A grant returns the routing version at the moment it was made. Routing
//!    versions never decrease and change with every chain or address change.
//!    A chain version increases with every change to its members or roles.
//! 3. A replica becomes serving only when a chain is created, by returning as
//!    the last authority of a chain, or by reporting that it is up to date
//!    under the current chain version.
//! 4. A target is bound to the disk that first registered it. A different
//!    disk, or a disk that adopted an older chain version than it reported
//!    before, may only be accepted while the target is not serving.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use threefs_core::{
    ChainId, ChainVersion, LocalTargetState, NodeId, PublicTargetState, Result, RoutingInfoVersion,
    StatusCode, TargetId, ThreeFsError,
};
use threefs_net::Clock;
use threefs_proto::services::{LeaveChain, Unreachable};

/// One replica of a chain and where to reach it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub target: TargetId,
    pub node: NodeId,
    pub state: PublicTargetState,
    /// The operator wants it out of service. Its server has to give it up.
    pub disabled: bool,
    /// The routing version in which the operator last ended that. Zero if never.
    pub enabled: RoutingInfoVersion,
    /// Serves the typed client API.
    pub client: SocketAddr,
    /// Serves replication. Expose it to other storage servers only.
    pub peer: SocketAddr,
}

/// Serving members come first in replication order, then the others.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainRoute {
    pub version: ChainVersion,
    pub members: Vec<Member>,
}

impl ChainRoute {
    /// The replicas that serve reads. The first one coordinates writes.
    pub fn serving(&self) -> impl DoubleEndedIterator<Item = &Member> {
        self.members
            .iter()
            .filter(|m| m.state == PublicTargetState::Serving)
    }

    /// The replica that receives every write but does not serve yet.
    pub fn syncing(&self) -> Option<&Member> {
        self.members
            .iter()
            .find(|m| m.state == PublicTargetState::Syncing)
    }

    /// One unusable chain must not stop the others.
    pub(crate) fn validate(&self) -> Result<()> {
        let distinct = |count| count == self.members.len();
        let serving = self.serving().count();
        if self.version.get() == 0
            || !distinct(
                self.members
                    .iter()
                    .map(|m| m.node)
                    .collect::<BTreeSet<_>>()
                    .len(),
            )
            || !distinct(
                self.members
                    .iter()
                    .map(|m| m.target)
                    .collect::<BTreeSet<_>>()
                    .len(),
            )
            || self.members[..serving]
                .iter()
                .any(|m| m.state != PublicTargetState::Serving)
            || self
                .members
                .iter()
                .filter(|m| m.state == PublicTargetState::Syncing)
                .count()
                > usize::from(serving > 0)
        {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "unusable chain in routing",
            ));
        }
        Ok(())
    }
}

/// An immutable routing decision.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Distinguishes deployments that reuse the same small numbers.
    pub cluster: u64,
    pub version: RoutingInfoVersion,
    pub chains: BTreeMap<ChainId, ChainRoute>,
}

impl Snapshot {
    pub(crate) fn find(&self, target: TargetId) -> Option<(ChainId, &ChainRoute, &Member)> {
        self.chains.iter().find_map(|(&id, route)| {
            let member = route.members.iter().find(|m| m.target == target)?;
            Some((id, route, member))
        })
    }
}

/// Durable facts about one hosted target, repeated with each heartbeat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Claim {
    pub target: TargetId,
    /// Random identity from formatting the disk.
    pub disk: [u8; 16],
    /// The last chain version recorded on this disk, if any.
    pub adopted: Option<(ChainId, ChainVersion)>,
    /// It holds every write that was acknowledged up to that version.
    pub complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registration {
    pub node: NodeId,
    pub client: SocketAddr,
    pub peer: SocketAddr,
    pub claims: Vec<Claim>,
    /// This process listens where clients find this node, so an earlier one
    /// with the same client address has ended. It does not serve any target
    /// without a claim itself either.
    pub alone: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    pub lease_micros: u64,
    pub routing: RoutingInfoVersion,
    /// Targets of this node that have to stop and report themselves offline,
    /// because they and another member of their chain cannot reach each other.
    pub leave: Vec<LeaveChain>,
}

/// Where to learn the current routing. Every answer is at least as new as
/// all that were given before the call.
pub trait RouteSource: Send + Sync + 'static {
    fn snapshot(&self) -> impl Future<Output = Result<Arc<Snapshot>>> + Send;
}

/// The management service as seen by a storage server. An error or a lost
/// reply is always safe. The server stops serving when its lease runs out.
pub trait Membership: RouteSource {
    fn register(&self, node: Registration) -> impl Future<Output = Result<()>> + Send;

    /// Fails with `VersionMismatch` or `NotFound` if the node has to register
    /// again, because another process may have taken its place.
    /// `unreachable` replaces what the node complained about before.
    fn heartbeat(
        &self,
        node: NodeId,
        claims: Vec<Claim>,
        unreachable: Vec<Unreachable>,
    ) -> impl Future<Output = Result<Grant>> + Send;

    /// Fails with `VersionMismatch` unless `version` is the current version of
    /// the chain. `Offline` gives up the right to serve and `UpToDate` ends a
    /// catch-up. `Online` offers a returning target for one.
    fn report(
        &self,
        target: TargetId,
        chain: ChainId,
        version: ChainVersion,
        state: LocalTargetState,
    ) -> impl Future<Output = Result<()>> + Send;
}

/// Permission to serve, valid on the local monotonic clock only.
pub(crate) struct Lease {
    clock: Arc<dyn Clock + Send + Sync>,
    until: AtomicU64,
}

impl Lease {
    pub fn new(clock: Arc<dyn Clock + Send + Sync>) -> Self {
        Self {
            clock,
            until: AtomicU64::new(0),
        }
    }

    pub fn now(&self) -> u64 {
        self.clock.now_micros()
    }

    /// `sent` was read before the heartbeat left, so transit time and any
    /// pause in between shorten the lease instead of extending it.
    pub fn extend(&self, sent: u64, micros: u64) {
        self.until
            .fetch_max(sent.saturating_add(micros), Ordering::SeqCst);
    }

    /// Another process may serve in place of this one.
    pub fn revoke(&self) {
        self.until.store(0, Ordering::SeqCst);
    }

    pub fn check(&self) -> Result<()> {
        if self.now() >= self.until.load(Ordering::SeqCst) {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "storage lease expired",
            ));
        }
        Ok(())
    }
}
