//! [`Membership`] over the replicated managers of `threefs-mgmtd`. How they
//! keep the promises that `membership.rs` lists:
//!
//! 1. The leader takes a silent node offline after its full timeout, a third
//!    longer than the lease, and counts from when the heartbeat arrived. A
//!    target leaves a chain only while it is offline. A new process may take
//!    over a node early if it has the same addresses, because the old one
//!    must have released them. See below for targets that it does not have.
//! 2. Every registration, and every change of a chain or target, creates a
//!    new routing version. A change of a chain's targets also creates a new
//!    chain version. The version in a grant is read together with the grant.
//! 3. The managers accept `UpToDate` only for a synchronizing or serving
//!    target and the current chain version.
//! 4. Registration compares the disk and its newest chain version with what
//!    was confirmed before. A target that does not match stays offline with a
//!    `fault`. This side then refuses to start, and passes on no routing in
//!    which it does not find its own registration without a fault. Otherwise
//!    a disk could record a chain version whose writes it lacks.
//!
//! # A restart without one of the disks
//!
//! The managers refuse a registration that leaves out a target of an online
//! node, or has another disk for it, unless the target is offline. Otherwise its
//! chain could go on while somebody still answers reads of the target from an
//! old lease. That could be
//!
//! * the process before this one, or
//! * this very process, if the registration is a delayed copy of an earlier one
//!   and the target was found since.
//!
//! To wait for the old lease would be safe, but it holds up all other targets,
//! and every new leader starts to count again. A process that is
//! [alone](Registration::alone) knows that the first case is over. So it reports
//! such targets offline, in the name of the process before it, and then
//! registers. The report names the incarnation that it speaks for and the chain
//! version. It has no effect once this or another process has registered, so a
//! late copy cannot hit a target that serves again. A late copy of the
//! registration is refused, as ever.
//!
//! Three cases still wait for the old lease: a node with another address, a target
//! that belongs to no chain, as there is no report for that, and a disk that was
//! rolled back, because only the managers find that out.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{
    ChainId, ChainVersion, LocalTargetState, NodeId, PublicTargetState, Result, StatusCode,
    TargetId, ThreeFsError,
};
use threefs_mgmtd::{Fault, ManagerClient, RoutingInfo};
use threefs_proto::services::{
    Adopted, Heartbeat, RegisterNode, RegisterTarget, TargetReport, Unreachable,
};

use crate::membership::{
    ChainRoute, Claim, Grant, Member, Membership, Registration, RouteSource, Snapshot,
};

/// The lease counts from before the first attempt. Give up early enough to
/// start again with a fresh one.
const HEARTBEAT_BUDGET: Duration = Duration::from_secs(2);
const BUDGET: Duration = Duration::from_secs(5);
/// Stands in for an address that is not numeric. Connecting to it fails.
const NOWHERE: SocketAddr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);

/// The registration that all further calls are based on.
#[derive(Clone)]
struct Identity {
    node: NodeId,
    incarnation: u64,
    targets: Vec<TargetId>,
}

impl Identity {
    fn check(&self, routing: &RoutingInfo) -> Result<()> {
        let known = routing.nodes.get(&self.node);
        if known.is_none_or(|node| node.incarnation != self.incarnation) {
            return Err(mismatch("another process registered this node"));
        }
        for target in &self.targets {
            let fault = routing.targets.get(target).map(|info| info.fault);
            if let Some(fault) = fault.unwrap_or(Some(Fault::Missing)) {
                return Err(mismatch(format!(
                    "the managers refuse the disk of {target}: {fault:?}"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct State {
    identity: Option<Identity>,
    latest: Option<(Arc<RoutingInfo>, Arc<Snapshot>)>,
    /// Every message to the managers repeats it.
    unreachable: Vec<Unreachable>,
}

/// One storage server's or client's view of the managers. Each server needs
/// its own.
pub struct ManagedMembership {
    client: Arc<ManagerClient>,
    state: Mutex<State>,
}

fn mismatch(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, reason)
}

fn numeric(addr: Option<&String>) -> SocketAddr {
    addr.and_then(|addr| addr.parse().ok()).unwrap_or(NOWHERE)
}

fn convert(cluster: u64, routing: &RoutingInfo) -> Snapshot {
    let member = |&target: &TargetId| {
        let info = &routing.targets[&target];
        let node = &routing.nodes[&info.node];
        Member {
            target,
            node: info.node,
            state: info.public,
            disabled: info.disabled,
            enabled: info.enabled,
            client: numeric(node.addr.as_ref()),
            peer: numeric(node.peer_addr.as_ref().or(node.addr.as_ref())),
        }
    };
    // To take part in the version of a chain without a known authority would
    // make every disk forget that it is complete.
    let known = routing
        .chains
        .iter()
        .filter(|(id, _)| !routing.recovering.contains_key(id));
    let chains = known.map(|(&id, chain)| {
        let route = ChainRoute {
            version: chain.version,
            members: chain.targets.iter().map(member).collect(),
        };
        (id, route)
    });
    Snapshot {
        cluster,
        version: routing.version,
        chains: chains.collect(),
    }
}

/// Repeat for each target what the managers already know, so that only the
/// chain version recorded on its disk is news. Before the first snapshot
/// there is nothing to repeat.
fn progress(routing: &RoutingInfo, claims: &[Claim]) -> Vec<TargetReport> {
    claims
        .iter()
        .filter_map(|claim| {
            let (chain, chain_version) = claim.adopted?;
            let info = routing.targets.get(&claim.target)?;
            (info.chain == Some(chain)).then_some(TargetReport {
                target: claim.target,
                chain,
                chain_version,
                state: info.local,
            })
        })
        .collect()
}

impl ManagedMembership {
    #[must_use]
    pub fn new(client: Arc<ManagerClient>) -> Self {
        Self {
            client,
            state: Mutex::default(),
        }
    }

    async fn refresh(&self) -> Result<(Arc<RoutingInfo>, Arc<Snapshot>)> {
        let known = self.state.lock().unwrap().latest.clone();
        let version = known.as_ref().map(|(routing, _)| routing.version);
        let next = self
            .client
            .routing(version.unwrap_or_default(), BUDGET)
            .await?;
        let next = match (next, known) {
            (Some(next), _) => {
                let snapshot = convert(self.client.cluster(), &next);
                (next, Arc::new(snapshot))
            }
            (None, Some(known)) => return Ok(known),
            // Only possible while nothing was ever registered.
            (None, None) => Default::default(),
        };
        let mut state = self.state.lock().unwrap();
        if let Some(latest) = &state.latest
            && latest.0.version > next.0.version
        {
            return Ok(latest.clone());
        }
        state.latest = Some(next.clone());
        Ok(next)
    }

    async fn beat(
        &self,
        node: NodeId,
        targets: Vec<TargetReport>,
        budget: Duration,
    ) -> Result<Grant> {
        let (incarnation, unreachable) = {
            let state = self.state.lock().unwrap();
            let identity = state.identity.as_ref().filter(|known| known.node == node);
            let identity = identity.ok_or_else(|| mismatch("node is not registered"))?;
            (identity.incarnation, state.unreachable.clone())
        };
        let request = Heartbeat {
            cluster: self.client.cluster(),
            node,
            incarnation,
            targets,
            unreachable,
        };
        let reply = self.client.call(&request, budget).await?;
        Ok(Grant {
            lease_micros: reply.lease_micros,
            routing: reply.version,
            leave: reply.leave,
        })
    }
}

/// Targets that the managers would take offline for this registration, if their
/// node is online at the same address.
fn left_out(routing: &RoutingInfo, node: &RegisterNode) -> Option<(u64, Vec<TargetReport>)> {
    let known = routing.nodes.get(&node.node)?;
    if !known.online || known.addr.as_ref() != Some(&node.addr) {
        return None;
    }
    let is_found = |id: &TargetId, disk: &String| {
        let mut claims = node.targets.iter();
        claims.any(|claim| claim.target == *id && (disk.is_empty() || claim.disk == *disk))
    };
    let owned = routing.targets.iter().filter(|(id, info)| {
        info.node == node.node
            && info.local != LocalTargetState::Offline
            && !is_found(id, &info.disk)
    });
    let report = |(&target, info): (&TargetId, &threefs_mgmtd::Target)| {
        let chain = info.chain?;
        Some(TargetReport {
            target,
            chain,
            chain_version: routing.chains.get(&chain)?.version,
            state: LocalTargetState::Offline,
        })
    };
    let reports: Vec<_> = owned.filter_map(report).collect();
    (!reports.is_empty()).then_some((known.incarnation, reports))
}

impl ManagedMembership {
    /// Speak for the process before this one, which has ended.
    async fn give_up_lost_disks(&self, node: &RegisterNode) -> Result<()> {
        // The chains may change at the same time.
        for _ in 0..8 {
            let routing = self.refresh().await?.0;
            let Some((incarnation, targets)) = left_out(&routing, node) else {
                break;
            };
            let request = Heartbeat {
                cluster: node.cluster,
                node: node.node,
                incarnation,
                targets,
                unreachable: Vec::new(),
            };
            match self.client.call(&request, BUDGET).await {
                Err(error) if error.code() != StatusCode::VersionMismatch => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }
}

impl RouteSource for ManagedMembership {
    async fn snapshot(&self) -> Result<Arc<Snapshot>> {
        let (routing, snapshot) = self.refresh().await?;
        let identity = self.state.lock().unwrap().identity.clone();
        if let Some(identity) = identity {
            identity.check(&routing)?;
        }
        Ok(snapshot)
    }
}

impl Membership for ManagedMembership {
    async fn register(&self, node: Registration) -> Result<()> {
        let request = RegisterNode {
            cluster: self.client.cluster(),
            node: node.node,
            addr: node.client.to_string(),
            peer_addr: Some(node.peer.to_string()),
            targets: node
                .claims
                .iter()
                .map(|claim| RegisterTarget {
                    target: claim.target,
                    disk: format!("{:032x}", u128::from_be_bytes(claim.disk)),
                    adopted: claim
                        .adopted
                        .map(|(chain, version)| Adopted { chain, version }),
                    complete: claim.complete,
                })
                .collect(),
        };
        if node.alone {
            self.give_up_lost_disks(&request).await?;
        }
        let reply = self.client.call(&request, BUDGET).await?;
        self.state.lock().unwrap().identity = Some(Identity {
            node: node.node,
            incarnation: reply.incarnation,
            targets: node.claims.iter().map(|claim| claim.target).collect(),
        });
        // The reply does not say whether the disks were accepted.
        self.snapshot().await.map(drop)
    }

    async fn heartbeat(
        &self,
        node: NodeId,
        claims: Vec<Claim>,
        unreachable: Vec<Unreachable>,
    ) -> Result<Grant> {
        let known = {
            let mut state = self.state.lock().unwrap();
            state.unreachable = unreachable;
            state.latest.clone()
        };
        let reports = known.map(|(routing, _)| progress(&routing, &claims));
        self.beat(node, reports.unwrap_or_default(), HEARTBEAT_BUDGET)
            .await
    }

    /// The managers ignore a report that came too late, so look at the result
    /// instead. The lease that comes with it is not used.
    async fn report(
        &self,
        target: TargetId,
        chain: ChainId,
        version: ChainVersion,
        state: LocalTargetState,
    ) -> Result<()> {
        let known = self.state.lock().unwrap().latest.clone();
        let owner = known.and_then(|(routing, _)| Some(routing.targets.get(&target)?.node));
        let node = owner.ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, format!("{target} is not in routing"))
        })?;
        let report = TargetReport {
            target,
            chain,
            chain_version: version,
            state,
        };
        self.beat(node, vec![report], BUDGET).await?;
        let routing = self.refresh().await?.0;
        let info = routing.targets.get(&target);
        let done = info.is_some_and(|info| match state {
            LocalTargetState::Offline => info.local == LocalTargetState::Offline,
            LocalTargetState::Online => info.local != LocalTargetState::Offline,
            LocalTargetState::UpToDate => info.public == PublicTargetState::Serving,
        });
        if done {
            return Ok(());
        }
        Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            format!("{chain} changed before {target} reported"),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_mgmtd::{Command, JoinTarget};

    #[test]
    fn heartbeats_repeat_the_known_state_and_reveal_only_new_versions() -> Result<()> {
        let mut routing = RoutingInfo::default();
        for id in [1, 2] {
            routing.apply(Command::Join {
                node: NodeId(id),
                addr: format!("10.0.0.{id}:1"),
                peer_addr: (id == 1).then(|| "10.9.0.1:2".into()),
                targets: vec![JoinTarget {
                    id: TargetId(id.into()),
                    disk: "d".into(),
                    adopted: None,
                    complete: false,
                }],
                rolled_back: Default::default(),
            })?;
        }
        routing.apply(Command::SetChain {
            id: ChainId(5),
            targets: vec![TargetId(1), TargetId(2)],
        })?;
        routing.apply(Command::Timeout(NodeId(2)))?;
        let snapshot = convert(7, &routing);
        let members = &snapshot.chains[&ChainId(5)].members;
        assert_eq!(members[0].peer, "10.9.0.1:2".parse().unwrap());
        assert_eq!(members[1].peer, "10.0.0.2:1".parse().unwrap());
        assert_eq!(members[1].state, PublicTargetState::Offline);
        assert_eq!(numeric(Some(&"host:1".into())), NOWHERE);

        let claim = |id, chain, version| Claim {
            target: TargetId(id),
            disk: [0; 16],
            adopted: Some((ChainId(chain), ChainVersion(version))),
            complete: true,
        };
        let blank = Claim {
            adopted: None,
            ..claim(2, 5, 1)
        };
        let claims = [claim(1, 5, 2), claim(2, 5, 1), claim(1, 6, 9), blank];
        let reports = progress(&routing, &claims);
        let states: Vec<_> = reports.iter().map(|r| (r.target.get(), r.state)).collect();
        use LocalTargetState::{Offline, Online};
        assert_eq!(states, [(1, Online), (2, Offline)]);
        Ok(())
    }
}
