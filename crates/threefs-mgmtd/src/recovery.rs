//! Starting new managers from an export of older ones.
//!
//! An export can be outdated. What changed after it was written is lost, and
//! using what it says about the past as if it were the present would be worse:
//! a replica that missed the last writes could serve, or a version number could
//! mean two different things. So an import
//!
//! - moves every counter far ahead, past anything that was given out since,
//! - keeps every exported version of a chain table as it is,
//! - takes every node offline and ends its registration,
//! - lets no chain serve until the disks themselves tell who is up to date.
//!
//! Every disk records the last chain version in which it took part, and
//! whether it has all writes up to there. Once all targets of a chain were
//! found, a complete one with the newest version seen anywhere becomes the
//! authority and the others synchronize. If no such target exists, or one is
//! lost, the chain waits for an operator to choose.
//!
//! The old managers must be gone for good, as two sets of managers could each
//! give out leases. A disk that joined a chain after the export and does not
//! appear again goes unnoticed, so export after every change of a chain.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use threefs_core::{
    ChainId, ChainTableVersion, ChainVersion, LocalTargetState as Local, NodeId,
    PublicTargetState as Public, Result, RoutingInfoVersion, TargetId,
};

use crate::routing::{exhausted, invalid, missing};
use crate::{ClusterState, JoinTarget, RoutingInfo};

/// More changes than any chain, table or configuration sees between two
/// exports, and still room for thousands of imports.
const JUMP: u32 = 1_000_000;
const ROUTING_JUMP: u64 = 1 << 32;
const FORMAT: u32 = 1;

/// What is known about the disks of a chain so far.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recovery {
    pub found: BTreeMap<TargetId, Found>,
    /// The latest version that any disk took part in, also one that the
    /// export does not know as a member.
    pub newest: ChainVersion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Found {
    /// Zero for a disk that never took part in the chain.
    pub version: ChainVersion,
    pub complete: bool,
}

/// Everything that the managers of a cluster know.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Export {
    format: u32,
    pub cluster: u64,
    pub routing: RoutingInfo,
    pub state: ClusterState,
}

fn ahead(version: u32) -> Result<u32> {
    version.checked_add(JUMP).ok_or_else(exhausted)
}

impl Export {
    pub(crate) fn new(cluster: u64, routing: RoutingInfo, state: ClusterState) -> Self {
        Self {
            format: FORMAT,
            cluster,
            routing,
            state,
        }
    }

    /// The state to continue with. `routing` and `state` belong to managers
    /// that are still empty, apart from nodes that already found them.
    pub(crate) fn resume(
        self,
        cluster: u64,
        routing: &RoutingInfo,
        state: &ClusterState,
    ) -> Result<(RoutingInfo, ClusterState)> {
        if self.format != FORMAT || self.cluster != cluster {
            return Err(invalid("export of another cluster or format"));
        }
        if !routing.chains.is_empty() || !routing.tables.is_empty() || !state.configs.is_empty() {
            return Err(invalid("only managers without chains can import"));
        }
        let Self {
            routing: mut next,
            state: mut shared,
            ..
        } = self;
        next.validate()?;
        let version = next.version.max(routing.version).get();
        next.version = RoutingInfoVersion(version.checked_add(ROUTING_JUMP).ok_or_else(exhausted)?);
        for node in next.nodes.values_mut() {
            node.online = false;
            // No process has this one, so all of them register again.
            node.incarnation = next.version.get();
        }
        for target in next.targets.values_mut() {
            target.local = Local::Offline;
            target.public = Public::Offline;
        }
        for (&id, chain) in &mut next.chains {
            chain.version = ChainVersion(ahead(chain.version.get())?);
            next.recovering.insert(id, Recovery::default());
        }
        for version in next.retired.values_mut() {
            *version = ChainVersion(ahead(version.get())?);
        }
        for table in next.tables.values_mut() {
            // Files of a version after the export now fail instead of using
            // the chains of a later one with the same number.
            table.previous.insert(table.version, table.chains.clone());
            table.version = ChainTableVersion(ahead(table.version.get())?);
        }
        for versions in shared.configs.values_mut() {
            if let Some((version, config)) = versions.pop_last() {
                versions.insert(version, config.clone());
                versions.insert(version + u64::from(JUMP), config);
            }
        }
        for (&id, group) in &state.groups {
            // Another service may already have recovered on its own.
            let known = shared.groups.entry(id).or_insert_with(|| group.clone());
            if known.epoch < group.epoch {
                *known = group.clone();
            }
        }
        next.validate()?;
        Ok((next, shared))
    }
}

impl RoutingInfo {
    /// Learn from the disks that a node found when it registered.
    pub(crate) fn recover(&mut self, node: NodeId, claims: &[JoinTarget]) -> Result<()> {
        if self.recovering.is_empty() {
            return Ok(());
        }
        for claim in claims {
            if let Some((chain, version)) = claim.adopted
                && let Some(recovery) = self.recovering.get_mut(&chain)
            {
                recovery.newest = recovery.newest.max(version);
            }
        }
        // The last registration of a node replaces what it said before.
        let mut concerned = Vec::new();
        for (id, target) in self
            .targets
            .iter()
            .filter(|(_, target)| target.node == node)
        {
            let Some(chain) = target.chain else { continue };
            let Some(recovery) = self.recovering.get_mut(&chain) else {
                continue;
            };
            recovery.found.remove(id);
            let claim = claims.iter().find(|claim| claim.id == *id);
            let Some(claim) = claim.filter(|_| target.fault.is_none()) else {
                continue;
            };
            let found = match claim.adopted {
                Some((known, version)) if known == chain => Found {
                    version,
                    complete: claim.complete,
                },
                None => Found {
                    version: ChainVersion(0),
                    complete: false,
                },
                // The disk of another chain holds nothing for this one.
                Some(_) => continue,
            };
            recovery.found.insert(*id, found);
            concerned.push(chain);
        }
        for chain in concerned {
            let Some(recovery) = self.recovering.get(&chain) else {
                continue;
            };
            let members = &self.chains.get(&chain).ok_or_else(missing)?.preferred;
            if !members.iter().all(|id| recovery.found.contains_key(id)) {
                continue;
            }
            // A chain that no disk ever took part in has no data.
            let unused = recovery.newest.get() == 0;
            let authority = members.iter().copied().find(|id| {
                let found = recovery.found[id];
                unused || (found.complete && found.version == recovery.newest)
            });
            if let Some(authority) = authority {
                self.appoint(chain, authority)?;
            }
        }
        Ok(())
    }

    /// An operator chose this target before all others were found.
    pub(crate) fn settle_for(&mut self, chain: ChainId, target: TargetId) -> Result<()> {
        let found = self
            .recovering
            .get(&chain)
            .ok_or_else(missing)?
            .found
            .get(&target);
        if !found.is_some_and(|found| found.complete || found.version.get() == 0) {
            return Err(invalid("this target was not found yet, or is incomplete"));
        }
        self.appoint(chain, target)
    }

    fn appoint(&mut self, chain: ChainId, target: TargetId) -> Result<()> {
        self.recovering.remove(&chain);
        self.targets.get_mut(&target).ok_or_else(missing)?.public = Public::LastSrv;
        self.reconcile(chain)
    }
}

#[cfg(test)]
mod tests {
    use threefs_core::ChainTableId;

    use super::*;
    use crate::{Command, Observation};

    const CHAIN: ChainId = ChainId(1);
    const TABLE: ChainTableId = ChainTableId(1);

    fn join(node: u32, adopted: Option<(u32, u32)>, complete: bool) -> Command {
        Command::Join {
            node: NodeId(node),
            addr: format!("host-{node}:1"),
            peer_addr: None,
            targets: vec![JoinTarget {
                id: TargetId(node.into()),
                disk: format!("disk {node}"),
                adopted: adopted.map(|(chain, version)| (ChainId(chain), ChainVersion(version))),
                complete,
            }],
            rolled_back: Vec::new(),
        }
    }

    fn exported() -> Result<Export> {
        let mut routing = RoutingInfo::default();
        for node in 1..=2 {
            routing.apply(join(node, None, false))?;
        }
        routing.apply(Command::SetChain {
            id: CHAIN,
            targets: vec![TargetId(1), TargetId(2)],
        })?;
        routing.apply(Command::SetTable {
            id: TABLE,
            chains: vec![CHAIN],
        })?;
        Ok(Export::new(7, routing, ClusterState::default()))
    }

    fn resumed() -> Result<RoutingInfo> {
        let (empty, state) = Default::default();
        Ok(exported()?.resume(7, &empty, &state)?.0)
    }

    #[test]
    fn the_most_recent_disk_takes_over_and_not_the_one_in_the_export() -> Result<()> {
        let mut r = resumed()?;
        let old = exported()?.routing;
        let (table, before) = (&r.tables[&TABLE], &old.tables[&TABLE]);
        assert_eq!(table.at(before.version), Some(&[CHAIN][..]));
        assert!(table.version.get() > before.version.get() + 1000);
        assert!(r.chains[&CHAIN].version.get() > old.chains[&CHAIN].version.get() + 1000);
        assert!(r.nodes.values().all(|node| !node.online));

        r.apply(join(1, Some((1, 3)), true))?;
        let report = |r: &RoutingInfo, node: u32| Command::Observe {
            node: NodeId(node),
            incarnation: r.nodes[&NodeId(node)].incarnation,
            reports: vec![Observation {
                target: TargetId(node.into()),
                chain: CHAIN,
                version: r.chains[&CHAIN].version,
                state: Local::Online,
            }],
        };
        let early = report(&r, 1);
        r.apply(early)?;
        assert_eq!(r.targets[&TargetId(1)].local, Local::Offline);
        r.apply(join(2, Some((1, 5)), true))?;
        assert!(r.recovering.is_empty());
        assert_eq!(r.targets[&TargetId(2)].public, Public::LastSrv);
        let late = report(&r, 1);
        r.apply(late)?;
        assert_eq!(r.targets[&TargetId(1)].public, Public::Waiting);
        let now = report(&r, 2);
        r.apply(now)?;
        assert_eq!(r.targets[&TargetId(2)].public, Public::Serving);
        assert_eq!(r.targets[&TargetId(1)].public, Public::Syncing);
        Ok(())
    }

    #[test]
    fn a_chain_waits_if_the_newest_data_is_not_there() -> Result<()> {
        let choose = |id| Command::AdoptStale {
            chain: CHAIN,
            target: TargetId(id),
        };
        // The newest disk was still synchronizing when it stopped.
        let mut r = resumed()?;
        r.apply(join(1, Some((1, 4)), true))?;
        r.apply(join(2, Some((1, 6)), false))?;
        assert!(r.recovering.contains_key(&CHAIN));
        assert!(r.apply(choose(2)).is_err());
        r.apply(choose(1))?;
        assert_eq!(r.targets[&TargetId(1)].public, Public::LastSrv);

        // A disk that joined the chain later than the export knows more.
        let mut r = resumed()?;
        r.apply(join(3, Some((1, 9)), true))?;
        r.apply(join(1, Some((1, 4)), true))?;
        r.apply(join(2, Some((1, 4)), true))?;
        assert_eq!(r.recovering[&CHAIN].newest, ChainVersion(9));
        let edit = Command::SetChain {
            id: CHAIN,
            targets: vec![TargetId(1)],
        };
        assert!(r.apply(edit).is_err());

        // A disk that comes back different no longer counts as found.
        let mut r = resumed()?;
        r.apply(join(1, Some((1, 4)), true))?;
        r.apply(join(1, Some((2, 4)), true))?;
        assert!(r.recovering[&CHAIN].found.is_empty());

        // Nothing was ever written to this chain.
        let mut r = resumed()?;
        r.apply(join(1, None, false))?;
        r.apply(join(2, None, false))?;
        assert!(r.recovering.is_empty());
        Ok(())
    }

    #[test]
    fn only_empty_managers_of_the_same_cluster_import() -> Result<()> {
        let (empty, state) = Default::default();
        assert!(exported()?.resume(8, &empty, &state).is_err());
        let used = exported()?.routing;
        assert!(exported()?.resume(7, &used, &state).is_err());
        // An import can be exported and imported again.
        let first = exported()?.resume(7, &empty, &state)?;
        let again = Export::new(7, first.0.clone(), first.1)
            .resume(7, &empty, &state)?
            .0;
        assert!(again.chains[&CHAIN].version > first.0.chains[&CHAIN].version);
        assert_eq!(again.tables[&TABLE].previous.len(), 2);
        Ok(())
    }
}
