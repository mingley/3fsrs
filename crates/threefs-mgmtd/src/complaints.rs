//! Storage servers that reach the managers but not each other.
//!
//! Every write of a chain passes through all of its members, so one broken
//! connection between two of them blocks it. Neither of the two can tell who
//! is at fault, and both keep their lease. So each complains with its
//! heartbeats, and the leader picks one target to leave.
//!
//! That is only a request. The target stops serving, reports itself offline
//! under the same chain version, and the chain goes on without it as after any
//! other failure. So nothing here can break a promise about leases, however
//! wrong the choice is. The table may be lost with the leader, too.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

use threefs_core::{ChainId, ChainVersion, NodeId, PublicTargetState, TargetId};
use threefs_proto::services::{LeaveChain, Unreachable};

use crate::RoutingInfo;

struct Entry {
    chain: ChainId,
    version: ChainVersion,
    since: u64,
    seen: u64,
}

#[derive(Default)]
struct Table {
    term: u64,
    /// By the complaining target and the one it cannot reach.
    entries: BTreeMap<(TargetId, TargetId), Entry>,
}

pub struct Complaints {
    /// Time for all members of a chain to complain before anyone has to go.
    settle: u64,
    table: Mutex<Table>,
}

impl Complaints {
    #[must_use]
    pub fn new(settle: Duration) -> Self {
        Self {
            settle: settle.as_micros() as u64,
            table: Mutex::default(),
        }
    }

    /// Replace the complaints of one node. Returns which of its targets have
    /// to leave their chain. The caller has checked that the node is alive and
    /// that this manager leads in `term`.
    pub fn hear(
        &self,
        (term, now): (u64, u64),
        routing: &RoutingInfo,
        node: NodeId,
        complaints: &[Unreachable],
    ) -> Vec<LeaveChain> {
        let mut table = self.table.lock().unwrap();
        if table.term != term {
            *table = Table {
                term,
                ..Table::default()
            };
        }
        if table.entries.is_empty() && complaints.is_empty() {
            return Vec::new();
        }
        let owner = |target: &TargetId| routing.targets.get(target).map(|info| info.node);
        let current = |chain: &ChainId| routing.chains.get(chain).map(|info| info.version);
        let repeated: BTreeSet<_> = complaints.iter().map(|c| (c.target, c.peer)).collect();
        table.entries.retain(|pair, entry| {
            (owner(&pair.0) != Some(node) || repeated.contains(pair))
                && current(&entry.chain) == Some(entry.version)
                && now.saturating_sub(entry.seen) <= 2 * self.settle
        });
        for complaint in complaints {
            let members = routing.chains.get(&complaint.chain).map(|c| &c.targets[..]);
            let member = |target| members.unwrap_or_default().contains(target);
            if owner(&complaint.target) != Some(node)
                || current(&complaint.chain) != Some(complaint.chain_version)
                || !member(&complaint.target)
                || !member(&complaint.peer)
                || complaint.target == complaint.peer
            {
                continue;
            }
            let pair = (complaint.target, complaint.peer);
            let entry = table.entries.entry(pair).or_insert(Entry {
                chain: complaint.chain,
                version: complaint.chain_version,
                since: now,
                seen: now,
            });
            entry.seen = now;
        }
        let chains: BTreeSet<_> = table.entries.values().map(|entry| entry.chain).collect();
        let mut orders = Vec::new();
        for chain in chains {
            let entries = || table.entries.iter().filter(|(_, e)| e.chain == chain);
            let ripe = |(_, e): (_, &Entry)| now.saturating_sub(e.since) >= self.settle;
            let pairs: Vec<_> = entries().map(|(pair, _)| *pair).collect();
            if entries().any(ripe)
                && let Some(target) = loser(routing, chain, &pairs)
                && owner(&target) == Some(node)
            {
                orders.push(LeaveChain {
                    target,
                    chain,
                    chain_version: routing.chains[&chain].version,
                });
            }
        }
        orders
    }
}

/// The member with the most broken connections. Among equals, first one that
/// does not serve yet, then the one that others complain about more, then the
/// later one in the chain. `None` if nobody would serve without it.
fn loser(
    routing: &RoutingInfo,
    chain: ChainId,
    pairs: &[(TargetId, TargetId)],
) -> Option<TargetId> {
    let state = |target: &TargetId| routing.targets[target].public;
    let active: Vec<_> = routing.chains[&chain]
        .targets
        .iter()
        .copied()
        .filter(|target| {
            matches!(
                state(target),
                PublicTargetState::Serving | PublicTargetState::Syncing
            )
        })
        .collect();
    let broken = |target: TargetId| {
        let peers = pairs.iter().filter_map(|&(from, to)| match target {
            _ if from == target => Some(to),
            _ if to == target => Some(from),
            _ => None,
        });
        let peers: BTreeSet<_> = peers.filter(|peer| active.contains(peer)).collect();
        peers.len()
    };
    let rank = |place: usize, target: TargetId| {
        let blamed = pairs.iter().filter(|pair| pair.1 == target).count();
        let syncing = state(&target) == PublicTargetState::Syncing;
        (broken(target), syncing, blamed, place)
    };
    let (place, &target) = active
        .iter()
        .enumerate()
        .max_by_key(|&(place, &target)| rank(place, target))?;
    let serves = |other: &TargetId| state(other) == PublicTargetState::Serving;
    let others = active.iter().filter(|&&other| other != target).any(serves);
    (rank(place, target).0 > 0 && others).then_some(target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Command;
    use threefs_core::LocalTargetState;

    const CHAIN: ChainId = ChainId(1);
    const SETTLE: u64 = 1000;

    fn routing(nodes: u32) -> RoutingInfo {
        let mut routing = RoutingInfo::default();
        for id in 1..=nodes {
            routing.apply(Command::Register(NodeId(id))).unwrap();
            let target = Command::AddTarget {
                id: TargetId(id.into()),
                node: NodeId(id),
            };
            routing.apply(target).unwrap();
        }
        let targets = (1..=nodes).map(|id| TargetId(id.into())).collect();
        routing
            .apply(Command::SetChain { id: CHAIN, targets })
            .unwrap();
        routing
    }

    fn table() -> Complaints {
        Complaints::new(Duration::from_micros(SETTLE))
    }

    /// Everyone reports at `now`. Returns who has to go.
    fn round(
        table: &Complaints,
        routing: &RoutingInfo,
        now: u64,
        broken: &[(u64, u64)],
    ) -> Vec<u64> {
        let version = routing.chains[&CHAIN].version;
        let mut out = Vec::new();
        for node in routing.nodes.keys() {
            let mine: Vec<_> = broken
                .iter()
                .filter(|(from, _)| *from == u64::from(node.get()))
                .map(|&(from, to)| Unreachable {
                    target: TargetId(from),
                    peer: TargetId(to),
                    chain: CHAIN,
                    chain_version: version,
                })
                .collect();
            let orders = table.hear((1, now), routing, *node, &mine);
            out.extend(orders.iter().map(|order| {
                assert_eq!((order.chain, order.chain_version), (CHAIN, version));
                order.target.get()
            }));
        }
        out
    }

    #[test]
    fn exactly_one_side_leaves_and_never_the_last() {
        let chosen = |nodes, broken: &[_]| {
            let (table, routing) = (table(), routing(nodes));
            assert_eq!(round(&table, &routing, 5000, broken), [0; 0], "too early");
            // Everyone who asks hears the same.
            let first = round(&table, &routing, 5000 + SETTLE, broken);
            assert_eq!(round(&table, &routing, 5001 + SETTLE, broken), first);
            first
        };
        assert_eq!(chosen(2, &[(1, 2), (2, 1)]), [2]);
        // Whoever nobody can reach goes, even if it does not complain.
        assert_eq!(chosen(3, &[(1, 2), (3, 2)]), [2]);
        assert_eq!(chosen(3, &[(1, 2), (1, 3)]), [1]);
        assert_eq!(chosen(3, &[(3, 1), (1, 3)]), [3]);
        assert_eq!(chosen(3, &[(3, 1)]), [1], "only one direction is broken");

        let mut single = routing(2);
        single.apply(Command::Timeout(NodeId(2))).unwrap();
        let late = table();
        for now in [0, SETTLE, SETTLE + 1] {
            assert_eq!(round(&late, &single, now, &[(1, 2), (2, 1)]), [0; 0]);
        }
    }

    #[test]
    fn complaints_end_with_silence_with_success_and_with_the_chain_version() {
        let table = table();
        let mut routing = routing(2);
        let broken = [(1, 2)];
        assert_eq!(round(&table, &routing, 0, &broken), [0; 0]);
        assert_eq!(round(&table, &routing, 500, &[]), [0; 0]);
        assert_eq!(round(&table, &routing, 1200, &broken), [0; 0]);
        assert_eq!(round(&table, &routing, 2200, &broken), [2]);
        routing.apply(Command::Rotate(CHAIN)).unwrap();
        assert_eq!(round(&table, &routing, 2300, &broken), [0; 0]);
        let head = routing.chains[&CHAIN].targets[0];
        assert_eq!(head, TargetId(2));
        // A new leader starts over.
        let old = Unreachable {
            target: TargetId(1),
            peer: TargetId(2),
            chain: CHAIN,
            chain_version: routing.chains[&CHAIN].version,
        };
        let hear = |term, now| table.hear((term, now), &routing, NodeId(2), &[]).len();
        table.hear((1, 3400), &routing, NodeId(1), &[old]);
        assert_eq!(hear(1, 3400), 1);
        assert_eq!(hear(2, 3400), 0);
    }

    #[test]
    fn a_replica_that_catches_up_leaves_first() {
        let mut routing = routing(2);
        routing.apply(Command::Timeout(NodeId(1))).unwrap();
        routing.apply(Command::Register(NodeId(1))).unwrap();
        let version = routing.chains[&CHAIN].version;
        let online = Command::Report {
            id: TargetId(1),
            chain: CHAIN,
            version,
            state: LocalTargetState::Online,
        };
        routing.apply(online).unwrap();
        assert_eq!(
            routing.targets[&TargetId(1)].public,
            PublicTargetState::Syncing
        );
        let table = table();
        for (now, orders) in [(0, vec![]), (SETTLE, vec![1])] {
            assert_eq!(round(&table, &routing, now, &[(1, 2)]), orders);
        }
    }
}
