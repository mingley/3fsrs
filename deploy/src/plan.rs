//! Placement of targets on chains. Every command is applied to a copy of the
//! routing table first, by the same code that the managers run.

use std::collections::{BTreeMap, BTreeSet};

use threefs_core::{
    ChainId, ChainTableId, LocalTargetState, NodeId, Result, StatusCode, TargetId, ThreeFsError,
};
use threefs_mgmtd::{Command, RoutingInfo};

/// What a group of targets on different nodes becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    /// One chain of this many targets.
    Replicas(usize),
    /// This many chains of one target each.
    Fragments(usize),
}

impl Shape {
    fn width(self) -> usize {
        match self {
            Self::Replicas(width) | Self::Fragments(width) => width,
        }
    }
}

pub struct Planner {
    routing: RoutingInfo,
    spread: Option<String>,
    /// In how many groups two nodes are together, the smaller one first.
    pairs: BTreeMap<(NodeId, NodeId), usize>,
    commands: Vec<Command>,
    notes: Vec<String>,
}

fn pair(a: NodeId, b: NodeId) -> (NodeId, NodeId) {
    (a.min(b), a.max(b))
}

fn invalid(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

impl Planner {
    pub fn new(routing: RoutingInfo, spread: Option<String>) -> Self {
        let mut planner = Self {
            routing,
            spread,
            pairs: BTreeMap::new(),
            commands: Vec::new(),
            notes: Vec::new(),
        };
        let chains = planner.routing.chains.values();
        let groups: Vec<_> = chains.map(|chain| chain.targets.clone()).collect();
        for group in groups {
            planner.count(&group);
        }
        planner
    }

    pub fn commands(&self) -> &[Command] {
        &self.commands
    }

    /// What the plan could not do.
    pub fn notes(&self) -> &[String] {
        &self.notes
    }

    fn count(&mut self, group: &[TargetId]) {
        let nodes: Vec<_> = group.iter().map(|id| self.node(*id)).collect();
        for (index, a) in nodes.iter().enumerate() {
            for b in &nodes[index + 1..] {
                *self.pairs.entry(pair(*a, *b)).or_default() += 1;
            }
        }
    }

    fn send(&mut self, command: Command) -> Result<()> {
        self.routing.apply(command.clone()).map_err(|error| {
            let command = serde_json::to_string(&command).unwrap_or_default();
            ThreeFsError::new(
                error.code(),
                format!("the managers would refuse {command}: {error}"),
            )
        })?;
        self.commands.push(command);
        Ok(())
    }

    /// Only for targets in the routing table, which names a known node.
    fn node(&self, target: TargetId) -> NodeId {
        self.routing.targets[&target].node
    }

    fn place(&self, node: NodeId) -> Option<&String> {
        let tag = self.spread.as_ref()?;
        self.routing.nodes.get(&node)?.tags.get(tag)
    }

    /// Whether one event, such as a failed power supply, could take both.
    fn together(&self, a: NodeId, b: NodeId) -> bool {
        a == b
            || self
                .place(a)
                .is_some_and(|place| self.place(b) == Some(place))
    }

    fn shared(&self, a: NodeId, b: NodeId) -> usize {
        self.pairs.get(&pair(a, b)).copied().unwrap_or(0)
    }

    /// Targets that can join a chain, by node. Takes all if none are `wanted`.
    fn unused(&mut self, wanted: &[TargetId]) -> Result<BTreeMap<NodeId, Vec<TargetId>>> {
        let mut unused: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for id in wanted {
            let target = self.routing.targets.get(id);
            let target = target.ok_or_else(|| invalid(format!("unknown {id}")))?;
            if let Some(chain) = target.chain {
                return Err(invalid(format!("{id} already belongs to {chain}")));
            }
        }
        for (id, target) in &self.routing.targets {
            if target.chain.is_some() || !(wanted.is_empty() || wanted.contains(id)) {
                continue;
            }
            let usable = self
                .routing
                .nodes
                .get(&target.node)
                .is_some_and(|node| node.online)
                && target.local == LocalTargetState::Online
                && target.fault.is_none()
                && !target.disabled;
            if usable {
                unused.entry(target.node).or_default().push(*id);
            } else {
                self.notes
                    .push(format!("{id} is not ready and was left out"));
            }
        }
        // Used from the end, smallest number first.
        unused.values_mut().for_each(|targets| targets.reverse());
        Ok(unused)
    }

    /// The best node to complete a group: few common chains, then many unused
    /// targets.
    fn next(&self, group: &[NodeId], unused: &BTreeMap<NodeId, Vec<TargetId>>) -> Option<NodeId> {
        let fits = |node: &NodeId| !group.iter().any(|other| self.together(*node, *other));
        let nodes = unused.iter().filter(|(node, _)| fits(node));
        let best = nodes.min_by_key(|(node, targets)| {
            let shared: usize = group.iter().map(|other| self.shared(**node, *other)).sum();
            (shared, std::cmp::Reverse(targets.len()), **node)
        });
        best.map(|(node, _)| *node)
    }

    /// Create chains from unused targets and add them to the table.
    pub fn chains(&mut self, shape: Shape, table: ChainTableId, wanted: &[TargetId]) -> Result<()> {
        let mut unused = self.unused(wanted)?;
        let mut all = match self.routing.tables.get(&table) {
            Some(table) => table.chains.clone(),
            None => Vec::new(),
        };
        let before = all.len();
        let used = self
            .routing
            .chains
            .keys()
            .chain(self.routing.retired.keys());
        let mut last = used.max().map_or(0, |id| id.get());
        let mut heads: BTreeMap<NodeId, usize> = BTreeMap::new();
        loop {
            unused.retain(|_, targets| !targets.is_empty());
            // A node with many targets has to take part in many groups, so the
            // fullest one starts.
            let first = unused
                .iter()
                .max_by_key(|(node, targets)| (targets.len(), std::cmp::Reverse(**node)));
            let Some((&first, _)) = first else { break };
            let mut group = vec![first];
            while group.len() < shape.width()
                && let Some(node) = self.next(&group, &unused)
            {
                group.push(node);
            }
            if group.len() < shape.width() {
                break;
            }
            // The head does most of the work of a write.
            if let Shape::Replicas(_) = shape {
                group.sort_by_key(|node| heads.get(node).copied().unwrap_or(0));
                *heads.entry(group[0]).or_default() += 1;
            }
            let targets: Vec<_> = group
                .iter()
                .filter_map(|node| unused.get_mut(node).and_then(Vec::pop))
                .collect();
            self.count(&targets);
            let chains = match shape {
                Shape::Replicas(_) => vec![targets],
                Shape::Fragments(_) => targets.into_iter().map(|id| vec![id]).collect(),
            };
            for targets in chains {
                last = last
                    .checked_add(1)
                    .ok_or_else(|| invalid("no chain numbers are left"))?;
                let id = ChainId(last);
                self.send(Command::SetChain { id, targets })?;
                all.push(id);
            }
        }
        for id in unused.into_values().flatten() {
            self.notes.push(format!("{id} was left over"));
        }
        if all.len() == before {
            return Err(invalid(format!(
                "no {} unused targets are on different nodes",
                shape.width()
            )));
        }
        self.send(Command::SetTable {
            id: table,
            chains: all,
        })
    }

    /// Take targets, and whole nodes, out of the cluster.
    pub fn remove(&mut self, targets: &[TargetId], nodes: &[NodeId]) -> Result<()> {
        let mut gone: BTreeSet<_> = targets.iter().copied().collect();
        for node in nodes {
            if !self.routing.nodes.contains_key(node) {
                return Err(invalid(format!("unknown {node}")));
            }
            let all = self.routing.targets.iter();
            gone.extend(
                all.filter(|(_, target)| target.node == *node)
                    .map(|(id, _)| *id),
            );
        }
        let mut chains = BTreeSet::new();
        for id in &gone {
            let target = self.routing.targets.get(id);
            let target = target.ok_or_else(|| invalid(format!("unknown {id}")))?;
            if target.local != LocalTargetState::Offline {
                return Err(invalid(format!("{id} is not offline yet")));
            }
            chains.extend(target.chain);
        }
        for id in chains {
            let members = self.routing.chains[&id].preferred.iter();
            let targets: Vec<_> = members.filter(|id| !gone.contains(id)).copied().collect();
            if targets.is_empty() {
                return Err(invalid(format!("{id} would have no target left")));
            }
            self.send(Command::SetChain { id, targets })?;
        }
        for id in gone {
            self.send(Command::RemoveTarget(id))?;
        }
        for node in nodes {
            self.send(Command::RemoveNode(*node))?;
        }
        Ok(())
    }

    /// Bring chains that lost a target back to full length.
    pub fn refill(&mut self, wanted: &[TargetId]) -> Result<()> {
        let mut unused = self.unused(wanted)?;
        let mut short = BTreeMap::new();
        for table in self.routing.tables.values() {
            let length = |id: &ChainId| self.routing.chains[id].targets.len();
            let full = table.chains.iter().map(length).max().unwrap_or(0);
            for id in table.chains.iter().filter(|id| length(id) < full) {
                let missing = full - length(id);
                let most = short.entry(*id).or_insert(missing);
                *most = missing.max(*most);
            }
        }
        // Those with the fewest copies left first.
        let mut short: Vec<_> = short.into_iter().collect();
        short.sort_by_key(|(id, missing)| (std::cmp::Reverse(*missing), *id));
        for (id, missing) in short {
            let mut targets = self.routing.chains[&id].preferred.clone();
            let mut added = 0;
            while added < missing {
                let group: Vec<_> = targets.iter().map(|id| self.node(*id)).collect();
                let Some(node) = self.next(&group, &unused) else {
                    self.notes.push(format!("no unused target fits {id}"));
                    break;
                };
                let free = unused.get_mut(&node).and_then(Vec::pop);
                unused.retain(|_, targets| !targets.is_empty());
                for other in group {
                    *self.pairs.entry(pair(node, other)).or_default() += 1;
                }
                targets.extend(free);
                added += 1;
            }
            if added > 0 {
                self.send(Command::SetChain { id, targets })?;
            }
        }
        for id in unused.into_values().flatten() {
            self.notes.push(format!("{id} was not needed"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_mgmtd::JoinTarget;

    fn join(routing: &mut RoutingInfo, node: u32, count: u32) {
        let targets = (1..=count).map(|n| JoinTarget {
            id: TargetId((node * 100 + n).into()),
            disk: format!("{node}-{n}"),
            adopted: None,
            complete: false,
        });
        let join = Command::Join {
            node: NodeId(node),
            addr: format!("10.0.0.{node}:1"),
            peer_addr: None,
            targets: targets.collect(),
            rolled_back: Vec::new(),
        };
        routing.apply(join).unwrap();
    }

    fn cluster(nodes: u32, targets: u32) -> RoutingInfo {
        let mut routing = RoutingInfo::default();
        for node in 1..=nodes {
            join(&mut routing, node, targets);
        }
        routing
    }

    fn lengths(planner: &Planner) -> Vec<usize> {
        let chains = planner.routing.chains.values();
        chains.map(|chain| chain.targets.len()).collect()
    }

    #[test]
    fn new_chains_use_every_target_and_spread_the_neighbours() -> Result<()> {
        let mut planner = Planner::new(cluster(7, 6), None);
        planner.chains(Shape::Replicas(3), ChainTableId(1), &[])?;
        assert_eq!(lengths(&planner), [3; 14]);
        assert!(planner.notes().is_empty());
        // 14 chains have 42 pairs, and 7 nodes form 21.
        assert_eq!(planner.pairs.len(), 21);
        assert!(
            planner.pairs.values().all(|count| *count <= 3),
            "{:?}",
            planner.pairs
        );
        let mut heads = BTreeMap::new();
        for chain in planner.routing.chains.values() {
            *heads.entry(planner.node(chain.targets[0])).or_insert(0) += 1;
        }
        assert!(heads.values().all(|count| *count <= 3), "{heads:?}");

        // A cluster that grows keeps its chains.
        let mut routing = planner.routing;
        for node in 8..=10 {
            join(&mut routing, node, 6);
        }
        let mut planner = Planner::new(routing, None);
        planner.chains(Shape::Replicas(3), ChainTableId(1), &[])?;
        let table = &planner.routing.tables[&ChainTableId(1)];
        assert_eq!((table.version.0, table.chains.len()), (2, 20));
        assert_eq!(planner.commands().len(), 7);
        Ok(())
    }

    #[test]
    fn racks_hold_one_replica_each() -> Result<()> {
        let mut routing = cluster(6, 2);
        for node in 1..=6 {
            routing.apply(Command::TagNode {
                id: NodeId(node),
                set: [("rack".into(), (node % 3).to_string())].into(),
                remove: Vec::new(),
            })?;
        }
        let mut planner = Planner::new(routing.clone(), Some("rack".into()));
        planner.chains(Shape::Replicas(3), ChainTableId(1), &[])?;
        assert_eq!(lengths(&planner), [3; 4]);
        for chain in planner.routing.chains.values() {
            let racks: BTreeSet<_> = chain
                .targets
                .iter()
                .map(|id| planner.node(*id).get() % 3)
                .collect();
            assert_eq!(racks.len(), 3);
        }
        let mut planner = Planner::new(routing, Some("rack".into()));
        let four = planner.chains(Shape::Replicas(4), ChainTableId(1), &[]);
        assert!(four.is_err());
        assert!(planner.commands().is_empty());
        Ok(())
    }

    #[test]
    fn fragments_of_a_group_are_on_different_nodes() -> Result<()> {
        let mut planner = Planner::new(cluster(6, 3), None);
        let first: Vec<_> = (1..=6).map(|node| TargetId(node * 100 + 1)).collect();
        planner.chains(Shape::Replicas(3), ChainTableId(1), &first)?;
        planner.chains(Shape::Fragments(6), ChainTableId(2), &[])?;
        let table = planner.routing.tables[&ChainTableId(2)].chains.clone();
        assert_eq!(table.len(), 12);
        for group in table.chunks(6) {
            let nodes: BTreeSet<_> = group
                .iter()
                .map(|id| planner.node(planner.routing.chains[id].targets[0]))
                .collect();
            assert_eq!(nodes.len(), 6);
        }
        Ok(())
    }

    #[test]
    fn a_lost_node_is_removed_and_its_chains_are_filled_again() -> Result<()> {
        let mut planner = Planner::new(cluster(4, 3), None);
        planner.chains(Shape::Replicas(3), ChainTableId(1), &[])?;
        let mut routing = planner.routing;
        let mut early = Planner::new(routing.clone(), None);
        assert!(early.remove(&[], &[NodeId(2)]).is_err());
        assert!(early.commands().is_empty());

        routing.apply(Command::Timeout(NodeId(2)))?;
        let mut planner = Planner::new(routing, None);
        planner.remove(&[], &[NodeId(2)])?;
        let mut left = lengths(&planner);
        left.sort_unstable();
        assert_eq!(left, [2, 2, 2, 3]);
        assert!(!planner.routing.nodes.contains_key(&NodeId(2)));

        let mut routing = planner.routing;
        join(&mut routing, 5, 2);
        let mut planner = Planner::new(routing, None);
        planner.refill(&[])?;
        assert_eq!(lengths(&planner).iter().sum::<usize>(), 11);
        assert_eq!(planner.notes().len(), 1);
        let mut routing = planner.routing;
        join(&mut routing, 6, 2);
        let mut planner = Planner::new(routing, None);
        planner.refill(&[])?;
        assert_eq!(lengths(&planner), [3; 4]);
        assert_eq!(planner.notes(), ["TargetId(602) was not needed"]);
        Ok(())
    }
}
