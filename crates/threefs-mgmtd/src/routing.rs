//! Deterministic routing transitions. Heartbeat timestamps live in the lease
//! store so routine liveness updates do not invalidate cached snapshots.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ChainVersion, CrEcMappingId,
    LocalTargetState as Local, NodeId, PublicTargetState as Public, Result, RoutingInfoVersion,
    StatusCode, TargetId, ThreeFsError,
};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutingInfo {
    pub version: RoutingInfoVersion,
    pub nodes: BTreeMap<NodeId, Node>,
    pub targets: BTreeMap<TargetId, Target>,
    pub chains: BTreeMap<ChainId, Chain>,
    pub tables: BTreeMap<ChainTableId, ChainTable>,
    pub mappings: BTreeMap<CrEcMappingId, CrEcMappingInfo>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub online: bool,
    /// Where clients and peers reach this process. Unknown until it joins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub addr: Option<String>,
    /// Routing version at which this process joined. Fences its predecessors.
    #[serde(default)]
    pub incarnation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub node: NodeId,
    pub chain: Option<ChainId>,
    pub public: Public,
    pub local: Local,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Chain {
    pub version: ChainVersion,
    /// Serving replicas in replication order, followed by non-serving targets.
    pub targets: Vec<TargetId>,
    pub preferred: Vec<TargetId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainTable {
    pub version: ChainTableVersion,
    pub chains: Vec<ChainId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Codec {
    Cauchy,
    Vandermonde,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncodingArgs {
    pub k: u8,
    pub m: u8,
    pub word_size: u8,
    pub codec: Codec,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrEcMappingInfo {
    pub cr: ChainTableId,
    pub cr_version: ChainTableVersion,
    pub ec: ChainTableId,
    pub ec_version: ChainTableVersion,
    pub cr_group_size: u32,
    pub encoding: EncodingArgs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Observation {
    pub target: TargetId,
    pub chain: ChainId,
    pub version: ChainVersion,
    pub state: Local,
}

/// Longest node address in a routing table.
pub const MAX_ADDR_BYTES: usize = 255;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Register(NodeId),
    Heartbeat(NodeId),
    Timeout(NodeId),
    /// Start a new incarnation of a node and create its missing targets.
    Join {
        node: NodeId,
        addr: String,
        targets: Vec<TargetId>,
    },
    /// Bring a node back online and record what it reports about its targets,
    /// all in one revision. Stale or inapplicable reports have no effect.
    Observe {
        node: NodeId,
        incarnation: u64,
        reports: Vec<Observation>,
    },
    /// Take every listed node that is still online offline in one revision.
    Expire(Vec<NodeId>),
    AddTarget {
        id: TargetId,
        node: NodeId,
    },
    /// A delayed sync completion must match both chain identity and version.
    Report {
        id: TargetId,
        chain: ChainId,
        state: Local,
        version: ChainVersion,
    },
    /// Create a new empty-data chain or edit one while retaining an authority.
    SetChain {
        id: ChainId,
        targets: Vec<TargetId>,
    },
    /// Apply a full permutation, keeping non-serving replicas behind the tail.
    Prefer {
        id: ChainId,
        targets: Vec<TargetId>,
    },
    Rotate(ChainId),
    SetTable {
        id: ChainTableId,
        chains: Vec<ChainId>,
    },
    CreateMapping {
        id: CrEcMappingId,
        cr: ChainTableId,
        ec: ChainTableId,
        cr_group_size: u32,
        encoding: EncodingArgs,
    },
    DeleteMapping(CrEcMappingId),
}

fn invalid(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn missing() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotFound, "unknown routing object")
}

fn exhausted() -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, "routing counter exhausted")
}

fn permutation(a: &[TargetId], b: &[TargetId]) -> bool {
    let mut members: BTreeSet<_> = a.iter().collect();
    a.len() == b.len() && b.iter().all(|id| members.remove(id))
}

fn rank(state: Public) -> usize {
    match state {
        Public::Serving => 0,
        Public::LastSrv => 1,
        Public::Syncing => 2,
        Public::Waiting => 3,
        Public::Offline => 4,
    }
}

impl RoutingInfo {
    /// Publish exactly one new version after a complete, valid change. Invalid
    /// commands and counter overflows leave all indexes untouched.
    pub fn apply(&mut self, cmd: Command) -> Result<()> {
        if let Some(next) = self.updated(cmd)? {
            *self = next;
        }
        Ok(())
    }

    pub(crate) fn updated(&self, cmd: Command) -> Result<Option<Self>> {
        if let Command::Heartbeat(id) | Command::Register(id) = cmd
            && self.nodes.get(&id).is_some_and(|node| node.online)
        {
            return Ok(None);
        }
        if let Command::Expire(ids) = &cmd {
            let live: BTreeSet<_> = ids
                .iter()
                .copied()
                .filter(|id| self.nodes.get(id).is_some_and(|node| node.online))
                .collect();
            if live.is_empty() {
                return Ok(None);
            }
            return self.expire(&Vec::from_iter(live)).map(Some);
        }
        if let Command::Observe {
            node,
            incarnation,
            reports,
        } = &cmd
            && !self.observes(*node, *incarnation, reports)?
        {
            return Ok(None);
        }
        let mut next = self.clone();
        next.edit(cmd)?;
        if *self == next {
            return Ok(None);
        }
        next.version = RoutingInfoVersion(self.version.0.checked_add(1).ok_or_else(exhausted)?);
        for (id, chain) in &mut next.chains {
            if let Some(old) = self.chains.get(id)
                && (old != chain
                    || chain
                        .targets
                        .iter()
                        .any(|t| self.targets.get(t) != next.targets.get(t)))
            {
                chain.version = ChainVersion(old.version.0.checked_add(1).ok_or_else(exhausted)?);
            }
        }
        next.validate()?;
        Ok(Some(next))
    }

    /// Expire one tick in a single graph pass. Reconciling after *each*
    /// node instead would choose the final survivor by numeric node ID when
    /// a whole chain times out together. Keep the pre-tick serving order.
    pub(crate) fn expire(&self, expired: &[NodeId]) -> Result<Self> {
        let mut next = self.clone();
        let mut changes: BTreeMap<ChainId, BTreeSet<NodeId>> = BTreeMap::new();
        for id in expired {
            next.nodes.get_mut(id).ok_or_else(missing)?.online = false;
        }
        for t in next.targets.values_mut() {
            if next.nodes[&t.node].online || t.local == Local::Offline {
                continue;
            }
            t.local = Local::Offline;
            if let Some(chain) = t.chain {
                changes.entry(chain).or_default().insert(t.node);
            } else {
                t.public = Public::Offline;
            }
        }
        for (id, owners) in changes {
            next.reconcile(id)?;
            let delta = u32::try_from(owners.len()).map_err(|_| exhausted())?;
            let version = &mut next.chains.get_mut(&id).ok_or_else(missing)?.version.0;
            *version = version.checked_add(delta).ok_or_else(exhausted)?;
        }
        next.version.0 = self
            .version
            .0
            .checked_add(expired.len() as u64)
            .ok_or_else(exhausted)?;
        next.validate()?;
        Ok(next)
    }

    fn edit(&mut self, cmd: Command) -> Result<()> {
        match cmd {
            Command::Register(id) | Command::Heartbeat(id) => {
                if matches!(cmd, Command::Heartbeat(_)) && !self.nodes.contains_key(&id) {
                    return Err(missing());
                }
                self.set_online(id);
            }
            Command::Join {
                node: id,
                addr,
                targets,
            } => {
                if addr.is_empty() || addr.len() > MAX_ADDR_BYTES {
                    return Err(invalid("invalid node address"));
                }
                // An online node may still serve under its lease. A process that
                // took over the same address must have replaced it.
                if let Some(old) = self.nodes.get(&id)
                    && old.online
                    && old.addr.as_ref().is_some_and(|old| *old != addr)
                {
                    return Err(ThreeFsError::new(
                        StatusCode::Unavailable,
                        "node is still online at another address",
                    ));
                }
                self.set_online(id);
                let incarnation = self.version.0.checked_add(1).ok_or_else(exhausted)?;
                let node = self.nodes.get_mut(&id).ok_or_else(missing)?;
                node.addr = Some(addr);
                node.incarnation = incarnation;
                for target in targets {
                    let owned = self.targets.entry(target).or_insert(Target {
                        node: id,
                        chain: None,
                        local: Local::Online,
                        public: Public::Waiting,
                    });
                    if owned.node != id {
                        return Err(ThreeFsError::new(
                            StatusCode::AlreadyExists,
                            "target belongs to another node",
                        ));
                    }
                }
            }
            Command::Observe { node, reports, .. } => {
                self.set_online(node);
                // One chain may have several reports. All refer to the version
                // before this revision, so apply them before advancing it.
                for report in reports {
                    if self.changes(node, &report) {
                        self.targets
                            .get_mut(&report.target)
                            .ok_or_else(missing)?
                            .local = report.state;
                        self.reconcile(report.chain)?;
                    }
                }
            }
            Command::Expire(_) => unreachable!("handled as a whole-graph update"),
            Command::Timeout(id) => {
                self.nodes.get_mut(&id).ok_or_else(missing)?.online = false;
                let mut affected = BTreeSet::new();
                for target in self.targets.values_mut().filter(|t| t.node == id) {
                    target.local = Local::Offline;
                    if let Some(chain) = target.chain {
                        affected.insert(chain);
                    } else {
                        target.public = Public::Offline;
                    }
                }
                for chain in affected {
                    self.reconcile(chain)?;
                }
            }
            Command::AddTarget { id, node } => {
                if self.targets.contains_key(&id) {
                    return Err(ThreeFsError::new(
                        StatusCode::AlreadyExists,
                        "target already registered",
                    ));
                }
                if !self.nodes.get(&node).ok_or_else(missing)?.online {
                    return Err(invalid("target owner is offline"));
                }
                self.targets.insert(
                    id,
                    Target {
                        node,
                        chain: None,
                        local: Local::Online,
                        public: Public::Waiting,
                    },
                );
            }
            Command::Report {
                id,
                chain,
                state,
                version,
            } => {
                let target = self.targets.get_mut(&id).ok_or_else(missing)?;
                if target.chain != Some(chain)
                    || self.chains.get(&chain).ok_or_else(missing)?.version != version
                {
                    return Err(ThreeFsError::new(
                        StatusCode::VersionMismatch,
                        "stale target report",
                    ));
                }
                if state == Local::UpToDate
                    && !matches!(target.public, Public::Serving | Public::Syncing)
                {
                    return Err(invalid("target has not started synchronization"));
                }
                target.local = state;
                self.reconcile(chain)?;
            }
            Command::SetChain { id, targets } => self.set_chain(id, targets)?,
            Command::Prefer { id, targets } => {
                let chain = self.chains.get_mut(&id).ok_or_else(missing)?;
                if !permutation(&targets, &chain.targets) {
                    return Err(invalid("preferred order must list every member once"));
                }
                chain.preferred = targets.clone();
                chain.targets = targets;
                self.reconcile(id)?;
            }
            Command::Rotate(id) => {
                let chain = self.chains.get_mut(&id).ok_or_else(missing)?;
                let n = chain
                    .targets
                    .iter()
                    .take_while(|t| {
                        self.targets
                            .get(t)
                            .is_some_and(|t| t.public == Public::Serving)
                    })
                    .count();
                if n > 1 {
                    chain.targets[..n].rotate_left(1);
                }
            }
            Command::SetTable { id, chains } => {
                let table = self.tables.entry(id).or_insert_with(|| ChainTable {
                    version: ChainTableVersion(0),
                    chains: Vec::new(),
                });
                if table.chains != chains {
                    table.chains = chains;
                    table.version =
                        ChainTableVersion(table.version.0.checked_add(1).ok_or_else(exhausted)?);
                }
            }
            Command::CreateMapping {
                id,
                cr,
                ec,
                cr_group_size,
                encoding,
            } => {
                if self.mappings.contains_key(&id) {
                    return Err(ThreeFsError::new(
                        StatusCode::AlreadyExists,
                        "mapping is immutable",
                    ));
                }
                self.mappings.insert(
                    id,
                    CrEcMappingInfo {
                        cr,
                        ec,
                        cr_group_size,
                        encoding,
                        cr_version: self.tables.get(&cr).ok_or_else(missing)?.version,
                        ec_version: self.tables.get(&ec).ok_or_else(missing)?.version,
                    },
                );
            }
            Command::DeleteMapping(id) => {
                self.mappings.remove(&id).ok_or_else(missing)?;
            }
        }
        Ok(())
    }

    fn set_online(&mut self, id: NodeId) {
        let node = self.nodes.entry(id).or_default();
        if std::mem::replace(&mut node.online, true) {
            return;
        }
        // Assigned targets need a separate version-fenced report.
        for target in self
            .targets
            .values_mut()
            .filter(|t| t.node == id && t.chain.is_none())
        {
            target.local = Local::Online;
            target.public = Public::Waiting;
        }
    }

    /// Whether the report is current, permitted and says something new.
    fn changes(&self, node: NodeId, report: &Observation) -> bool {
        let Some(target) = self.targets.get(&report.target) else {
            return false;
        };
        target.node == node
            && target.chain == Some(report.chain)
            && target.local != report.state
            && self
                .chains
                .get(&report.chain)
                .is_some_and(|chain| chain.version == report.version)
            && (report.state != Local::UpToDate
                || matches!(target.public, Public::Serving | Public::Syncing))
    }

    /// Whether a heartbeat needs a durable revision. Fails for an unknown
    /// node or a superseded process.
    pub(crate) fn observes(
        &self,
        node: NodeId,
        incarnation: u64,
        reports: &[Observation],
    ) -> Result<bool> {
        let known = self.nodes.get(&node).ok_or_else(missing)?;
        if known.incarnation != incarnation {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "superseded node incarnation",
            ));
        }
        Ok(!known.online || reports.iter().any(|report| self.changes(node, report)))
    }

    fn set_chain(&mut self, id: ChainId, targets: Vec<TargetId>) -> Result<()> {
        let members: BTreeSet<_> = targets.iter().copied().collect();
        if targets.is_empty() || members.len() != targets.len() {
            return Err(invalid("empty chain or duplicate targets"));
        }
        let old = self.chains.get(&id);
        if let Some(chain) = old {
            for target in chain.targets.iter().filter(|t| !members.contains(t)) {
                let t = self.targets.get_mut(target).ok_or_else(missing)?;
                // A replica that may still serve could answer from the old
                // epoch while the new chain commits writes without it.
                if t.local != Local::Offline {
                    return Err(invalid("cannot remove a target that is not offline"));
                }
                t.chain = None;
                t.public = Public::Offline;
            }
        }
        for member in &targets {
            let target = self.targets.get_mut(member).ok_or_else(missing)?;
            if target.chain.is_some_and(|other| other != id) {
                return Err(invalid("target already assigned to another chain"));
            }
            if old.is_none() {
                if target.local != Local::Online {
                    return Err(invalid("new chain requires online targets"));
                }
                target.public = Public::Serving;
            }
            target.chain = Some(id);
        }
        self.chains.insert(
            id,
            Chain {
                version: old.map_or(ChainVersion(1), |chain| chain.version),
                preferred: targets.clone(),
                targets,
            },
        );
        self.reconcile(id)
    }

    /// A lost chain keeps one authority (the last serving head). Only that
    /// replica can restore service without a version-fenced sync completion.
    fn reconcile(&mut self, id: ChainId) -> Result<()> {
        let chain = self.chains.get_mut(&id).ok_or_else(missing)?;
        let mut witness = None;
        let mut serving = false;
        let mut syncing = None;
        for member in &chain.targets {
            let target = self.targets.get_mut(member).ok_or_else(missing)?;
            let authority = matches!(target.public, Public::Serving | Public::LastSrv);
            if authority {
                witness.get_or_insert(*member);
            }
            target.public = if target.local == Local::Offline {
                Public::Offline
            } else if authority || target.local == Local::UpToDate {
                serving = true;
                Public::Serving
            } else {
                if target.public == Public::Syncing {
                    syncing = Some(*member);
                }
                Public::Waiting
            };
        }
        if !serving {
            let last =
                witness.ok_or_else(|| invalid("cannot remove the last authoritative replica"))?;
            self.targets.get_mut(&last).ok_or_else(missing)?.public = Public::LastSrv;
        } else if let Some(next) = syncing.or_else(|| {
            chain
                .targets
                .iter()
                .copied()
                .find(|t| self.targets[t].public == Public::Waiting)
        }) {
            self.targets.get_mut(&next).ok_or_else(missing)?.public = Public::Syncing;
        }
        chain.targets.sort_by_key(|t| rank(self.targets[t].public));
        Ok(())
    }

    /// Verify both directions of membership and all durable references before
    /// accepting a snapshot from disk or a remote authority.
    pub fn validate(&self) -> Result<()> {
        if self.version.0 == 0 && !self.nodes.is_empty() {
            return Err(invalid("nonempty routing at version zero"));
        }
        let mut assigned = BTreeSet::new();
        for (id, chain) in &self.chains {
            if chain.version.0 == 0
                || u64::from(chain.version.0) > self.version.0
                || !permutation(&chain.targets, &chain.preferred)
            {
                return Err(invalid("invalid chain version or preferred order"));
            }
            let mut counts = [0usize; 5];
            let mut previous = 0;
            for member in &chain.targets {
                let t = self.targets.get(member).ok_or_else(missing)?;
                if t.chain != Some(*id) || !assigned.insert(*member) {
                    return Err(invalid("inconsistent chain membership"));
                }
                let rank = rank(t.public);
                counts[rank] += 1;
                if rank < previous {
                    return Err(invalid("invalid replication order"));
                }
                previous = rank;
            }
            let [serving, last, syncing, waiting, _] = counts;
            if last != usize::from(serving == 0)
                || syncing > 1
                || (serving == 0 && syncing > 0)
                || (serving > 0 && waiting > 0 && syncing == 0)
            {
                return Err(invalid("invalid chain authority or synchronization state"));
            }
        }
        for (id, t) in &self.targets {
            let node = self.nodes.get(&t.node).ok_or_else(missing)?;
            let valid = match t.public {
                Public::Serving => t.local != Local::Offline,
                Public::LastSrv | Public::Offline => t.local == Local::Offline,
                Public::Syncing | Public::Waiting => t.local == Local::Online,
            };
            if !valid
                || (!node.online && t.local != Local::Offline)
                || t.chain.is_some() != assigned.contains(id)
                || (t.chain.is_none() && !matches!(t.public, Public::Waiting | Public::Offline))
            {
                return Err(invalid("inconsistent target state or owner"));
            }
        }
        for table in self.tables.values() {
            let mut seen = BTreeSet::new();
            if table.version.0 == 0
                || u64::from(table.version.0) > self.version.0
                || table.chains.is_empty()
                || table
                    .chains
                    .iter()
                    .any(|id| !self.chains.contains_key(id) || !seen.insert(*id))
            {
                return Err(invalid("invalid chain table"));
            }
        }
        let mut mapped = BTreeSet::new();
        for mapping in self.mappings.values() {
            let cr = self.tables.get(&mapping.cr).ok_or_else(missing)?;
            let ec = self.tables.get(&mapping.ec).ok_or_else(missing)?;
            if cr.version != mapping.cr_version || ec.version != mapping.ec_version {
                return Err(invalid("mapping pins different table versions"));
            }
            let EncodingArgs {
                k, m, word_size, ..
            } = mapping.encoding;
            let fragments = usize::from(k) + usize::from(m);
            let width = mapping.cr_group_size as usize;
            if width == 0
                || k == 0
                || m == 0
                || word_size != 8
                || fragments > 255
                || !cr.chains.len().is_multiple_of(width)
                || !ec.chains.len().is_multiple_of(fragments)
                || cr.chains.len() / width != ec.chains.len() / fragments
                || ec
                    .chains
                    .iter()
                    .any(|id| self.chains[id].targets.len() != 1)
                || cr
                    .chains
                    .iter()
                    .chain(&ec.chains)
                    .any(|id| !mapped.insert(*id))
            {
                return Err(invalid("invalid or overlapping CR/EC groups"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Command::*;

    const CHAIN: ChainId = ChainId(1);
    const A: TargetId = TargetId(1);
    const B: TargetId = TargetId(2);
    const C: TargetId = TargetId(3);

    fn registered() -> RoutingInfo {
        let mut r = RoutingInfo::default();
        for (node, id) in [(NodeId(1), A), (NodeId(2), B), (NodeId(3), C)] {
            r.apply(Register(node)).unwrap();
            r.apply(AddTarget { id, node }).unwrap();
        }
        r
    }

    fn report(r: &mut RoutingInfo, id: TargetId, state: Local) -> Result<()> {
        r.apply(Report {
            id,
            state,
            chain: CHAIN,
            version: r.chains[&CHAIN].version,
        })
    }

    #[test]
    fn only_last_authority_can_restore_a_lost_chain() -> Result<()> {
        let mut r = registered();
        r.apply(SetChain {
            id: CHAIN,
            targets: vec![A, B, C],
        })?;
        for i in 1..=3 {
            r.apply(Timeout(NodeId(i)))?;
        }
        assert_eq!(r.targets[&C].public, Public::LastSrv);
        for i in 1..=3 {
            r.apply(Register(NodeId(i)))?;
        }
        report(&mut r, A, Local::Online)?;
        report(&mut r, B, Local::Online)?;
        assert_eq!(r.targets[&A].public, Public::Waiting);
        assert!(report(&mut r, A, Local::UpToDate).is_err());
        assert!(
            r.apply(SetChain {
                id: CHAIN,
                targets: vec![A, B]
            })
            .is_err()
        );
        report(&mut r, C, Local::Online)?;
        assert_eq!(r.targets[&C].public, Public::Serving);
        assert_eq!(r.targets[&A].public, Public::Syncing);
        assert_eq!(r.targets[&B].public, Public::Waiting);
        report(&mut r, A, Local::UpToDate)?;
        assert_eq!(r.targets[&B].public, Public::Syncing);
        report(&mut r, B, Local::UpToDate)?;
        assert_eq!(r.chains[&CHAIN].targets, [C, A, B]);
        r.validate()
    }

    #[test]
    fn all_membership_edits_are_fenced_and_atomic() -> Result<()> {
        let mut r = registered();
        r.apply(SetChain {
            id: CHAIN,
            targets: vec![A, B],
        })?;
        r.apply(Prefer {
            id: CHAIN,
            targets: vec![B, A],
        })?;
        assert_eq!(r.chains[&CHAIN].targets, [B, A]);
        let swap = SetChain {
            id: CHAIN,
            targets: vec![A, C],
        };
        assert!(r.apply(swap.clone()).is_err());
        report(&mut r, B, Local::Offline)?;
        r.apply(swap)?;
        assert_eq!(r.targets[&B].chain, None);
        assert_eq!(r.targets[&C].public, Public::Syncing);
        assert_eq!(r.chains[&CHAIN].version, ChainVersion(4));
        let before = r.clone();
        for cmd in [
            Report {
                id: C,
                chain: ChainId(7),
                version: ChainVersion(4),
                state: Local::UpToDate,
            },
            Report {
                id: C,
                chain: CHAIN,
                version: ChainVersion(2),
                state: Local::UpToDate,
            },
            Prefer {
                id: CHAIN,
                targets: vec![A, A],
            },
            SetChain {
                id: CHAIN,
                targets: vec![B, C],
            },
            SetChain {
                id: ChainId(2),
                targets: vec![C],
            },
        ] {
            assert!(r.apply(cmd).is_err());
            assert_eq!(r, before);
        }
        r.apply(Register(NodeId(1)))?;
        r.apply(Heartbeat(NodeId(2)))?;
        assert_eq!(r, before);
        r.targets.get_mut(&C).unwrap().chain = None;
        assert!(r.validate().is_err());
        Ok(())
    }

    #[test]
    fn overflow_never_partially_publishes_a_mutation() -> Result<()> {
        let mut r = registered();
        r.apply(SetChain {
            id: CHAIN,
            targets: vec![A, B],
        })?;
        r.version = RoutingInfoVersion(u32::MAX.into());
        r.chains.get_mut(&CHAIN).unwrap().version = ChainVersion(u32::MAX);
        let before = r.clone();
        assert_eq!(
            r.apply(Timeout(NodeId(1))).unwrap_err().code(),
            StatusCode::VersionMismatch
        );
        assert_eq!(r, before);
        r.version = RoutingInfoVersion(u64::MAX);
        assert!(r.apply(Register(NodeId(4))).is_err());
        assert!(!r.nodes.contains_key(&NodeId(4)));
        Ok(())
    }

    #[test]
    fn mappings_pin_versions_and_exclusive_fragment_groups() -> Result<()> {
        let mut r = registered();
        for i in 1..=3 {
            r.apply(SetChain {
                id: ChainId(i),
                targets: vec![TargetId(i.into())],
            })?;
        }
        let (cr, ec) = (ChainTableId(1), ChainTableId(2));
        r.apply(SetTable {
            id: cr,
            chains: vec![CHAIN],
        })?;
        r.apply(SetTable {
            id: ec,
            chains: vec![ChainId(2), ChainId(3)],
        })?;
        let create = |id, k| CreateMapping {
            id: CrEcMappingId(id),
            cr,
            ec,
            cr_group_size: 1,
            encoding: EncodingArgs {
                k,
                m: 1,
                word_size: 8,
                codec: Codec::Cauchy,
            },
        };
        for k in [0, 2, 255] {
            assert!(r.apply(create(7, k)).is_err());
        }
        r.apply(create(7, 1))?;
        let before = r.clone();
        assert!(r.apply(create(7, 1)).is_err());
        assert!(r.apply(create(8, 1)).is_err());
        let reorder = SetTable {
            id: ec,
            chains: vec![ChainId(3), ChainId(2)],
        };
        assert!(r.apply(reorder.clone()).is_err());
        assert_eq!(r, before);
        let recovered: RoutingInfo =
            serde_json::from_slice(&serde_json::to_vec(&r).unwrap()).unwrap();
        recovered.validate()?;
        assert_eq!(recovered, r);
        r.apply(DeleteMapping(CrEcMappingId(7)))?;
        r.apply(reorder)?;
        assert_eq!(r.tables[&ec].version, ChainTableVersion(2));
        Ok(())
    }

    #[test]
    fn joins_fence_predecessors_and_heartbeats_batch_reports() -> Result<()> {
        let node = NodeId(1);
        let join = |addr: &str, targets: &[TargetId]| Join {
            node,
            addr: addr.into(),
            targets: targets.to_vec(),
        };
        let mut r = RoutingInfo::default();
        assert!(r.apply(join("", &[A])).is_err());
        r.apply(join("a:1", &[A, B]))?;
        let first = r.nodes[&node].incarnation;
        assert_eq!(first, 1);
        for (id, target) in [(1, A), (2, B)] {
            r.apply(SetChain {
                id: ChainId(id),
                targets: vec![target],
            })?;
        }
        // A restart keeps the targets and only changes the incarnation.
        let chains = r.chains.clone();
        assert!(r.apply(join("a:2", &[A, B])).is_err());
        r.apply(join("a:1", &[A, B]))?;
        assert_eq!(r.chains, chains);
        let incarnation = r.nodes[&node].incarnation;
        assert_eq!(incarnation, r.version.get());
        let see = |incarnation, state, version| Observe {
            node,
            incarnation,
            reports: [(A, 1), (B, 2)]
                .map(|(target, chain)| Observation {
                    target,
                    chain: ChainId(chain),
                    version: ChainVersion(version),
                    state,
                })
                .to_vec(),
        };
        assert_eq!(
            r.apply(see(first, Local::Online, 1)).unwrap_err().code(),
            StatusCode::VersionMismatch
        );
        let before = r.clone();
        r.apply(see(incarnation, Local::Online, 1))?;
        assert_eq!(r, before);
        r.apply(Expire(vec![node, NodeId(9)]))?;
        assert_eq!(r.targets[&A].public, Public::LastSrv);
        let offline = r.clone();
        r.apply(Expire(vec![node]))?;
        assert_eq!(r, offline);
        // Old reports still bring the node online, but not its targets.
        r.apply(see(incarnation, Local::Online, 1))?;
        assert!(r.nodes[&node].online);
        assert_eq!(r.targets, offline.targets);
        let version = r.version.get();
        r.apply(see(incarnation, Local::Online, 2))?;
        assert_eq!(r.version.get(), version + 1);
        assert_eq!(r.targets[&A].public, Public::Serving);
        assert_eq!(r.targets[&B].public, Public::Serving);
        r.apply(Expire(vec![node]))?;
        r.apply(join("a:2", &[A, B]))?;
        let foreign = Join {
            node: NodeId(2),
            addr: "b:1".into(),
            targets: vec![C, A],
        };
        let before = r.clone();
        assert!(r.apply(foreign).is_err());
        assert_eq!(r, before);
        Ok(())
    }
}
