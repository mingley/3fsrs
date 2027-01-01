//! Deterministic routing transitions. Heartbeat timestamps live in the lease
//! store so routine liveness updates do not invalidate cached snapshots.

use std::collections::{BTreeMap, BTreeSet};

use crate::Recovery;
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
    /// Last versions of deleted chains. A new chain with the same ID goes on
    /// from there, because disks and clients may still know the old one.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub retired: BTreeMap<ChainId, ChainVersion>,
    /// Chains from an export that nobody may use yet. See `recovery.rs`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub recovering: BTreeMap<ChainId, Recovery>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    pub online: bool,
    /// Where clients and peers reach this process. Unknown until it joins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub addr: Option<String>,
    /// A second address, if other storage nodes should use a separate one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_addr: Option<String>,
    /// Routing version at which this process joined. Fences its predecessors.
    #[serde(default)]
    pub incarnation: u64,
    /// It gets no more leases, so it goes offline once its last one ended.
    #[serde(default, skip_serializing_if = "is_false")]
    pub disabled: bool,
    #[serde(default, skip_serializing_if = "Tags::is_empty")]
    pub tags: Tags,
}

/// Labels that administrators attach, such as a rack or a tenant.
pub type Tags = BTreeMap<String, String>;

pub const MAX_TAGS: usize = 64;
pub const MAX_TAG_BYTES: usize = 1024;

fn is_false(value: &bool) -> bool {
    !value
}

fn is_zero(version: &RoutingInfoVersion) -> bool {
    version.0 == 0
}

pub(crate) fn check_tags(tags: &Tags) -> Result<()> {
    if tags.len() > MAX_TAGS
        || tags
            .iter()
            .any(|(key, value)| key.is_empty() || key.len() + value.len() > MAX_TAG_BYTES)
    {
        return Err(invalid("invalid tags"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    pub node: NodeId,
    pub chain: Option<ChainId>,
    pub public: Public,
    pub local: Local,
    /// Its node must stop serving it and report it offline. Until enabled
    /// again, no other report about it has an effect.
    #[serde(default, skip_serializing_if = "is_false")]
    pub disabled: bool,
    /// The routing version in which it was last enabled after that. Tells its
    /// node that an operator wants it back, even if the node never saw it
    /// disabled. Zero if that has not happened.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub enabled: RoutingInfoVersion,
    /// Identifies the disk that first registered this target.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub disk: String,
    /// Why the managers refuse what this target's node found on its disks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fault: Option<Fault>,
}

/// Found at registration. The target stays offline until a later registration
/// is in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fault {
    /// The node did not find this target at all.
    Missing,
    /// Another disk is in its place. To accept it, take the target out of its
    /// chain, remove it, and register again.
    OtherDisk,
    /// The disk lost a chain version that it had confirmed.
    RolledBack,
}

/// What a storage process finds on its disks when it starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinTarget {
    pub id: TargetId,
    /// Stored on the disk itself, created once with the target.
    pub disk: String,
    /// The chain and the version that the disk last adopted, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adopted: Option<(ChainId, ChainVersion)>,
    /// It holds every write that was acknowledged up to that version.
    #[serde(default)]
    pub complete: bool,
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
    /// Every earlier version. Files keep the one that they were created with,
    /// so neither these nor a whole table can ever be removed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub previous: BTreeMap<ChainTableVersion, Vec<ChainId>>,
}

impl ChainTable {
    /// The chains of the current or an earlier version.
    #[must_use]
    pub fn at(&self, version: ChainTableVersion) -> Option<&[ChainId]> {
        if version == self.version {
            return Some(&self.chains);
        }
        self.previous.get(&version).map(Vec::as_slice)
    }

    fn versions(&self) -> impl Iterator<Item = &Vec<ChainId>> {
        self.previous.values().chain([&self.chains])
    }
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
pub const MAX_DISK_BYTES: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Register(NodeId),
    Heartbeat(NodeId),
    Timeout(NodeId),
    /// Start a new incarnation of a node and create its missing targets. A
    /// target on another disk than before goes offline, as does one that is
    /// listed in `rolled_back` or not at all.
    Join {
        node: NodeId,
        addr: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        peer_addr: Option<String>,
        targets: Vec<JoinTarget>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        rolled_back: Vec<TargetId>,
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
    /// Admit a node before its first registration.
    AddNode(NodeId),
    /// Stop granting leases to a node. It leaves its chains when the last
    /// one ends.
    DisableNode(NodeId),
    EnableNode(NodeId),
    /// Forget an offline node without targets.
    RemoveNode(NodeId),
    TagNode {
        id: NodeId,
        #[serde(default)]
        set: Tags,
        #[serde(default)]
        remove: Vec<String>,
    },
    DisableTarget(TargetId),
    EnableTarget(TargetId),
    /// Forget a target that belongs to no chain.
    RemoveTarget(TargetId),
    /// Delete a chain that no version of any table uses. All of its targets
    /// must be offline.
    RemoveChain(ChainId),
    /// Give up on the last serving replica of a lost chain and restore
    /// service from another, or from a rolled back disk. Writes that only the
    /// former had are lost.
    /// In a chain that waits for its disks after an import, choose one of
    /// those that were found.
    AdoptStale {
        chain: ChainId,
        target: TargetId,
    },
}

pub(crate) fn invalid(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

pub(crate) fn missing() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotFound, "unknown routing object")
}

fn disabled() -> ThreeFsError {
    ThreeFsError::new(StatusCode::PermissionDenied, "node is disabled")
}

pub(crate) fn exhausted() -> ThreeFsError {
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

impl Command {
    /// Refuses unknown fields, which could be misspelled or from a later build.
    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        crate::replica::strict(bytes).map_err(|error| {
            let message = format!("invalid management command: {error}");
            ThreeFsError::new(StatusCode::InvalidArgument, message)
        })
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
                peer_addr,
                targets,
                rolled_back,
            } => {
                if [Some(&addr), peer_addr.as_ref()]
                    .into_iter()
                    .flatten()
                    .any(|addr| addr.is_empty() || addr.len() > MAX_ADDR_BYTES)
                {
                    return Err(invalid("invalid node address"));
                }
                // An online node may still serve under its lease. A process that
                // took over the same address must have replaced it.
                if let Some(old) = self.nodes.get(&id)
                    && old.disabled
                {
                    return Err(disabled());
                }
                if let Some(old) = self.nodes.get(&id)
                    && old.online
                    && old.addr.as_ref().is_some_and(|old| *old != addr)
                {
                    return Err(ThreeFsError::new(
                        StatusCode::Unavailable,
                        "node is still online at another address",
                    ));
                }
                let was_online = self.nodes.get(&id).is_some_and(|node| node.online);
                self.set_online(id);
                let incarnation = self.version.0.checked_add(1).ok_or_else(exhausted)?;
                let node = self.nodes.get_mut(&id).ok_or_else(missing)?;
                node.addr = Some(addr);
                node.peer_addr = peer_addr;
                node.incarnation = incarnation;
                let mut found = BTreeMap::new();
                let claims = targets.clone();
                for JoinTarget {
                    id: target, disk, ..
                } in targets
                {
                    if disk.is_empty() || disk.len() > MAX_DISK_BYTES {
                        return Err(invalid("invalid disk ID"));
                    }
                    let owned = self.targets.entry(target).or_insert_with(|| Target {
                        node: id,
                        chain: None,
                        local: Local::Online,
                        public: Public::Waiting,
                        disabled: false,
                        enabled: Default::default(),
                        disk: disk.clone(),
                        fault: None,
                    });
                    if owned.node != id {
                        return Err(ThreeFsError::new(
                            StatusCode::AlreadyExists,
                            "target belongs to another node",
                        ));
                    }
                    // Registered by hand, without a disk.
                    if owned.disk.is_empty() {
                        owned.disk.clone_from(&disk);
                    }
                    let fault = if owned.disk != disk {
                        Some(Fault::OtherDisk)
                    } else if rolled_back.contains(&target) {
                        Some(Fault::RolledBack)
                    } else {
                        None
                    };
                    found.insert(target, fault);
                }
                let mut affected = BTreeSet::new();
                for (target_id, target) in self
                    .targets
                    .iter_mut()
                    .filter(|(_, target)| target.node == id)
                {
                    target.fault = found
                        .get(target_id)
                        .copied()
                        .unwrap_or(Some(Fault::Missing));
                    if target.fault.is_none() || target.local == Local::Offline {
                        continue;
                    }
                    if was_online {
                        // Its previous process may still serve this target.
                        // It can even be the same one, if this is a delayed
                        // copy of its registration.
                        return Err(ThreeFsError::new(
                            StatusCode::Unavailable,
                            "a target changed while its node is still online",
                        ));
                    }
                    target.local = Local::Offline;
                    match target.chain {
                        Some(chain) => _ = affected.insert(chain),
                        None => target.public = Public::Offline,
                    }
                }
                for chain in affected {
                    self.reconcile(chain)?;
                }
                self.recover(id, &claims)?;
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
                        disabled: false,
                        enabled: Default::default(),
                        disk: String::new(),
                        fault: None,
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
                    previous: BTreeMap::new(),
                });
                if table.chains != chains {
                    let mut mappings = self.mappings.values();
                    if mappings.any(|mapping| mapping.cr == id || mapping.ec == id) {
                        return Err(invalid("a mapping uses this table"));
                    }
                    let old = std::mem::replace(&mut table.chains, chains);
                    if table.version.0 != 0 {
                        table.previous.insert(table.version, old);
                    }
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
            Command::AddNode(id) => {
                self.nodes.entry(id).or_default();
            }
            Command::DisableNode(id) => {
                self.nodes.get_mut(&id).ok_or_else(missing)?.disabled = true;
            }
            Command::EnableNode(id) => {
                self.nodes.get_mut(&id).ok_or_else(missing)?.disabled = false;
            }
            Command::RemoveNode(id) => {
                if self.nodes.get(&id).ok_or_else(missing)?.online {
                    return Err(invalid("cannot remove an online node"));
                }
                if self.targets.values().any(|target| target.node == id) {
                    return Err(invalid("remove the targets of this node first"));
                }
                self.nodes.remove(&id);
            }
            Command::TagNode { id, set, remove } => {
                let tags = &mut self.nodes.get_mut(&id).ok_or_else(missing)?.tags;
                tags.retain(|key, _| !remove.contains(key));
                tags.extend(set);
                check_tags(tags)?;
            }
            Command::DisableTarget(id) => {
                self.targets.get_mut(&id).ok_or_else(missing)?.disabled = true;
            }
            Command::EnableTarget(id) => {
                let next = self.version.0.checked_add(1).ok_or_else(exhausted)?;
                let target = self.targets.get_mut(&id).ok_or_else(missing)?;
                // A repeated command must not count as another request.
                if std::mem::take(&mut target.disabled) {
                    target.enabled = RoutingInfoVersion(next);
                }
            }
            Command::RemoveTarget(id) => {
                if self.targets.get(&id).ok_or_else(missing)?.chain.is_some() {
                    return Err(invalid("remove the target from its chain first"));
                }
                self.targets.remove(&id);
            }
            Command::RemoveChain(id) => {
                let mut versions = self.tables.values().flat_map(ChainTable::versions);
                if versions.any(|chains| chains.contains(&id)) {
                    return Err(invalid("a version of a chain table uses this chain"));
                }
                let chain = self.chains.remove(&id).ok_or_else(missing)?;
                for target in chain.targets {
                    let target = self.targets.get_mut(&target).ok_or_else(missing)?;
                    // As in `set_chain`, it may still serve otherwise.
                    if target.local != Local::Offline {
                        return Err(invalid("every target of the chain must be offline"));
                    }
                    target.chain = None;
                    target.public = Public::Offline;
                }
                self.recovering.remove(&id);
                self.retired.insert(id, chain.version);
            }
            Command::AdoptStale { chain, target } => {
                if self.recovering.contains_key(&chain) {
                    return self.settle_for(chain, target);
                }
                let members = &self.chains.get(&chain).ok_or_else(missing)?.targets;
                if !members.contains(&target) {
                    return Err(invalid("target is not part of this chain"));
                }
                let last = members
                    .iter()
                    .copied()
                    .find(|id| self.targets[id].public == Public::LastSrv)
                    .ok_or_else(|| invalid("the chain still has a serving target"))?;
                self.targets.get_mut(&last).ok_or_else(missing)?.public = Public::Offline;
                let chosen = self.targets.get_mut(&target).ok_or_else(missing)?;
                match chosen.fault {
                    None => {}
                    Some(Fault::RolledBack) => chosen.fault = None,
                    Some(_) => return Err(invalid("the target has no usable disk")),
                }
                chosen.public = Public::LastSrv;
                self.reconcile(chain)?;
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
            .filter(|t| t.node == id && t.chain.is_none() && t.fault.is_none())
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
            && !self.recovering.contains_key(&report.chain)
            && ((!target.disabled && target.fault.is_none()) || report.state == Local::Offline)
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
        if known.disabled {
            return Err(disabled());
        }
        Ok(!known.online || reports.iter().any(|report| self.changes(node, report)))
    }

    fn set_chain(&mut self, id: ChainId, targets: Vec<TargetId>) -> Result<()> {
        let members: BTreeSet<_> = targets.iter().copied().collect();
        if targets.is_empty() || members.len() != targets.len() {
            return Err(invalid("empty chain or duplicate targets"));
        }
        let first = match self.retired.remove(&id) {
            Some(last) => last.0.checked_add(1).ok_or_else(exhausted)?,
            None => 1,
        };
        if self.recovering.contains_key(&id) {
            return Err(invalid("the chain still waits for its disks"));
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
        let mut nodes = BTreeSet::new();
        for member in &targets {
            let target = self.targets.get_mut(member).ok_or_else(missing)?;
            // Replicas on one node would be lost together.
            if !nodes.insert(target.node) {
                return Err(invalid("two targets of a chain are on one node"));
            }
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
                version: old.map_or(ChainVersion(first), |chain| chain.version),
                preferred: targets.clone(),
                targets,
            },
        );
        self.reconcile(id)
    }

    /// A lost chain keeps one authority (the last serving head). Only that
    /// replica can restore service without a version-fenced sync completion.
    pub(crate) fn reconcile(&mut self, id: ChainId) -> Result<()> {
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
            if self.retired.contains_key(id)
                || chain.version.0 == 0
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
            if self.recovering.contains_key(id) {
                if serving + last + syncing + waiting > 0 {
                    return Err(invalid("a chain without a known authority is in use"));
                }
                continue;
            }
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
            let usable = |chains: &Vec<ChainId>| {
                let mut seen = BTreeSet::new();
                !chains.is_empty()
                    && chains
                        .iter()
                        .all(|id| self.chains.contains_key(id) && seen.insert(*id))
            };
            let mut previous = table.previous.keys();
            if table.version.0 == 0
                || u64::from(table.version.0) > self.version.0
                || previous.any(|version| version.0 == 0 || *version >= table.version)
                || !table.versions().all(usable)
            {
                return Err(invalid("invalid chain table"));
            }
        }
        if self
            .recovering
            .keys()
            .any(|id| !self.chains.contains_key(id))
        {
            return Err(invalid("recovery of an unknown chain"));
        }
        let mut mapped = BTreeSet::new();
        for mapping in self.mappings.values() {
            let cr = self.tables.get(&mapping.cr).ok_or_else(missing)?;
            let ec = self.tables.get(&mapping.ec).ok_or_else(missing)?;
            let (Some(cr), Some(ec)) = (cr.at(mapping.cr_version), ec.at(mapping.ec_version))
            else {
                return Err(invalid("mapping pins unknown table versions"));
            };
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
                || !cr.len().is_multiple_of(width)
                || !ec.len().is_multiple_of(fragments)
                || cr.len() / width != ec.len() / fragments
                || ec.iter().any(|id| self.chains[id].targets.len() != 1)
                || cr.iter().chain(ec).any(|id| !mapped.insert(*id))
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
        let found = |targets: &[TargetId]| {
            let target = |&id| JoinTarget {
                id,
                disk: "d".into(),
                adopted: None,
                complete: false,
            };
            targets.iter().map(target).collect()
        };
        let join = |addr: &str, targets: &[TargetId]| Join {
            node,
            addr: addr.into(),
            peer_addr: None,
            targets: found(targets),
            rolled_back: Vec::new(),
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
            peer_addr: None,
            targets: found(&[C, A]),
            rolled_back: Vec::new(),
        };
        let before = r.clone();
        assert!(r.apply(foreign).is_err());
        assert_eq!(r, before);

        // Losing a disk never takes a target away from a process that may
        // still serve it.
        let incarnation = r.nodes[&node].incarnation;
        let version = r.chains[&ChainId(1)].version.get();
        r.apply(see(incarnation, Local::Online, version))?;
        assert_eq!(r.targets[&A].local, Local::Online);
        let refused = r.apply(join("a:2", &[B])).unwrap_err();
        assert_eq!(refused.code(), StatusCode::Unavailable);
        r.apply(Expire(vec![node]))?;
        r.apply(join("a:2", &[B]))?;
        assert_eq!(r.targets[&A].fault, Some(Fault::Missing));
        assert_eq!(r.targets[&B].fault, None);
        let incarnation = r.nodes[&node].incarnation;
        let version = r.chains[&ChainId(1)].version.get();
        r.apply(see(incarnation, Local::Online, version))?;
        assert_eq!(r.targets[&A].local, Local::Offline);
        Ok(())
    }

    #[test]
    fn disabled_nodes_and_targets_leave_and_can_be_removed() -> Result<()> {
        let mut r = registered();
        r.apply(SetChain {
            id: CHAIN,
            targets: vec![A, B],
        })?;
        let see = |r: &RoutingInfo, node, target, state| Observe {
            node,
            incarnation: 0,
            reports: vec![Observation {
                target,
                chain: CHAIN,
                version: r.chains[&CHAIN].version,
                state,
            }],
        };
        // Disabling changes nothing about service before the lease ends.
        let chain = r.chains[&CHAIN].clone();
        r.apply(DisableNode(NodeId(1)))?;
        assert!(r.nodes[&NodeId(1)].online && r.chains[&CHAIN] == chain);
        let beat = see(&r, NodeId(1), A, Local::UpToDate);
        assert_eq!(
            r.apply(beat).unwrap_err().code(),
            StatusCode::PermissionDenied
        );
        assert!(r.apply(RemoveNode(NodeId(1))).is_err());
        r.apply(Expire(vec![NodeId(1)]))?;
        assert_eq!(r.chains[&CHAIN].targets, [B, A]);
        assert!(
            r.apply(RemoveNode(NodeId(1))).is_err(),
            "still has a target"
        );
        assert!(r.apply(RemoveTarget(A)).is_err(), "still in a chain");
        r.apply(SetChain {
            id: CHAIN,
            targets: vec![B, C],
        })?;
        r.apply(RemoveTarget(A))?;
        r.apply(RemoveNode(NodeId(1)))?;
        assert!(!r.nodes.contains_key(&NodeId(1)));

        // A disabled target can only be reported offline.
        report(&mut r, C, Local::UpToDate)?;
        r.apply(DisableTarget(C))?;
        let offline = see(&r, NodeId(3), C, Local::Offline);
        r.apply(offline)?;
        let online = see(&r, NodeId(3), C, Local::Online);
        r.apply(online.clone())?;
        assert_eq!(r.targets[&C].public, Public::Offline);
        r.apply(EnableTarget(C))?;
        assert_eq!(r.targets[&C].enabled, r.version);
        let enabled = r.clone();
        r.apply(EnableTarget(C))?;
        assert_eq!(r, enabled, "a repetition is not another request");
        r.apply(see(&r, NodeId(3), C, Local::Online))?;
        assert_eq!(r.targets[&C].public, Public::Syncing);

        r.apply(TagNode {
            id: NodeId(2),
            set: [("rack".into(), "7".into()), ("x".into(), "1".into())].into(),
            remove: vec![],
        })?;
        r.apply(TagNode {
            id: NodeId(2),
            set: Tags::new(),
            remove: vec!["x".into()],
        })?;
        assert_eq!(r.nodes[&NodeId(2)].tags.len(), 1);
        Ok(())
    }

    #[test]
    fn a_lost_chain_can_adopt_an_older_copy_on_request_only() -> Result<()> {
        let mut r = registered();
        r.apply(SetChain {
            id: CHAIN,
            targets: vec![A, B],
        })?;
        let adopt = AdoptStale {
            chain: CHAIN,
            target: A,
        };
        assert!(r.apply(adopt.clone()).is_err());
        r.apply(Timeout(NodeId(1)))?;
        assert!(r.apply(adopt.clone()).is_err());
        r.apply(Timeout(NodeId(2)))?;
        r.apply(Register(NodeId(1)))?;
        report(&mut r, A, Local::Online)?;
        assert_eq!(r.targets[&A].public, Public::Waiting);
        r.apply(adopt)?;
        assert_eq!(r.targets[&A].public, Public::Serving);
        // The former authority has to synchronize when it returns.
        r.apply(Register(NodeId(2)))?;
        report(&mut r, B, Local::Online)?;
        assert_eq!(r.targets[&B].public, Public::Syncing);

        r.apply(AddTarget {
            id: TargetId(9),
            node: NodeId(3),
        })?;
        let together = SetChain {
            id: ChainId(3),
            targets: vec![C, TargetId(9)],
        };
        assert!(r.apply(together).is_err());
        // A chain can go only if no file can refer to it.
        let other = SetChain {
            id: ChainId(2),
            targets: vec![C],
        };
        r.apply(other.clone())?;
        // It might still serve under the lease of its node.
        assert!(r.apply(RemoveChain(ChainId(2))).is_err());
        r.apply(Timeout(NodeId(3)))?;
        let last = r.chains[&ChainId(2)].version;
        r.apply(RemoveChain(ChainId(2)))?;
        assert_eq!(r.targets[&C].chain, None);
        r.apply(Register(NodeId(3)))?;
        r.apply(other)?;
        assert!(r.chains[&ChainId(2)].version > last);
        assert!(r.retired.is_empty());
        for chain in [CHAIN, ChainId(2)] {
            r.apply(SetTable {
                id: ChainTableId(1),
                chains: vec![chain],
            })?;
        }
        assert!(r.apply(RemoveChain(CHAIN)).is_err());
        let table = &r.tables[&ChainTableId(1)];
        let at = |version| table.at(ChainTableVersion(version));
        assert_eq!(at(1), Some(&[CHAIN][..]));
        assert_eq!(at(2), Some(&[ChainId(2)][..]));
        assert_eq!((at(0), at(3)), (None, None));
        Ok(())
    }
}
