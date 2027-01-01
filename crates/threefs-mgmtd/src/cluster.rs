//! Replicated state besides routing. Changing it does not make clients fetch
//! the routing table again.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use threefs_core::{
    ChainId, ChainVersion, LocalTargetState, NodeId, Result, StatusCode, TargetId, ThreeFsError,
};

use crate::routing::check_tags;
use crate::{Command, JoinTarget, MAX_ADDR_BYTES, Observation, RoutingInfo, Tags};

/// The kind of configuration that storage nodes follow.
pub const STORAGE_CONFIG: &str = "storage";

/// Older versions of a configuration that stay available.
const KEEP_CONFIGS: usize = 8;
const MAX_KINDS: usize = 32;
const MAX_NAME_BYTES: usize = 128;
pub const MAX_CONFIG_BYTES: usize = 64 * 1024;
/// Of all configurations and client labels, encoded.
pub(crate) const MAX_SHARED_BYTES: usize = 1024 * 1024;
const MAX_UNIVERSAL_IDS: usize = 4096;
const MAX_GROUPS: usize = 64;
const MAX_GROUP_MEMBERS: usize = 16;
/// More than all groups can take, encoded. They have their own share, so that
/// large configurations never prevent a failover.
pub(crate) const MAX_GROUP_BYTES: usize = 384 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    pub content: String,
    pub description: String,
}

/// Who leads a group of other servers. The consensus of the managers decides
/// between candidates, so the group itself needs no majority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Group {
    /// Starts at 1 and grows by 1 with every change.
    pub epoch: u64,
    pub primary: NodeId,
    /// With the address of each.
    pub members: BTreeMap<NodeId, String>,
}

impl Group {
    fn validate(&self) -> Result<()> {
        let plain = |addr: &String| {
            !addr.is_empty()
                && addr.len() <= MAX_ADDR_BYTES
                && addr
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".:-_[]%".contains(&b))
        };
        if self.members.len() > MAX_GROUP_MEMBERS || !self.members.values().all(plain) {
            return Err(invalid("invalid group members"));
        }
        if !self.members.contains_key(&self.primary) {
            return Err(invalid("the primary must be a member of its group"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterState {
    /// By kind of process, then by version. The last one is current.
    pub configs: BTreeMap<String, BTreeMap<u64, Config>>,
    /// Labels for clients by the stable ID that they present.
    pub universal: BTreeMap<String, Tags>,
    /// The newest chain version that each target confirmed to have stored.
    /// A disk that knows only an older one was rolled back.
    pub adopted: BTreeMap<TargetId, (ChainId, ChainVersion)>,
    #[serde(default)]
    pub groups: BTreeMap<u64, Group>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterChange {
    /// Publish the version after `current`, which must be the latest. It is
    /// zero before the first one.
    SetConfig {
        kind: String,
        current: u64,
        config: Config,
    },
    TagClients {
        id: String,
        #[serde(default)]
        set: Tags,
        #[serde(default)]
        remove: Vec<String>,
    },
    /// Fails with `VersionMismatch` unless the current epoch, zero without a
    /// group, is one less than the new one. A recovery from lost records also
    /// works: its low 32 bits are 1, and its high ones exceed the current ones.
    SetGroup { id: u64, group: Group },
}

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_NAME_BYTES {
        return Err(invalid("invalid name"));
    }
    Ok(())
}

impl ClusterState {
    /// The current configuration, unless the caller already has it.
    pub fn config(&self, kind: &str, known: u64) -> Option<(u64, &Config)> {
        let (&version, config) = self.configs.get(kind)?.last_key_value()?;
        (version != known).then_some((version, config))
    }

    pub(crate) fn changed(&self, change: ClusterChange) -> Result<Self> {
        let mut next = self.clone();
        match change {
            ClusterChange::SetConfig {
                kind,
                current,
                config,
            } => {
                check_name(&kind)?;
                if config.content.len() + config.description.len() > MAX_CONFIG_BYTES {
                    return Err(invalid("oversized configuration"));
                }
                if !next.configs.contains_key(&kind) && next.configs.len() >= MAX_KINDS {
                    return Err(invalid("too many kinds of configuration"));
                }
                let versions = next.configs.entry(kind).or_default();
                let latest = versions.last_key_value().map_or(0, |(&version, _)| version);
                if latest != current {
                    return Err(ThreeFsError::new(
                        StatusCode::VersionMismatch,
                        format!("the current configuration version is {latest}"),
                    ));
                }
                versions.insert(latest + 1, config);
                while versions.len() > KEEP_CONFIGS {
                    versions.pop_first();
                }
            }
            ClusterChange::TagClients { id, set, remove } => {
                check_name(&id)?;
                let mut tags = next.universal.remove(&id).unwrap_or_default();
                tags.retain(|key, _| !remove.contains(key));
                tags.extend(set);
                check_tags(&tags)?;
                if !tags.is_empty() {
                    next.universal.insert(id, tags);
                }
                if next.universal.len() > MAX_UNIVERSAL_IDS {
                    return Err(invalid("too many client IDs with tags"));
                }
            }
            ClusterChange::SetGroup { id, group } => {
                group.validate()?;
                let current = next.groups.get(&id).map_or(0, |group| group.epoch);
                // After a recovery from data that is newer than this record,
                // epochs start from a higher number that was never in use.
                let recovered = group.epoch as u32 == 1 && group.epoch >> 32 > current >> 32;
                if current.checked_add(1) != Some(group.epoch) && !recovered {
                    return Err(ThreeFsError::new(
                        StatusCode::VersionMismatch,
                        format!("the current epoch of the group is {current}"),
                    ));
                }
                next.groups.insert(id, group);
                if next.groups.len() > MAX_GROUPS {
                    return Err(invalid("too many groups"));
                }
                return Ok(next);
            }
        }
        let size = serde_json::to_vec(&(&next.configs, &next.universal))
            .map_or(usize::MAX, |bytes| bytes.len());
        if size > MAX_SHARED_BYTES {
            return Err(invalid("too much shared configuration"));
        }
        Ok(next)
    }

    /// Whether the disk behind a joining target lost state that it confirmed.
    pub(crate) fn is_rolled_back(&self, routing: &RoutingInfo, target: &JoinTarget) -> bool {
        let Some(&(chain, version)) = self.adopted.get(&target.id) else {
            return false;
        };
        let member = routing
            .targets
            .get(&target.id)
            .is_some_and(|known| known.chain == Some(chain));
        member
            && target
                .adopted
                .is_none_or(|(known, at)| known != chain || at < version)
    }

    /// `Offline` confirms nothing. A target can give up under a version that
    /// it never took part in.
    fn confirms(&self, routing: &RoutingInfo, report: &Observation) -> bool {
        report.state != LocalTargetState::Offline
            && routing
                .targets
                .get(&report.target)
                .is_some_and(|target| target.chain == Some(report.chain) && target.fault.is_none())
            && routing
                .chains
                .get(&report.chain)
                .is_some_and(|chain| chain.version == report.version)
            && self.adopted.get(&report.target) != Some(&(report.chain, report.version))
    }

    /// Whether a heartbeat confirms a chain version for the first time.
    pub(crate) fn learns(&self, routing: &RoutingInfo, reports: &[Observation]) -> bool {
        reports.iter().any(|report| self.confirms(routing, report))
    }

    /// Whether [`ClusterState::follow`] would change anything.
    pub(crate) fn affected(&self, before: &RoutingInfo, command: &Command) -> bool {
        match command {
            Command::Observe { reports, .. } => self.learns(before, reports),
            Command::RemoveTarget(id) | Command::AdoptStale { target: id, .. } => {
                self.adopted.contains_key(id)
            }
            _ => false,
        }
    }

    /// Track the effect of a routing command that succeeded, given the table
    /// before it. A report refers to that table's version, too.
    pub(crate) fn follow(&mut self, before: &RoutingInfo, command: &Command) {
        match command {
            Command::Observe { node, reports, .. } => {
                for report in reports {
                    let owned = before
                        .targets
                        .get(&report.target)
                        .is_some_and(|target| target.node == *node);
                    if owned && self.confirms(before, report) {
                        self.adopted
                            .insert(report.target, (report.chain, report.version));
                    }
                }
            }
            Command::RemoveTarget(id) | Command::AdoptStale { target: id, .. } => {
                self.adopted.remove(id);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn giving_up_a_target_does_not_confirm_a_chain_version() -> Result<()> {
        let (node, target, chain) = (NodeId(1), TargetId(1), ChainId(1));
        let mut routing = RoutingInfo::default();
        routing.apply(Command::Register(node))?;
        routing.apply(Command::AddTarget { id: target, node })?;
        routing.apply(Command::SetChain {
            id: chain,
            targets: vec![target],
        })?;
        let version = routing.chains[&chain].version;
        let learns = |state| {
            let report = Observation {
                target,
                chain,
                version,
                state,
            };
            ClusterState::default().learns(&routing, &[report])
        };
        assert!(learns(LocalTargetState::Online));
        assert!(learns(LocalTargetState::UpToDate));
        assert!(!learns(LocalTargetState::Offline));
        Ok(())
    }

    #[test]
    fn groups_change_only_from_the_previous_epoch() -> Result<()> {
        let group = |epoch, primary, members: &[u32]| ClusterChange::SetGroup {
            id: 1,
            group: Group {
                epoch,
                primary: NodeId(primary),
                members: members
                    .iter()
                    .map(|&id| (NodeId(id), format!("host-{id}:1")))
                    .collect(),
            },
        };
        let empty = ClusterState::default();
        let code = |state: &ClusterState, change| state.changed(change).unwrap_err().code();
        for epoch in [0, 2] {
            let refused = code(&empty, group(epoch, 1, &[1]));
            assert_eq!(refused, StatusCode::VersionMismatch);
        }
        let outsider = code(&empty, group(1, 2, &[1]));
        assert_eq!(outsider, StatusCode::InvalidArgument);
        let first = empty.changed(group(1, 1, &[1]))?;
        let repeated = code(&first, group(1, 1, &[1]));
        assert_eq!(repeated, StatusCode::VersionMismatch);
        let second = first.changed(group(2, 2, &[1, 2]))?;
        assert_eq!(second.groups[&1].primary, NodeId(2));

        // A recovery skips epochs, once.
        let recovery = |generation: u64| group(generation << 32 | 1, 1, &[1]);
        empty.changed(recovery(7))?;
        let third = second.changed(recovery(7))?;
        assert_eq!(third.groups[&1].epoch, 7 << 32 | 1);
        for epoch in [7 << 32 | 1, 6 << 32 | 1, 8 << 32, 8 << 32 | 2, 2] {
            let refused = code(&third, group(epoch, 1, &[1]));
            assert_eq!(refused, StatusCode::VersionMismatch);
        }
        third.changed(group(7 << 32 | 2, 1, &[1]))?;

        // The largest state fits in its share of a snapshot.
        let mut full = ClusterState::default();
        for id in 0..MAX_GROUPS as u64 {
            let member = |node| (NodeId(u32::MAX - node), "h".repeat(MAX_ADDR_BYTES));
            let group = Group {
                epoch: u64::MAX,
                primary: NodeId(u32::MAX),
                members: (0..MAX_GROUP_MEMBERS as u32).map(member).collect(),
            };
            group.validate()?;
            full.groups.insert(u64::MAX - id, group);
        }
        let size = serde_json::to_vec(&full.groups).unwrap().len();
        assert!(size < MAX_GROUP_BYTES, "{size}");
        Ok(())
    }

    #[test]
    fn configurations_are_versioned_and_never_overwritten_blindly() -> Result<()> {
        let set = |current, content: &str| ClusterChange::SetConfig {
            kind: "storage".into(),
            current,
            config: Config {
                content: content.into(),
                description: String::new(),
            },
        };
        let mut state = ClusterState::default();
        assert_eq!(state.config("storage", 0), None);
        for version in 0..20 {
            state = state.changed(set(version, &version.to_string()))?;
        }
        let stale = state.changed(set(19, "late")).unwrap_err();
        assert_eq!(stale.code(), StatusCode::VersionMismatch);
        assert_eq!(state.config("storage", 20), None);
        let (version, config) = state.config("storage", 3).unwrap();
        assert_eq!((version, config.content.as_str()), (20, "19"));
        assert_eq!(state.configs["storage"].len(), KEEP_CONFIGS);
        assert!(
            state
                .changed(set(20, &"x".repeat(MAX_CONFIG_BYTES + 1)))
                .is_err()
        );
        Ok(())
    }
}
