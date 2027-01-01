//! The difference between two routing tables. A change in a large cluster
//! touches a few entries, while every client needs to learn about it, so
//! sending and decoding the whole table each time is mostly wasted.
//!
//! The manager compares two tables that it still has instead of describing
//! commands, so the result is right for every command, also for future ones.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use threefs_core::{
    ChainId, ChainTableId, ChainVersion, CrEcMappingId, NodeId, Result, RoutingInfoVersion,
    TargetId, crc32c_extend,
};

use crate::routing::{Chain, ChainTable, CrEcMappingInfo, Node, Target, invalid};
use crate::{Recovery, RoutingInfo};

/// New values by key. None means that the entry is gone.
type Edits<K, V> = BTreeMap<K, Option<V>>;

fn diff<K: Ord + Copy, V: PartialEq + Clone>(
    old: &BTreeMap<K, V>,
    new: &BTreeMap<K, V>,
) -> Edits<K, V> {
    let gone = old.keys().filter(|key| !new.contains_key(key));
    let set = new
        .iter()
        .filter(|(key, value)| old.get(key) != Some(value));
    gone.map(|&key| (key, None))
        .chain(set.map(|(&key, value)| (key, Some(value.clone()))))
        .collect()
}

fn patch<K: Ord, V>(map: &mut BTreeMap<K, V>, edits: Edits<K, V>) {
    for (key, value) in edits {
        match value {
            Some(value) => map.insert(key, value),
            None => map.remove(&key),
        };
    }
}

macro_rules! changes {
    ($($field:ident: $key:ty => $value:ty),* $(,)?) => {
        #[derive(Debug, Serialize, Deserialize)]
        pub(crate) struct Changes {
            version: RoutingInfoVersion,
            $(#[serde(default = "BTreeMap::new", skip_serializing_if = "BTreeMap::is_empty")]
            $field: Edits<$key, $value>,)*
        }

        impl Changes {
            pub(crate) fn between(old: &RoutingInfo, new: &RoutingInfo) -> Self {
                // Without `..`, a new field cannot be forgotten here.
                let RoutingInfo { version, $($field),* } = new;
                Self { version: *version, $($field: diff(&old.$field, $field)),* }
            }

            pub(crate) fn len(&self) -> usize {
                0 $(+ self.$field.len())*
            }

            pub(crate) fn apply(self, routing: &mut RoutingInfo) -> Result<()> {
                if self.version <= routing.version {
                    return Err(invalid("routing changes that lead to an older version"));
                }
                routing.version = self.version;
                $(patch(&mut routing.$field, self.$field);)*
                routing.validate()
            }
        }
    };
}

changes! {
    nodes: NodeId => Node,
    targets: TargetId => Target,
    chains: ChainId => Chain,
    tables: ChainTableId => ChainTable,
    mappings: CrEcMappingId => CrEcMappingInfo,
    retired: ChainId => ChainVersion,
    recovering: ChainId => Recovery,
}

struct Sum(u32);

impl std::io::Write for Sum {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = crc32c_extend(self.0, bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Tells apart two tables with the same version, which exist if somebody
/// formats the managers again. Never zero, which means that it is unknown.
pub(crate) fn checksum(routing: &RoutingInfo) -> u32 {
    checksum_json(routing)
}

pub(crate) fn checksum_json(value: &impl serde::Serialize) -> u32 {
    let mut sum = std::io::BufWriter::with_capacity(16 << 10, Sum(0));
    serde_json::to_writer(&mut sum, value).expect("a table has a JSON form");
    let sum = sum.into_inner().map_err(|e| e.into_error());
    sum.expect("summing does not fail").0.max(1)
}

const MAX_TABLES: usize = 64;
/// Bounds memory, at roughly 200 bytes for each node, target and chain.
const MAX_ENTRIES: usize = 250_000;

fn entries(routing: &RoutingInfo) -> usize {
    routing.nodes.len() + routing.targets.len() + routing.chains.len()
}

/// Tables before the current one, oldest first.
#[derive(Default)]
pub(crate) struct History {
    tables: VecDeque<Arc<RoutingInfo>>,
    entries: usize,
}

impl History {
    pub(crate) fn push(&mut self, routing: Arc<RoutingInfo>) {
        self.entries += entries(&routing);
        self.tables.push_back(routing);
        while self.tables.len() > MAX_TABLES || self.entries > MAX_ENTRIES {
            let Some(oldest) = self.tables.pop_front() else {
                break;
            };
            self.entries -= entries(&oldest);
        }
    }

    pub(crate) fn get(&self, version: RoutingInfoVersion) -> Option<Arc<RoutingInfo>> {
        let index = self
            .tables
            .binary_search_by_key(&version, |routing| routing.version)
            .ok()?;
        Some(Arc::clone(&self.tables[index]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Command;

    fn table(nodes: u32) -> RoutingInfo {
        let mut routing = RoutingInfo::default();
        for id in 1..=nodes {
            routing.apply(Command::Register(NodeId(id))).unwrap();
        }
        routing
    }

    #[test]
    fn changes_turn_one_table_into_the_other() -> Result<()> {
        let (old, mut new) = (table(3), table(5));
        new.nodes.remove(&NodeId(1));
        new.nodes.get_mut(&NodeId(2)).unwrap().online = false;
        new.retired.insert(ChainId(4), ChainVersion(2));
        let changes = Changes::between(&old, &new);
        assert_eq!(changes.len(), 5);
        let json = serde_json::to_vec(&changes).unwrap();
        let mut patched = old.clone();
        let changes: Changes = serde_json::from_slice(&json).unwrap();
        changes.apply(&mut patched)?;
        assert_eq!(patched, new);
        assert_eq!(checksum(&patched), checksum(&new));
        assert_ne!(checksum(&old), checksum(&new));
        assert!(Changes::between(&new, &old).apply(&mut new).is_err());
        Ok(())
    }

    #[test]
    fn history_is_bounded_by_count_and_by_size() {
        let mut history = History::default();
        for version in 1..=100 {
            let mut routing = table(1);
            routing.version = RoutingInfoVersion(version);
            history.push(Arc::new(routing));
        }
        assert!(history.get(RoutingInfoVersion(36)).is_none());
        let oldest = history.get(RoutingInfoVersion(37)).unwrap();
        assert_eq!(oldest.version, RoutingInfoVersion(37));
        history.entries += MAX_ENTRIES - 64;
        history.push(Arc::new(table(1)));
        assert_eq!(history.tables.len(), 64);
        history.entries += 2;
        history.push(Arc::new(table(1)));
        assert_eq!(history.tables.len(), 62);
    }
}
