//! Which chains to convert and where their fragments go, from the routing
//! table that the management daemon publishes.

use threefs_core::{ChainId, CrEcMappingId, PublicTargetState, Result, StatusCode, ThreeFsError};
use threefs_mgmtd::{Codec, CrEcMappingInfo, RoutingInfo};

use crate::{EncodingArgs, Group, Layout, MatrixKind};

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

/// Whether some target can serve the chain now. One is enough, because reads
/// and commits work on a shortened chain.
#[must_use]
pub fn serving(routing: &RoutingInfo, chain: ChainId) -> bool {
    routing.chains.get(&chain).is_some_and(|chain| {
        chain.targets.iter().any(|id| {
            routing.targets.get(id).is_some_and(|target| {
                target.public == PublicTargetState::Serving
                    && routing.nodes.get(&target.node).is_some_and(|n| n.online)
            })
        })
    })
}

/// The groups of every usable mapping, and what is wrong with the others.
#[must_use]
pub fn all_groups(routing: &RoutingInfo) -> (Vec<Group>, Vec<(CrEcMappingId, ThreeFsError)>) {
    let (mut found, mut broken) = (Vec::new(), Vec::new());
    for (&id, mapping) in &routing.mappings {
        match groups(routing, mapping) {
            Ok(groups) => found.extend(groups),
            Err(error) => broken.push((id, error)),
        }
    }
    (found, broken)
}

/// The chain groups of one mapping. Group i of the replicated table uses group
/// i of the erasure-coded table.
pub fn groups(routing: &RoutingInfo, mapping: &CrEcMappingInfo) -> Result<Vec<Group>> {
    let args = mapping.encoding;
    if args.word_size != 8 {
        return Err(invalid("only GF(2^8) codes are supported"));
    }
    let encoding = EncodingArgs {
        matrix: match args.codec {
            Codec::Cauchy => MatrixKind::Cauchy,
            Codec::Vandermonde => MatrixKind::Vandermonde,
        },
        data_fragments: args.k.into(),
        parity_fragments: args.m.into(),
    };
    let table = |id, version| {
        routing
            .tables
            .get(&id)
            .filter(|table| table.version == version)
            .ok_or_else(|| invalid("mapping refers to a missing chain table version"))
    };
    let cr = &table(mapping.cr, mapping.cr_version)?.chains;
    let ec = &table(mapping.ec, mapping.ec_version)?.chains;
    let (width, total) = (
        mapping.cr_group_size as usize,
        usize::from(args.k) + usize::from(args.m),
    );
    if width == 0
        || total == 0
        || !cr.len().is_multiple_of(width)
        || ec.len() != cr.len() / width * total
    {
        return Err(invalid("chain tables do not divide into matching groups"));
    }
    cr.chunks(width)
        .zip(ec.chunks(total))
        .map(|(sources, fragments)| {
            Ok(Group {
                sources: sources.to_vec(),
                layout: Layout::new(encoding, fragments.to_vec())?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::{ChainTableId, LocalTargetState, NodeId, TargetId};
    use threefs_mgmtd::{Command, EncodingArgs as Args};

    /// Chains 1..=4 in groups of two. Chains 11..=16 hold 2+1 fragments.
    fn routing() -> RoutingInfo {
        let mut routing = RoutingInfo::default();
        let mut apply = |command| routing.apply(command).unwrap();
        for id in (1..=4).chain(11..=16) {
            let (node, target) = (NodeId(id), TargetId(id.into()));
            apply(Command::Register(node));
            apply(Command::AddTarget { id: target, node });
            apply(Command::SetChain {
                id: ChainId(id),
                targets: vec![target],
            });
        }
        for (table, chains) in [(1, 1..=4), (2, 11..=16)] {
            apply(Command::SetTable {
                id: ChainTableId(table),
                chains: chains.map(ChainId).collect(),
            });
        }
        apply(Command::CreateMapping {
            id: CrEcMappingId(1),
            cr: ChainTableId(1),
            ec: ChainTableId(2),
            cr_group_size: 2,
            encoding: Args {
                k: 2,
                m: 1,
                word_size: 8,
                codec: Codec::Vandermonde,
            },
        });
        routing
    }

    #[test]
    fn mapped_tables_divide_into_matching_groups() {
        let routing = routing();
        let mapping = &routing.mappings[&CrEcMappingId(1)];
        let groups = groups(&routing, mapping).unwrap();
        let ids = |ids: &[u32]| ids.iter().copied().map(ChainId).collect::<Vec<_>>();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[1].sources, ids(&[3, 4]));
        assert_eq!(groups[1].layout.chains, ids(&[14, 15, 16]));
        assert_eq!(groups[1].layout.encoding.matrix, MatrixKind::Vandermonde);
    }

    #[test]
    fn unusable_mappings_are_refused() {
        let routing = routing();
        let good = routing.mappings[&CrEcMappingId(1)].clone();
        let mut wide = good.clone();
        wide.cr_group_size = 4;
        let mut moved = good.clone();
        moved.ec_version.0 += 1;
        let mut words = good;
        words.encoding.word_size = 16;
        let mut mixed = routing.clone();
        mixed.mappings.insert(CrEcMappingId(9), wide.clone());
        let (usable, broken) = all_groups(&mixed);
        assert_eq!((usable.len(), broken.len()), (2, 1));
        assert_eq!(broken[0].0, CrEcMappingId(9));
        for mapping in [wide, moved, words] {
            assert!(groups(&routing, &mapping).is_err());
        }
    }

    #[test]
    fn a_chain_serves_only_through_a_serving_target_on_a_live_node() {
        let mut routing = routing();
        assert!(!serving(&routing, ChainId(99)));
        let target = routing.targets.get_mut(&TargetId(1)).unwrap();
        target.public = PublicTargetState::Serving;
        target.local = LocalTargetState::UpToDate;
        routing.nodes.get_mut(&NodeId(1)).unwrap().online = true;
        assert!(serving(&routing, ChainId(1)));
        routing.nodes.get_mut(&NodeId(1)).unwrap().online = false;
        assert!(!serving(&routing, ChainId(1)));
        routing.nodes.get_mut(&NodeId(1)).unwrap().online = true;
        routing.targets.get_mut(&TargetId(1)).unwrap().public = PublicTargetState::Offline;
        assert!(!serving(&routing, ChainId(1)));
    }
}
