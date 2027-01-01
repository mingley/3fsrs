//! Looks at everything that a quiet cluster stores, and finds what should not
//! be there: chunks without an owner, stripes without their fragments, and
//! replicas that differ.
//!
//! It reads the key formats by itself, so that a mistake in the collectors does
//! not hide from it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::{ChunkStore, Cluster};
use threefs_core::{ChainId, ChunkId, InodeId, Result};
use threefs_ec::Descriptor;
use threefs_proto::services::{
    ChainEpoch, ChunkSummary, Inode, InodeData, ListChunks, MetaService, QuerySpace, StatInodes,
    parse_file_chunk_id,
};
use threefs_storage::{ReadRange, RouteSource};

const BUDGET: Duration = Duration::from_secs(10);
/// Covers every blob head and record of these tests.
const HEAD: u32 = 8 << 10;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Audit {
    /// Chunks with an owner, by what they are.
    pub owned: BTreeMap<&'static str, usize>,
    pub problems: Vec<String>,
}

/// Free bytes of every replica of every chain, once all of them serve.
pub async fn free(cluster: &Cluster) -> Result<BTreeMap<(ChainId, u32), u64>> {
    let deadline = Instant::now() + BUDGET * 3;
    loop {
        match ask_space(cluster).await {
            Err(_) if Instant::now() < deadline => tokio::time::sleep(BUDGET / 50).await,
            result => return result,
        }
    }
}

async fn ask_space(cluster: &Cluster) -> Result<BTreeMap<(ChainId, u32), u64>> {
    let routing = cluster.routes().snapshot().await?;
    let mut free = BTreeMap::new();
    for (&chain, route) in &routing.chains {
        for member in route.serving() {
            let request = QuerySpace {
                at: ChainEpoch {
                    chain,
                    version: route.version,
                },
            };
            let space = cluster.storage().ask(member, &request, BUDGET).await?;
            free.insert((chain, member.node.get()), space.free);
        }
    }
    Ok(free)
}

type Rows = BTreeMap<ChunkId, (u32, ChunkSummary)>;

/// What each serving replica of each chain holds.
async fn rows(cluster: &Cluster, found: &mut Audit) -> Result<BTreeMap<ChainId, Rows>> {
    let routing = cluster.routes().snapshot().await?;
    let mut all = BTreeMap::new();
    for (&chain, route) in &routing.chains {
        let mut first: Option<Rows> = None;
        for member in route.serving() {
            let (mut rows, mut after) = (Rows::new(), None);
            loop {
                let request = ListChunks {
                    at: ChainEpoch {
                        chain,
                        version: route.version,
                    },
                    prefix: Bytes::new(),
                    after,
                    limit: 256,
                    tombstones: false,
                    reverse: false,
                    peek: None,
                };
                let page = cluster.storage().ask(member, &request, BUDGET).await?;
                for row in page.rows {
                    if row.summary == ChunkSummary::Damaged {
                        let note = format!("{chain} {:?} is damaged on {}", row.chunk, member.node);
                        found.problems.push(note);
                    }
                    rows.insert(row.chunk, (row.version.get(), row.summary));
                }
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
            match &first {
                None => first = Some(rows),
                Some(first) if *first == rows => {}
                Some(first) => {
                    let differ = |id: &&ChunkId| first.get(*id) != rows.get(*id);
                    let keys: BTreeSet<_> = first.keys().chain(rows.keys()).collect();
                    let keys: Vec<_> = keys.into_iter().filter(differ).collect();
                    let note = format!("{chain} differs on {} at {keys:?}", member.node);
                    found.problems.push(note);
                }
            }
        }
        match first {
            Some(rows) => drop(all.insert(chain, rows)),
            None => found.problems.push(format!("{chain} does not serve")),
        }
    }
    Ok(all)
}

/// The start of a chunk, also of a striped one.
async fn head(cluster: &Cluster, chain: ChainId, id: &ChunkId) -> Result<Option<Bytes>> {
    let range = ReadRange {
        id: id.clone(),
        offset: 0,
        len: HEAD,
    };
    let mut found = cluster.background_store().read(chain, vec![range]).await?;
    Ok(found.remove(0).map(|found| found.data))
}

/// The key of a fragment: chain and key of its stripe, then what the
/// descriptor says about version and writer, and its place in the stripe. Zero
/// bytes of the key are followed by a one, and its end is two zeros.
fn fragment_of(chain: ChainId, id: &ChunkId, sealed: &[u8], index: usize) -> ChunkId {
    let mut key = chain.get().to_be_bytes().to_vec();
    for &byte in id.as_bytes() {
        key.push(byte);
        if byte == 0 {
            key.push(1);
        }
    }
    key.extend([0, 0]);
    key.extend(&sealed[8..20]);
    key.push(index as u8);
    ChunkId::new(key)
}

/// Check everything. The cluster must be at rest, or else this reports what is
/// only on its way.
pub async fn audit(cluster: &Cluster) -> Result<Audit> {
    let mut found = Audit::default();
    let rows = rows(cluster, &mut found).await?;

    // Stripes tell which fragments there should be.
    let mut fragments = BTreeSet::new();
    for (&chain, rows_here) in &rows {
        for (id, (_, summary)) in rows_here {
            let ChunkSummary::Sealed(sealed) = summary else {
                continue;
            };
            *found.owned.entry("stripe").or_default() += 1;
            for (index, placed) in Descriptor::decode(sealed)?.fragments.iter().enumerate() {
                let key = fragment_of(chain, id, sealed, index);
                let there = rows.get(&placed.chain).and_then(|rows| rows.get(&key));
                if !matches!(there, Some((_, ChunkSummary::Data(_)))) {
                    let note = format!("{chain} {id:?} lacks fragment {index} on {}", placed.chain);
                    found.problems.push(note);
                }
                fragments.insert((placed.chain, key));
            }
        }
    }

    // Everything else, with the start of each chunk that names others.
    let mut inodes = BTreeMap::new();
    let mut heads = BTreeMap::new();
    for (&chain, rows) in &rows {
        for id in rows.keys() {
            let key = id.as_bytes();
            if let Some((inode, ..)) = parse_file_chunk_id(id) {
                inodes.insert(inode, None);
            } else if matches!(key[0], 0x10 | 0x20 | 0x30) {
                // One that vanished since has no claim on anything.
                if let Some(head) = head(cluster, chain, id).await? {
                    heads.insert((chain, id.clone()), head);
                }
            }
            if let (0x30 | 0x31, Some(inode)) = (key[0], key.get(1..9)) {
                let inode = u64::from_be_bytes(inode.try_into().expect("8 bytes"));
                inodes.insert(InodeId(inode), None);
            }
        }
    }
    let known: Vec<_> = inodes.keys().copied().collect();
    for some in known.chunks(256) {
        let request = StatInodes {
            inodes: some.to_vec(),
        };
        let batch = cluster.metadata().stat_inodes(request).await?;
        inodes.extend(some.iter().copied().zip(batch.inodes));
    }

    for (&chain, rows) in &rows {
        for id in rows.keys() {
            let verdict = if fragments.contains(&(chain, id.clone())) {
                Ok("fragment")
            } else {
                owner(chain, id, &inodes, &heads)
            };
            match verdict {
                Ok(kind) => *found.owned.entry(kind).or_default() += 1,
                Err(why) => found.problems.push(format!("{chain} {id:?}: {why}")),
            }
        }
    }
    Ok(found)
}

type Heads = BTreeMap<(ChainId, ChunkId), Bytes>;

fn owner(
    chain: ChainId,
    id: &ChunkId,
    inodes: &BTreeMap<InodeId, Option<Inode>>,
    heads: &Heads,
) -> std::result::Result<&'static str, &'static str> {
    let key = id.as_bytes();
    if let Some((inode, version, index)) = parse_file_chunk_id(id) {
        let Some(inode) = &inodes[&inode] else {
            return Err("file chunk without inode");
        };
        let InodeData::File(file) = &inode.data else {
            return Err("file chunk of something else");
        };
        if file.layout.version != version {
            return Err("file chunk of an earlier layout");
        }
        let start = u64::from(index) * u64::from(file.layout.chunk_size);
        if !file.lazy_length && start >= file.length {
            return Err("file chunk behind the end of its file");
        }
        return Ok("file chunk");
    }
    let directory = || {
        let inode = key.get(1..9).and_then(|inode| inode.try_into().ok());
        let inode = inode.map(|inode| InodeId(u64::from_be_bytes(inode)));
        inode.is_some_and(|inode| inodes[&inode].is_some())
    };
    // A stamp names one writer at one time, so it is found only where it is
    // meant.
    let named = |kind: u8, prefix: &[u8], stamp: &[u8]| {
        let prefix = [&[kind], prefix].concat();
        let mut heads = heads
            .iter()
            .filter(|((_, id), _)| id.as_bytes().starts_with(&prefix));
        heads.any(|(_, head)| head.windows(16).any(|part| part == stamp))
    };
    match key[0] {
        0x10 => Ok("cached blob"),
        0x11 if key.len() > 23 => {
            let (blob, rest) = key[1..].split_at(key.len() - 23);
            let home = ChainId(u32::from_be_bytes(
                rest[16..20].try_into().expect("4 bytes"),
            ));
            let head = heads.get(&(home, ChunkId::new([&[0x10], blob].concat())));
            match head.and_then(|head| head.get(12..28)) {
                Some(stamp) if *stamp == rest[..16] => Ok("part of a cached blob"),
                _ => Err("part of a cached blob without head"),
            }
        }
        0x20 => Ok("record"),
        0x21 if key.len() == 33 => match named(0x20, &key[1..17], &key[17..]) {
            true => Ok("values of records"),
            false => Err("values that no record names"),
        },
        0x30 | 0x31 if !directory() => Err("blob without directory"),
        0x30 => Ok("blob"),
        0x31 if key.len() == 29 => match named(0x30, &key[1..9], &key[9..25]) {
            true => Ok("part of a blob"),
            false => Err("part of a blob without head"),
        },
        0 if chain.get() > 0 => Err("fragment that no stripe names"),
        _ => Err("unknown kind of chunk"),
    }
}
