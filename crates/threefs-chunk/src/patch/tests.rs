use std::collections::BTreeMap;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

use super::*;
use crate::{EngineConfig, PAGE};

const CONFIG: EngineConfig = EngineConfig {
    max_chunk: 128 << 10,
    regions: 14,
};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("3fsrs-patch-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }

    fn open(&self) -> ChunkEngine {
        ChunkEngine::open_with_config(&self.0, CONFIG).unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn id(n: usize) -> ChunkId {
    ChunkId::new([n as u8 + 1])
}

fn apply(data: &mut Vec<u8>, changes: &[(u32, &[u8])]) {
    for (at, change) in changes {
        let at = *at as usize;
        data.resize(data.len().max(at + change.len()), 0);
        data[at..at + change.len()].copy_from_slice(change);
    }
}

/// A patch of `chunk`, whose content is `data`. Checks the table on the way.
fn patch<'a>(chunk: &Chunk, data: &[u8], changes: &'a [(u32, &'a [u8])]) -> Patch<'a> {
    let old = chunk.block_sums(data).unwrap();
    let new = chunk.patched_sums(&old, changes).unwrap();
    let mut after = data.to_vec();
    apply(&mut after, changes);
    assert_eq!(new.checksum(), crc32c(&after));
    let again = old.replace(after.len() as u32, &new.changes_since(&old));
    assert_eq!(again.unwrap(), new);
    Patch {
        base: chunk.meta().version,
        base_checksum: chunk.meta().checksum,
        version: ChunkVer(chunk.meta().version.get() + 1),
        len: after.len() as u32,
        checksum: new.checksum(),
        changes,
    }
}

fn check(chunk: &Chunk, data: &[u8], rng: &mut Rng) {
    assert_eq!(chunk.read().unwrap(), data);
    let sums = chunk.block_sums(data).unwrap();
    for _ in 0..4 {
        let start = rng.below(data.len());
        let end = start + rng.below(data.len() - start + 1);
        let (at, part) = chunk.read_blocks(&sums, start..end).unwrap();
        assert_eq!(part, data[at..at + part.len()]);
        assert!(at <= start && at + part.len() >= end);
        assert_eq!(chunk.read_start(end).unwrap().0, data[..end]);
    }
}

/// There are fewer regions than classes, so a write can find the store full.
/// It must then have changed nothing.
macro_rules! room {
    ($write:expr) => {
        match $write {
            Err(e) if e.code() == StatusCode::NoSpace => continue,
            result => result.unwrap(),
        }
    };
}

#[test]
fn any_sequence_of_operations_agrees_with_plain_buffers() {
    let steps = std::env::var("THREEFS_PATCH_STEPS").map_or(1500, |n| n.parse().unwrap());
    let scratch = Scratch::new("model");
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut db = scratch.open();
    let mut model: BTreeMap<usize, Vec<u8>> = BTreeMap::new();
    let mut versions = [0; 12];
    let (mut deepest, mut moved) = (0, 0);
    for step in 0..steps {
        let key = rng.below(versions.len());
        let noise: Vec<u8> = (0..CONFIG.max_chunk as usize + 8)
            .map(|i| (i * 7 + step) as u8)
            .collect();
        let reader = db.get(&id(key)).ok().map(|c| (c, model[&key].clone()));
        match rng.below(20) {
            0 => {
                drop(reader);
                drop(db);
                db = scratch.open();
                for (key, data) in &model {
                    check(&db.get(&id(*key)).unwrap(), data, &mut rng);
                }
                let slots: usize = model
                    .keys()
                    .map(|k| 1 + db.get(&id(*k)).unwrap().layers())
                    .sum();
                assert_eq!(db.used_slots(), slots);
                continue;
            }
            1 => drop(db.compact_log().unwrap()),
            2 => moved += db.compact_once().unwrap(),
            3 => db.tidy().unwrap(),
            4 if model.remove(&key).is_some() => db.remove(&id(key)).unwrap(),
            5 | 6 => {
                let len = 1 + rng.below(CONFIG.max_chunk as usize);
                let version = ChunkVer(versions[key] + 1);
                room!(db.put(id(key), version, &noise[..len]));
                versions[key] += 1;
                model.insert(key, noise[..len].to_vec());
            }
            _ => {
                let Some((chunk, data)) = &reader else {
                    continue;
                };
                let at = rng.below(data.len() + 1);
                let limit = [100, 5000, 20_000][rng.below(3)];
                let size = 1 + rng.below(limit);
                let size = size.min(CONFIG.max_chunk as usize - at);
                if size == 0 {
                    continue;
                }
                let mut changes = vec![(at as u32, &noise[..size])];
                if at > 100 && rng.below(2) == 0 {
                    changes.insert(0, (rng.below(50) as u32, &noise[size..size + 40]));
                }
                let patch = patch(chunk, data, &changes);
                let mut after = data.clone();
                apply(&mut after, &changes);
                match rng.below(4) {
                    0 => drop(room!(db.put_patch(id(key), &patch))),
                    1 => {
                        let ahead = db.prepare_patch(&id(key), &patch);
                        // The base moves, perhaps.
                        db.compact_once().unwrap();
                        match ahead {
                            Ok(ahead) => db.put_prepared(ahead).unwrap(),
                            // It does not make room by itself.
                            Err(e) if e.code() == StatusCode::NoSpace => {
                                room!(db.put_patch(id(key), &patch))
                            }
                            Err(e) => panic!("{e}"),
                        };
                    }
                    n => {
                        let staged = room!(db.stage_patch(id(key), &patch));
                        check(&staged, &after, &mut rng);
                        check(&db.get(&id(key)).unwrap(), data, &mut rng);
                        db.compact_once().unwrap();
                        if rng.below(3) == 0 {
                            db.discard(&id(key), patch.version).unwrap();
                            continue;
                        } else if n == 2 {
                            db.commit(&id(key), patch.version).unwrap();
                        } else {
                            db.commit_deferred(&id(key), patch.version).unwrap();
                        }
                    }
                }
                versions[key] = patch.version.get();
                model.insert(key, after);
            }
        }
        if let Some((chunk, data)) = &reader {
            check(chunk, data, &mut rng);
        }
        if let Some(data) = model.get(&key) {
            let chunk = db.get(&id(key)).unwrap();
            deepest = deepest.max(chunk.layers());
            check(&chunk, data, &mut rng);
        }
    }
    assert_eq!(deepest, MAX_LAYERS);
    // Rare in a short run. The next test forces it.
    println!("{moved} chunks moved");
}

#[test]
fn compaction_moves_the_extents_of_a_patched_chunk() {
    let scratch = Scratch::new("move");
    let mut db = scratch.open();
    // Two regions of the smallest slots. All that stays in the second one are
    // two layers. The base is alone in a region of larger slots.
    let count = (CONFIG.region_size() / u64::from(PAGE)) as u32;
    let small = |n: u32| ChunkId::new(n.to_be_bytes());
    for n in 0..count {
        db.put(small(n), ChunkVer(1), b"small").unwrap();
    }
    let mut data = vec![1; 100_000];
    let mut chunk = db.put(id(0), ChunkVer(1), &data).unwrap();
    for (n, changes) in [
        &[(3, &b"abc"[..]), (50_000, &[2; 4000])][..],
        // Hides a part of the first one.
        &[(52_000, &[3; 100])],
    ]
    .into_iter()
    .enumerate()
    {
        chunk = db.put_patch(id(0), &patch(&chunk, &data, changes)).unwrap();
        apply(&mut data, changes);
        assert_eq!(chunk.layers(), n + 1);
    }
    let regions =
        |chunk: &Chunk| -> Vec<u32> { chunk.meta().extents().map(|(at, _)| at.region).collect() };
    assert_eq!(regions(&chunk), [1, 2, 2]);
    for n in 0..8 {
        db.remove(&small(n)).unwrap();
    }
    // A version that is still being read keeps its slots.
    assert_eq!(db.compact_once().unwrap(), 1);
    assert_eq!(chunk.read().unwrap(), data);
    drop(chunk);
    let mut rng = Rng(1);
    for _ in 0..2 {
        let chunk = db.get(&id(0)).unwrap();
        assert_eq!(regions(&chunk), [1, 0, 0]);
        check(&chunk, &data, &mut rng);
        assert_eq!(db.used_slots(), count as usize - 8 + 3);
        drop(chunk);
        drop(db);
        db = scratch.open();
    }
}

#[test]
fn a_patch_takes_only_its_own_space_until_the_chunk_is_written_whole() {
    let scratch = Scratch::new("space");
    let db = scratch.open();
    let mut data = vec![1; CONFIG.max_chunk as usize];
    let mut chunk = db.put(id(0), ChunkVer(1), &data).unwrap();
    let whole = db.space().used;
    for n in 1..=MAX_LAYERS as u32 + 1 {
        let changes = [(n * 9000, &[n as u8 + 1; 4096][..])];
        chunk = db
            .put_patch(id(0), &patch(&chunk, &data, &changes))
            .unwrap();
        apply(&mut data, &changes);
        let layers = n % (MAX_LAYERS as u32 + 1);
        assert_eq!(chunk.layers(), layers as usize);
        assert_eq!(db.space().used, whole + u64::from(layers * PAGE));
    }
    assert_eq!(chunk.read().unwrap(), data);
}

#[test]
fn a_patch_of_anything_but_its_base_is_refused() {
    let scratch = Scratch::new("refused");
    let db = scratch.open();
    let data = vec![1; 50_000];
    let chunk = db.put(id(0), ChunkVer(3), &data).unwrap();
    let changes = [(5, &b"abc"[..]), (100, b"def")];
    let good = patch(&chunk, &data, &changes);
    let refused = |patch: Patch, code| {
        let results = [
            db.put_patch(id(0), &patch).map(drop),
            db.stage_patch(id(0), &patch).map(drop),
            db.prepare_patch(&id(0), &patch).map(drop),
        ];
        for result in results {
            assert_eq!(result.unwrap_err().code(), code, "{patch:?}");
        }
    };
    let base = ChunkVer(2);
    refused(Patch { base, ..good }, StatusCode::VersionMismatch);
    let base_checksum = 7;
    refused(
        Patch {
            base_checksum,
            ..good
        },
        StatusCode::VersionMismatch,
    );
    let len = good.len + 1;
    refused(Patch { len, ..good }, StatusCode::InvalidArgument);
    let backwards: &[(u32, &[u8])] = &[changes[1], changes[0]];
    let overlapping: &[(u32, &[u8])] = &[(5, b"abc"), (7, b"def")];
    let gap: &[(u32, &[u8])] = &[(50_001, b"abc")];
    let far: &[(u32, &[u8])] = &[(u32::MAX, b"abc")];
    for changes in [
        backwards,
        overlapping,
        gap,
        far,
        &[],
        &[(5, b"")],
        &[(1, &b"a"[..]); 3],
    ] {
        refused(Patch { changes, ..good }, StatusCode::InvalidArgument);
    }
    assert_eq!(
        db.put_patch(id(1), &good).unwrap_err().code(),
        StatusCode::NotFound
    );
    // Data sent ahead for a version that was replaced since.
    let ahead = db.prepare_patch(&id(0), &good).unwrap();
    db.put(id(0), ChunkVer(4), &data[1..]).unwrap();
    let late = db.put_prepared(ahead).unwrap_err();
    assert_eq!(late.code(), StatusCode::VersionMismatch);
    drop(chunk);
    assert_eq!(db.used_slots(), 1);
    assert_eq!(db.get(&id(0)).unwrap().read().unwrap(), data[1..]);
}

#[test]
fn damage_below_a_patch_stays_visible_and_can_be_repaired() {
    let scratch = Scratch::new("damage");
    let db = scratch.open();
    let mut data = vec![1; 100_000];
    let chunk = db.put(id(0), ChunkVer(1), &data).unwrap();
    let sums = chunk.block_sums(&data).unwrap();
    // One byte of the second block.
    let file = &db.storage.file;
    file.write_all_at(b"x", chunk.base.offset + BLOCK as u64 + 9)
        .unwrap();
    let changes = [(BLOCK as u32 + 100, &[2; 10][..])];
    let error = chunk.patched_sums(&sums, &changes).unwrap_err();
    assert_eq!(error.code(), StatusCode::ChecksumMismatch);
    // The head may have an intact copy and so know the result.
    let base = chunk.meta().clone();
    let mut new = data.clone();
    apply(&mut new, &changes);
    let good = Patch {
        base: base.version,
        base_checksum: base.checksum,
        version: ChunkVer(2),
        len: base.len,
        checksum: crc32c(&new),
        changes: &changes,
    };
    let chunk = db.stage_patch(id(0), &good).unwrap();
    data = new;
    assert_eq!(
        chunk.read().unwrap_err().code(),
        StatusCode::ChecksumMismatch
    );
    let sums = Chunk::block_sums(&chunk, &data).unwrap();
    assert!(chunk.read_blocks(&sums, BLOCK..BLOCK + 1).is_err());
    assert_eq!(chunk.read_blocks(&sums, 0..1).unwrap().1, data[..BLOCK]);
    let chunk = db.commit_from(&id(0), ChunkVer(2), &data).unwrap();
    assert_eq!((chunk.layers(), chunk.read().unwrap()), (0, data));
}

/// Pieces that io_uring reads together give the same bytes as one by one, and
/// damage in any of them makes it decline.
#[cfg(all(target_os = "linux", feature = "io-uring"))]
#[test]
fn direct_reads_of_patched_chunks_agree_with_the_others() {
    let scratch = Scratch::new("direct");
    let db = scratch.open();
    let runtime = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let mut data: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
    let mut chunk = db.put(id(0), ChunkVer(1), &data).unwrap();
    if !chunk.has_direct_reads() {
        eprintln!("direct reads are not available here");
        return;
    }
    for n in 0..MAX_LAYERS {
        let new = vec![n as u8; 1 + rng.below(5000)];
        // Some overlap, one extends the chunk.
        let at = [
            data.len() - 50,
            40_000 + rng.below(6000),
            9 + rng.below(90_000),
        ][n.min(2)];
        let changes = [(0, &new[..1]), (at as u32, &new[..])];
        chunk = db
            .put_patch(id(0), &patch(&chunk, &data, &changes))
            .unwrap();
        apply(&mut data, &changes);
        assert_eq!(chunk.layers(), n + 1);
        assert_eq!(runtime.block_on(chunk.read_direct()).unwrap(), data);
        let sums = chunk.block_sums(&data).unwrap();
        for _ in 0..50 {
            let start = rng.below(data.len());
            let range = start..start + rng.below(data.len() - start) + 1;
            let read = chunk.read_blocks_direct(&sums, range.clone());
            let direct = runtime.block_on(read).unwrap();
            assert_eq!(direct, chunk.read_blocks(&sums, range).unwrap());
        }
    }
    // More readers than buffers, each with many pieces.
    runtime.block_on(async {
        let reads = (0..600).map(|_| {
            let chunk = chunk.clone();
            tokio::spawn(async move { chunk.read_direct().await })
        });
        for read in reads.collect::<Vec<_>>() {
            assert_eq!(read.await.unwrap().unwrap(), data);
        }
    });
    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .open(scratch.0.join("extents.bin"))
        .unwrap();
    for (at, len) in chunk.meta().extents() {
        let at = CONFIG.offset(at) + u64::from(len) - 1;
        let mut old = [0];
        file.read_exact_at(&mut old, at).unwrap();
        file.write_all_at(&[!old[0]], at).unwrap();
        // The last byte of a layer can be hidden by a later one.
        let direct = runtime.block_on(chunk.read_direct());
        assert_eq!(direct.is_some(), chunk.read().is_ok());
        file.write_all_at(&old, at).unwrap();
    }
}
