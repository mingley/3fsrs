//! cargo run --release --locked -p threefs-chunk --example patch_bench -- DIR [threads]
//! Durable 4 KiB overwrites of 512 KiB chunks, as patches and with whole chunks.
//! Then verified random reads of 4 KiB and of whole chunks, in memory, of chunks
//! without layers and with as many as there can be. Everything read is compared
//! with a checksum by the engine. DIR must not exist and is removed.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use threefs_chunk::{BlockSums, ChunkEngine, EngineConfig, MAX_LAYERS, Patch};
use threefs_core::{ChunkId, ChunkVer, Result};

const SIZE: usize = 512 << 10;
const CHUNKS: usize = 16;
const TIME: Duration = Duration::from_secs(2);

/// Runs `work(thread, turn)` until the time is up and prints the rate.
fn measure(name: &str, threads: usize, work: impl Fn(usize, usize) + Sync) {
    let (stop, count) = (AtomicBool::new(false), AtomicU64::new(0));
    let begin = Instant::now();
    thread::scope(|scope| {
        for t in 0..threads {
            let (work, stop, count) = (&work, &stop, &count);
            scope.spawn(move || {
                let mut turn = 0;
                while !stop.load(Ordering::Relaxed) {
                    work(t, turn);
                    turn += 1;
                }
                count.fetch_add(turn as u64, Ordering::Relaxed);
            });
        }
        thread::sleep(TIME);
        stop.store(true, Ordering::Relaxed);
    });
    let rate = count.into_inner() as f64 / begin.elapsed().as_secs_f64();
    println!("{name:32} {rate:>10.0}/s");
}

fn offset(thread: usize, turn: usize) -> usize {
    let mixed = (thread * 7919 + turn).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (mixed >> 40) % (SIZE - 4096)
}

/// One more 4 KiB overwrite. Returns the new table.
fn patch(db: &ChunkEngine, id: &ChunkId, sums: &BlockSums, at: usize) -> Result<BlockSums> {
    let chunk = db.get(id)?;
    let data = [at as u8; 4096];
    let changes = [(at as u32, &data[..])];
    let new = chunk.patched_sums(sums, &changes)?;
    let patch = Patch {
        base: chunk.meta().version,
        base_checksum: chunk.meta().checksum,
        version: ChunkVer(chunk.meta().version.get() + 1),
        len: SIZE as u32,
        checksum: new.checksum(),
        changes: &changes,
    };
    db.put_patch(id.clone(), &patch)?;
    Ok(new)
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let dir = PathBuf::from(args.next().expect("usage: patch_bench DIR [threads]"));
    let threads = args.next().map_or(16, |n| n.parse().expect("threads"));
    assert!(!dir.exists(), "{} exists", dir.display());
    let db =
        ChunkEngine::open_with_config(&dir, EngineConfig::with_capacity(SIZE as u32, 8 << 30)?)?;
    let id = |kind: u8, n: usize| ChunkId::new([kind, n as u8]);
    let whole = vec![1; SIZE];
    for t in 0..threads {
        db.put(id(0, t), ChunkVer(1), &whole)?;
        db.put(id(1, t), ChunkVer(1), &whole)?;
    }
    measure("overwrite 4 KiB, whole chunks", threads, |t, turn| {
        let mut data = db.get(&id(0, t)).unwrap().read().unwrap();
        let at = offset(t, turn);
        data[at..at + 4096].fill(turn as u8);
        db.put(id(0, t), ChunkVer(turn as u32 + 2), &data).unwrap();
    });
    let tables: Vec<_> = (0..threads)
        .map(|t| db.get(&id(1, t)).unwrap().block_sums(&whole).unwrap())
        .map(std::sync::Mutex::new)
        .collect();
    measure("overwrite 4 KiB, patches", threads, |t, turn| {
        let mut sums = tables[t].lock().unwrap();
        *sums = patch(&db, &id(1, t), &sums, offset(t, turn)).unwrap();
    });
    for layers in [0, MAX_LAYERS] {
        let chunks: Vec<_> = (0..CHUNKS)
            .map(|n| {
                let id = id(2 + layers as u8, n);
                let chunk = db.put(id.clone(), ChunkVer(1), &whole)?;
                let mut sums = chunk.block_sums(&whole).expect("just written");
                for layer in 0..layers {
                    sums = patch(&db, &id, &sums, offset(n, layer))?;
                }
                let chunk = db.get(&id)?;
                assert_eq!(chunk.layers(), layers);
                Ok((chunk, sums))
            })
            .collect::<Result<_>>()?;
        measure(
            &format!("read 4 KiB, {layers} layers"),
            threads,
            |t, turn| {
                let (chunk, sums) = &chunks[(t + turn) % CHUNKS];
                let at = offset(t, turn);
                chunk.read_blocks(sums, at..at + 4096).unwrap();
            },
        );
        measure(
            &format!("read 512 KiB, {layers} layers"),
            threads,
            |t, turn| {
                chunks[(t + turn) % CHUNKS].0.read().unwrap();
            },
        );
    }
    drop(db);
    std::fs::remove_dir_all(&dir)?;
    Ok(())
}
