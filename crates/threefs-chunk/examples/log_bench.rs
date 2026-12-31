//! Metadata log length, reopen time and write latency under sustained
//! overwrites. Values are small, so the log is the work that matters.
//!
//! Arguments: new directory, live keys, durable overwrites, threads.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use threefs_chunk::{CHUNKS_PER_GROUP, ChunkEngine, EngineConfig};
use threefs_core::{ChunkId, ChunkVer};

type Error = Box<dyn std::error::Error>;

const BYTES: usize = 64;

fn id(key: usize) -> ChunkId {
    ChunkId::new((key as u64).to_be_bytes())
}

/// Put `count` values round-robin over `keys`. Return rate and latencies in us.
fn overwrite(db: &ChunkEngine, keys: usize, first: usize, count: usize, threads: usize) -> String {
    let next = AtomicUsize::new(first);
    let samples = Mutex::new(Vec::new());
    let begin = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                let mut own = Vec::new();
                loop {
                    let n = next.fetch_add(1, Ordering::Relaxed);
                    if n >= first + count {
                        break;
                    }
                    let start = Instant::now();
                    let version = ChunkVer((n / keys + 1) as u32);
                    db.put(id(n % keys), version, &[n as u8; BYTES]).unwrap();
                    own.push(start.elapsed().as_secs_f64() * 1e6);
                }
                samples.lock().unwrap().extend(own);
            });
        }
    });
    let rate = count as f64 / begin.elapsed().as_secs_f64();
    let mut samples = samples.into_inner().unwrap();
    samples.sort_unstable_by(f64::total_cmp);
    let at = |share: f64| samples[((samples.len() - 1) as f64 * share) as usize];
    format!(
        "{rate:.0},{:.0},{:.0},{:.0},{:.0}",
        at(0.5),
        at(0.99),
        at(0.999),
        at(1.0)
    )
}

fn main() -> Result<(), Error> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [root, keys, overwrites, threads] = args.as_slice() else {
        return Err("expected DIRECTORY KEYS OVERWRITES THREADS".into());
    };
    let root = std::path::PathBuf::from(root);
    let (keys, overwrites, threads): (usize, usize, usize) =
        (keys.parse()?, overwrites.parse()?, threads.parse()?);
    if keys <= threads || threads == 0 {
        return Err("need more keys than threads".into());
    }
    std::fs::create_dir(&root)?;
    let config = EngineConfig {
        slot_size: BYTES as u32,
        groups: (keys + threads).div_ceil(CHUNKS_PER_GROUP) as u32 + 1,
    };
    let db = ChunkEngine::open_with_config(&root, config)?;
    overwrite(&db, keys, 0, keys, threads);
    let writes = overwrite(&db, keys, keys, overwrites, threads);
    drop(db);
    let log = std::fs::metadata(root.join("metadata.wal"))?.len();
    let mut opens = Vec::new();
    for _ in 0..5 {
        let begin = Instant::now();
        let db = ChunkEngine::open_with_config(&root, config)?;
        opens.push(begin.elapsed().as_secs_f64() * 1e3);
        assert_eq!(db.used_slots(), keys);
    }
    opens.sort_unstable_by(f64::total_cmp);
    println!("keys,overwrites,threads,ops_s,p50_us,p99_us,p999_us,max_us,log_bytes,open_ms");
    println!(
        "{keys},{overwrites},{threads},{writes},{log},{:.1}",
        opens[2]
    );
    std::fs::remove_dir_all(&root)?;
    Ok(())
}
