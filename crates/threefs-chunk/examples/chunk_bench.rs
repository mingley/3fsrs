//! Single-threaded local chunk microbenchmark. A full first group forces each
//! copy-on-write update into group 1. The only free slot in group 0 is then
//! the destination of one verified compaction move. Reads are warm buffered
//! get + read operations. The engine's checksum checks stay on throughout.
//!
//! CSV rates use the sum of time inside each operation. They exclude data
//! generation, warmup, explicit comparisons and reopen verification. Bytes
//! count logical payload once per operation, including for a relocation.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use threefs_chunk::{CHUNKS_PER_GROUP, ChunkEngine, EngineConfig};
use threefs_core::{ChunkId, ChunkVer, Result};

const WARMUP: usize = 8;

fn key(index: usize) -> ChunkId {
    ChunkId::new((index as u32).to_be_bytes())
}

// Make stale versions, swapped keys and partial overwrites distinguishable.
fn payload(index: usize, version: u32, size: usize) -> Vec<u8> {
    let mut data = vec![0; size];
    let mut state = ((index as u64) << 32) | u64::from(version);
    for word in data.as_chunks_mut::<8>().0 {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        *word = state.to_le_bytes();
    }
    data
}

fn timed<T>(samples: &mut Vec<Duration>, op: impl FnOnce() -> Result<T>) -> Result<T> {
    let start = Instant::now();
    let value = op()?;
    samples.push(start.elapsed());
    Ok(value)
}

fn report(name: &str, size: usize, warmup: usize, samples: &mut [Duration]) {
    let measured = &mut samples[warmup..];
    let n = measured.len();
    measured.sort_unstable();
    let seconds = measured.iter().sum::<Duration>().as_secs_f64();
    let rate = n as f64 / seconds;
    let mib_s = rate * size as f64 / 1048576.0;
    let us = |p: usize| measured[(n * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
    println!(
        "{name},{size},{warmup},{n},{seconds:.6},{rate:.1},{mib_s:.2},{:.2},{:.2},{:.2},{:.2}",
        us(50),
        us(95),
        us(99),
        us(100)
    );
}

fn run(root: &Path, cycles: usize, size: usize) -> Result<()> {
    let open = || {
        ChunkEngine::open_with_config(
            root,
            EngineConfig {
                slot_size: size as u32,
                groups: 2,
            },
        )
    };
    let engine = open()?;
    let mut versions = [1; CHUNKS_PER_GROUP];
    let mut fresh = Vec::with_capacity(CHUNKS_PER_GROUP);
    for (i, &version) in versions.iter().enumerate() {
        let data = payload(i, version, size);
        let id = key(i);
        let chunk = timed(&mut fresh, || engine.put(id, ChunkVer(version), &data))?;
        assert_eq!(chunk.meta().position.group, 0);
        assert_eq!(usize::from(chunk.meta().position.slot), i);
        assert!(chunk.read()? == data, "new chunk {i} mismatch");
    }
    assert_eq!(engine.used_slots(), CHUNKS_PER_GROUP);

    let mut overwrite = Vec::with_capacity(cycles + WARMUP);
    let mut compact = Vec::with_capacity(cycles + WARMUP);
    let mut read = Vec::with_capacity(cycles + WARMUP);
    for step in 0..cycles + WARMUP {
        let i = step % CHUNKS_PER_GROUP;
        versions[i] += 1;
        let version = ChunkVer(versions[i]);
        let data = payload(i, versions[i], size);
        let id = key(i);
        let chunk = timed(&mut overwrite, || engine.put(id, version, &data))?;
        assert_eq!(chunk.meta().position.group, 1);
        drop(chunk);

        let moved = timed(&mut compact, || engine.compact_once())?;
        assert_eq!(moved, 1, "each compaction must move exactly one chunk");
        let id = key(i);
        let (chunk, bytes) = timed(&mut read, || {
            let chunk = engine.get(&id)?;
            let data = chunk.read()?;
            Ok((chunk, data))
        })?;
        assert_eq!(chunk.meta().position.group, 0);
        assert_eq!(usize::from(chunk.meta().position.slot), i);
        assert_eq!(chunk.meta().version, version);
        assert!(bytes == data, "relocated chunk {i} mismatch");
        assert_eq!(engine.used_slots(), CHUNKS_PER_GROUP);
    }

    drop(engine);
    let reopened = open()?;
    assert_eq!(reopened.used_slots(), CHUNKS_PER_GROUP);
    for (i, &version) in versions.iter().enumerate() {
        let chunk = reopened.get(&key(i))?;
        assert_eq!(chunk.meta().version, ChunkVer(version));
        assert!(
            chunk.read()? == payload(i, version, size),
            "reopened chunk {i} mismatch"
        );
    }

    println!(
        "operation,bytes,warmup,samples,timed_s,ops_s,logical_MiB_s,p50_us,p95_us,p99_us,max_us"
    );
    report("allocate_put", size, 0, &mut fresh);
    report("cow_overwrite", size, WARMUP, &mut overwrite);
    report("compact_one", size, WARMUP, &mut compact);
    report("get_read", size, WARMUP, &mut read);
    Ok(())
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let cycles: usize = args.next().map(|s| s.parse()).transpose()?.unwrap_or(128);
    let size: usize = args.next().map(|s| s.parse()).transpose()?.unwrap_or(4096);
    if args.next().is_some()
        || !(1..=100_000).contains(&cycles)
        || !(4096..=1_048_576).contains(&size)
        || !size.is_power_of_two()
    {
        return Err(
            "usage: chunk_bench [cycles 1..100000] [bytes 4096..1048576, power of two]".into(),
        );
    }

    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts");
    fs::create_dir_all(&artifacts)?;
    let root = artifacts.join(format!("chunk-bench-{}", std::process::id()));
    // Never open or delete a pre-existing directory.
    fs::create_dir(&root)?;
    run(&root, cycles, size)?;
    fs::remove_dir_all(&root)?;
    Ok(())
}
