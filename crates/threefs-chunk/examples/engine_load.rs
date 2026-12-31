//! Closed-loop durable writes and verified reads on the local chunk engine.
//! The driver in `bench/upstream` runs the same workload on the pinned
//! DeepSeek engine in a separate process. See `docs/ENGINE_COMPARISON.md`.

#[path = "support/workload.rs"]
mod workload;

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{ChunkId, ChunkVer};
use workload::{Args, Error, Store};

struct Local(ChunkEngine);

fn id(key: u64) -> ChunkId {
    ChunkId::new(key.to_be_bytes())
}

impl Store for Local {
    type Scratch = Vec<u8>;

    fn scratch(&self, size: usize) -> Vec<u8> {
        vec![0; size]
    }

    fn put(&self, key: u64, version: u32, data: &[u8]) -> Result<(), Error> {
        self.0.put(id(key), ChunkVer(version), data)?;
        Ok(())
    }

    fn stage_commit(&self, key: u64, version: u32, data: &[u8]) -> Result<(), Error> {
        self.0.stage(id(key), ChunkVer(version), data)?;
        self.0.commit(&id(key), ChunkVer(version))?;
        Ok(())
    }

    fn read<'a>(&self, key: u64, scratch: &'a mut Vec<u8>) -> Result<&'a [u8], Error> {
        self.0.get(&id(key))?.read_into(scratch)?;
        Ok(scratch)
    }
}

fn main() -> Result<(), Error> {
    let args = Args::parse()?;
    if args.direct_reads {
        // Checked after the shared parser has created the directory.
        Args::cleanup(&args.root)?;
        return Err("this engine only has buffered reads".into());
    }
    // Room for the live set, plus one replacement in flight per thread.
    let slots = args.threads * (args.keys + 2);
    let mut config = EngineConfig {
        max_chunk: args.size as u32,
        regions: 2,
    };
    let slots_per_region = config.region_size() as usize / args.size;
    config.regions += slots.div_ceil(slots_per_region) as u32;
    let engine = Local(ChunkEngine::open_with_config(&args.root, config)?);
    println!("{}", workload::HEADER);
    workload::run("3fsrs", &engine, &args)?;
    drop(engine);
    Args::cleanup(&args.root)
}
