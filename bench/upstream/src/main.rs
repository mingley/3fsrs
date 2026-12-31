//! Runs the shared workload on the pinned DeepSeek 3FS chunk engine.
//! Writes use the server's durable sequence: direct data I/O, then a
//! synchronous RocksDB write for each persist and commit step.

#[path = "../../../crates/threefs-chunk/examples/support/workload.rs"]
mod workload;

use chunk_engine::{
    AlignedBuffer, Engine, EngineConfig, RocksDBMetrics, Size, UpdateReq, create_aligned_vec,
};
use workload::{Args, Error, Store};

struct Upstream {
    engine: Engine,
    direct_reads: bool,
}

impl Upstream {
    fn write(&self, key: u64, data: &[u8], sync_persist: bool) -> Result<(), Error> {
        let mut request = UpdateReq {
            length: data.len() as u32,
            data: data.as_ptr() as u64,
            is_put: true,
            // The engine computes the CRC once instead of also checking ours.
            without_checksum: true,
            ..Default::default()
        };
        let chunk = self
            .engine
            .update_chunk(&key.to_be_bytes(), &mut request)
            .map_err(|e| e.to_string())?;
        let mut metrics = RocksDBMetrics::default();
        self.engine
            .persist_chunks(&[&chunk], sync_persist, &mut metrics)
            .map_err(|e| e.to_string())?;
        self.engine
            .commit_chunk(chunk, true)
            .map_err(|e| e.to_string())?;
        Ok(())
    }
}

impl Store for Upstream {
    type Scratch = AlignedBuffer;

    fn scratch(&self, size: usize) -> AlignedBuffer {
        create_aligned_vec(Size::from(size))
    }

    fn put(&self, key: u64, _: u32, data: &[u8]) -> Result<(), Error> {
        self.write(key, data, false)
    }

    fn stage_commit(&self, key: u64, _: u32, data: &[u8]) -> Result<(), Error> {
        self.write(key, data, true)
    }

    fn read<'a>(&self, key: u64, scratch: &'a mut AlignedBuffer) -> Result<&'a [u8], Error> {
        let chunk = self
            .engine
            .get(&key.to_be_bytes())
            .map_err(|e| e.to_string())?
            .ok_or("missing chunk")?;
        chunk
            .pread(scratch, 0, !self.direct_reads)
            .map_err(|e| e.to_string())?;
        if crc_fast::crc32_iscsi(scratch) != chunk.meta().checksum {
            return Err("checksum mismatch".into());
        }
        Ok(scratch)
    }
}

fn main() -> Result<(), Error> {
    let args = Args::parse()?;
    let engine = Engine::open(&EngineConfig {
        path: args.root.clone(),
        create: true,
        prefix_len: 4,
        max_background_jobs: 8,
        ..Default::default()
    })
    .map_err(|e| e.to_string())?;
    engine.start_allocate_workers(2);
    let store = Upstream {
        engine,
        direct_reads: args.direct_reads,
    };
    println!("{}", workload::HEADER);
    workload::run("deepseek", &store, &args)?;
    store.engine.stop_and_join();
    drop(store);
    Args::cleanup(&args.root)
}
