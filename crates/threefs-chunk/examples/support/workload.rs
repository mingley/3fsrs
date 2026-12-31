//! Closed-loop workload shared, byte for byte, by the 3fsrs and upstream
//! drivers. Each thread owns a disjoint set of keys and replaces whole values.
//! Every returned write is durable. Every read checks CRC32C inside the timed
//! section. Contents are compared with the expected version outside it.

use std::path::{Path, PathBuf};
use std::sync::Barrier;
use std::time::{Duration, Instant};

pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Each method returns only after the change would survive losing the kernel.
pub trait Store: Sync {
    type Scratch;
    fn scratch(&self, size: usize) -> Self::Scratch;
    /// Replace a value with a single durable commit.
    fn put(&self, key: u64, version: u32, data: &[u8]) -> Result<(), Error>;
    /// Durably prepare, then durably commit, as a chain replica does.
    fn stage_commit(&self, key: u64, version: u32, data: &[u8]) -> Result<(), Error>;
    /// Return verified bytes borrowed from the scratch space.
    fn read<'a>(&self, key: u64, scratch: &'a mut Self::Scratch) -> Result<&'a [u8], Error>;
}

pub struct Args {
    pub root: PathBuf,
    pub size: usize,
    pub threads: usize,
    pub keys: usize,
    pub millis: u64,
    /// `buffered` or `direct`, for reads.
    pub direct_reads: bool,
}

impl Args {
    pub fn parse() -> Result<Self, Error> {
        let args: Vec<String> = std::env::args().skip(1).collect();
        let [root, size, threads, keys, millis, reads] = &args[..] else {
            return Err("usage: ROOT BYTES THREADS KEYS_PER_THREAD MILLIS buffered|direct".into());
        };
        let args = Self {
            root: root.into(),
            size: size.parse()?,
            threads: threads.parse()?,
            keys: keys.parse()?,
            millis: millis.parse()?,
            direct_reads: match reads.as_str() {
                "buffered" => false,
                "direct" => true,
                _ => return Err("reads must be buffered or direct".into()),
            },
        };
        if !(4096..=4 << 20).contains(&args.size)
            || !args.size.is_power_of_two()
            || !(1..=256).contains(&args.threads)
            || !(1..=65536).contains(&args.keys)
            || args.millis == 0
        {
            return Err("argument out of range".into());
        }
        // Never reuse or remove a directory that already existed.
        std::fs::create_dir(&args.root)?;
        Ok(args)
    }

    pub fn cleanup(root: &Path) -> Result<(), Error> {
        Ok(std::fs::remove_dir_all(root)?)
    }
}

const ALIGN: usize = 4096;

/// Page-aligned storage without unsafe code. Both engines get aligned input.
struct Payload(Vec<u8>, usize, usize);

impl Payload {
    fn new(size: usize, seed: u64) -> Self {
        let mut bytes = vec![0; size + ALIGN];
        let mut state = seed | 1;
        // The content must not depend on where the allocator placed the buffer.
        let start = bytes.as_ptr().align_offset(ALIGN);
        for word in bytes[start..start + size].as_chunks_mut::<8>().0 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            *word = state.to_le_bytes();
        }
        Self(bytes, start, size)
    }

    /// Mark every 4 KiB block, so a torn or mixed value cannot compare equal.
    fn stamp(&mut self, key: u64, version: u32) -> &[u8] {
        let data = &mut self.0[self.1..self.1 + self.2];
        for block in data.chunks_mut(ALIGN) {
            block[..8].copy_from_slice(&key.to_le_bytes());
            block[8..12].copy_from_slice(&version.to_le_bytes());
        }
        data
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Fill,
    Put,
    StageCommit,
    Read,
    Check,
}

fn worker<S: Store>(
    store: &S,
    args: &Args,
    thread: usize,
    versions: &mut [u32],
    phase: Phase,
    start: &Barrier,
) -> Result<(Vec<Duration>, Instant), Error> {
    let mut payload = Payload::new(args.size, 0x9e37_79b9_7f4a_7c15);
    let mut scratch = store.scratch(args.size);
    let mut samples = Vec::new();
    let mut rng = thread as u64 + 1;
    start.wait();
    let deadline = Instant::now() + Duration::from_millis(args.millis);
    let every_key = matches!(phase, Phase::Fill | Phase::Check);
    for step in 0.. {
        if (every_key && step == args.keys) || (!every_key && Instant::now() >= deadline) {
            break;
        }
        let slot = if phase == Phase::Read {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            (rng % args.keys as u64) as usize
        } else {
            step % args.keys
        };
        let key = ((thread as u64) << 32) | slot as u64;
        if matches!(phase, Phase::Read | Phase::Check) {
            let begin = Instant::now();
            let data = store.read(key, &mut scratch)?;
            samples.push(begin.elapsed());
            if data != payload.stamp(key, versions[slot]) {
                return Err(format!("wrong contents for key {key:#x}").into());
            }
        } else {
            let version = versions[slot] + 1;
            let data = payload.stamp(key, version);
            let begin = Instant::now();
            if phase == Phase::StageCommit {
                store.stage_commit(key, version, data)?;
            } else {
                store.put(key, version, data)?;
            }
            samples.push(begin.elapsed());
            versions[slot] = version;
        }
    }
    Ok((samples, Instant::now()))
}

fn run_phase<S: Store>(
    store: &S,
    args: &Args,
    versions: &mut [Vec<u32>],
    phase: Phase,
) -> Result<(Vec<Duration>, f64), Error> {
    let barrier = Barrier::new(args.threads + 1);
    std::thread::scope(|scope| {
        let workers: Vec<_> = versions
            .iter_mut()
            .enumerate()
            .map(|(thread, versions)| {
                let barrier = &barrier;
                scope.spawn(move || worker(store, args, thread, versions, phase, barrier))
            })
            .collect();
        barrier.wait();
        let begin = Instant::now();
        let mut samples = Vec::new();
        let mut end = begin;
        for worker in workers {
            let (part, done) = worker.join().expect("worker panicked")?;
            samples.extend(part);
            end = end.max(done);
        }
        Ok((samples, (end - begin).as_secs_f64()))
    })
}

fn report(engine: &str, name: &str, args: &Args, mut samples: Vec<Duration>, seconds: f64) {
    samples.sort_unstable();
    let us = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
    let rate = samples.len() as f64 / seconds;
    println!(
        "{engine},{name},{},{},{},{rate:.0},{:.1},{:.1},{:.1},{:.1}",
        args.size,
        args.threads,
        samples.len(),
        rate * args.size as f64 / 1_048_576.0,
        us(50),
        us(99),
        us(100),
    );
}

pub const HEADER: &str = "engine,phase,bytes,threads,ops,ops_s,MiB_s,p50_us,p99_us,max_us";

pub fn run<S: Store>(engine: &str, store: &S, args: &Args) -> Result<(), Error> {
    let mut versions = vec![vec![0; args.keys]; args.threads];
    run_phase(store, args, &mut versions, Phase::Fill)?;
    let reads = if args.direct_reads {
        "read_direct"
    } else {
        "read_buffered"
    };
    for (phase, name) in [
        (Phase::Put, "put"),
        (Phase::StageCommit, "stage_commit"),
        (Phase::Read, reads),
    ] {
        if phase == Phase::Read {
            // Direct writes leave the page cache cold and buffered ones leave
            // it warm. Read every key once so that both engines start equal.
            run_phase(store, args, &mut versions, Phase::Check)?;
        }
        let (samples, seconds) = run_phase(store, args, &mut versions, phase)?;
        report(engine, name, args, samples, seconds);
    }
    run_phase(store, args, &mut versions, Phase::Check)?;
    Ok(())
}
