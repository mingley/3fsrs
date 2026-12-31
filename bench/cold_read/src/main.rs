//! Compares ways to serve cold reads: a blocking pool with buffered or direct
//! I/O, and io_uring with registered buffers. See docs/COLD_READ_EXPERIMENT.md.

#[cfg(not(target_os = "linux"))]
compile_error!("this experiment needs Linux");

mod arena;
mod readers;
mod ring;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use arena::Arena;
use readers::{Extent, Reader, open};
use ring::Ring;
use threefs_core::crc32c;

type Result<T, E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

const VARIANTS: [&str; 5] = [
    "pool-buffered",
    "pool-direct",
    "uring",
    "uring-local",
    "hybrid",
];
/// A warm run cycles over this much of the file, read once beforehand.
const WARM_BYTES: usize = 1 << 30;
const SIZES: [usize; 3] = [4 << 10, 64 << 10, 512 << 10];
const WORKERS: usize = 4;
const WARMUP: Duration = Duration::from_millis(300);
const HEADER: &str = "round,variant,bytes,depth,iops,p50_us,p99_us,max_us,\
                      process_cpu_us,system_cpu_us,device_bytes";

fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["prepare", path, gib] => prepare(Path::new(path), gib.parse()?),
        ["run", path, state, variant, bytes, depth, ms] => {
            let ms = Duration::from_millis(ms.parse()?);
            let (bytes, depth) = (bytes.parse()?, depth.parse()?);
            run(Path::new(path), state, variant, bytes, depth, ms)
        }
        ["matrix", path, state, variants, depths, rounds, ms] => {
            let variants: Vec<_> = variants.split(',').collect();
            let depths: Vec<_> = depths.split(',').collect();
            matrix(path, state, &variants, &depths, rounds.parse()?, ms)
        }
        ["summary", csv] => summary(Path::new(csv)),
        _ => Err(
            "usage: prepare FILE GIB | run FILE cold|warm VARIANT BYTES DEPTH MS | \
                  matrix FILE cold|warm VARIANTS DEPTHS ROUNDS MS | summary CSV"
                .into(),
        ),
    }
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

fn checksums(path: &Path, bytes: usize) -> PathBuf {
    path.with_extension(format!("{bytes}.crc"))
}

/// Write incompressible data, and the CRC32C of every value of each size.
fn prepare(path: &Path, gib: u64) -> Result<()> {
    let mut random = Random(42);
    let mut file = File::create_new(path)?;
    let mut sums: Vec<_> = SIZES.iter().map(|_| Vec::new()).collect();
    let mut block = vec![0; 1 << 20];
    for _ in 0..gib << 10 {
        for word in block.as_chunks_mut::<8>().0 {
            *word = random.next().to_le_bytes();
        }
        for (size, sums) in SIZES.iter().zip(&mut sums) {
            for value in block.chunks_exact(*size) {
                sums.extend(crc32c(value).to_le_bytes());
            }
        }
        file.write_all(&block)?;
    }
    file.sync_all()?;
    for (size, sums) in SIZES.iter().zip(sums) {
        fs::write(checksums(path, *size), sums)?;
    }
    Ok(())
}

/// Every value once, in random order, so no read can hit an earlier one.
fn extents(path: &Path, bytes: usize) -> Result<Vec<Extent>> {
    let mut extents: Vec<_> = fs::read(checksums(path, bytes))?
        .as_chunks()
        .0
        .iter()
        .enumerate()
        .map(|(i, crc)| Extent {
            offset: (i * bytes) as u64,
            len: bytes,
            crc: u32::from_le_bytes(*crc),
        })
        .collect();
    let mut random =
        Random(Instant::now().elapsed().as_nanos() as u64 ^ u64::from(std::process::id()));
    for i in (1..extents.len()).rev() {
        extents.swap(i, (random.next() % (i as u64 + 1)) as usize);
    }
    Ok(extents)
}

#[derive(Default)]
struct Workload {
    extents: Vec<Extent>,
    repeat: bool,
    next: AtomicUsize,
    recording: AtomicBool,
    stop: AtomicBool,
}

impl Workload {
    fn next(&self) -> Option<Extent> {
        if self.stop.load(Ordering::Relaxed) {
            return None;
        }
        let next = self.next.fetch_add(1, Ordering::Relaxed);
        if !self.repeat {
            assert!(next < self.extents.len(), "file too small for this run");
        }
        Some(self.extents[next % self.extents.len()])
    }

    fn record(&self, latencies: &mut Vec<u32>, started: Instant) {
        if self.recording.load(Ordering::Relaxed) {
            latencies.push((started.elapsed().as_nanos() / 100) as u32);
        }
    }
}

struct Usage {
    at: Instant,
    process_us: f64,
    system_us: f64,
    device_bytes: u64,
}

impl Usage {
    fn now() -> Result<Self> {
        // SAFETY: all-zero is a valid `rusage`, which is plain integers.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: `usage` is live and writable for the call.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) } != 0 {
            return Err(io::Error::last_os_error().into());
        }
        let us = |t: libc::timeval| t.tv_sec as f64 * 1e6 + t.tv_usec as f64;
        // user nice system idle iowait irq softirq. Interrupt work is not
        // charged to the process, so count the whole machine as well.
        let stat = fs::read_to_string("/proc/stat")?;
        let ticks: Vec<f64> = stat
            .split_whitespace()
            .skip(1)
            .take(7)
            .map(str::parse)
            .collect::<Result<_, _>>()?;
        let busy = ticks[0] + ticks[1] + ticks[2] + ticks[5] + ticks[6];
        // SAFETY: takes no pointers.
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
        // Sectors read from every whole virtual disk.
        let sectors = fs::read_to_string("/proc/diskstats")?
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .filter(|f| f[2] == "vda" || f[2] == "nvme0n1")
            .map(|f| f[5].parse::<u64>())
            .sum::<Result<u64, _>>()?;
        Ok(Self {
            at: Instant::now(),
            process_us: us(usage.ru_utime) + us(usage.ru_stime),
            system_us: busy * 1e6 / hz,
            device_bytes: sectors * 512,
        })
    }
}

fn measure(load: &Workload, time: Duration) -> Result<(Usage, Usage)> {
    thread::sleep(WARMUP);
    let before = Usage::now()?;
    load.recording.store(true, Ordering::Relaxed);
    thread::sleep(time);
    load.recording.store(false, Ordering::Relaxed);
    let after = Usage::now()?;
    load.stop.store(true, Ordering::Relaxed);
    Ok((before, after))
}

/// Drop clean pages so that buffered reads reach the device.
fn drop_caches() -> io::Result<()> {
    fs::write("/proc/sys/vm/drop_caches", "3")
}

fn run(
    path: &Path,
    state: &str,
    variant: &str,
    bytes: usize,
    depth: usize,
    time: Duration,
) -> Result<()> {
    let mut extents = extents(path, bytes)?;
    drop_caches()?;
    let repeat = match state {
        "cold" => false,
        "warm" => {
            extents.retain(|e| e.offset < WARM_BYTES as u64);
            io::copy(
                &mut File::open(path)?.take(WARM_BYTES as u64),
                &mut io::sink(),
            )?;
            true
        }
        _ => return Err("state must be cold or warm".into()),
    };
    let load = Arc::new(Workload {
        extents,
        repeat,
        ..Default::default()
    });
    let (before, after, mut latencies) = if variant == "uring-local" {
        run_local(path, bytes, depth, &load, time)?
    } else {
        run_shared(path, variant, bytes, depth, &load, time)?
    };
    latencies.sort_unstable();
    let ops = latencies.len();
    let at = |q: f64| {
        let rank = (ops as f64 * q).ceil() as usize;
        latencies
            .get(rank.saturating_sub(1))
            .map_or(0.0, |&t| f64::from(t) / 10.0)
    };
    let per_op = |total: f64| total / ops as f64;
    println!(
        "{variant},{bytes},{depth},{:.0},{},{},{},{:.2},{:.2},{:.0}",
        ops as f64 / (after.at - before.at).as_secs_f64(),
        at(0.5),
        at(0.99),
        at(1.0),
        per_op(after.process_us - before.process_us),
        per_op(after.system_us - before.system_us),
        per_op((after.device_bytes - before.device_bytes) as f64),
    );
    Ok(())
}

type Measured = (Usage, Usage, Vec<u32>);

/// Async tasks on a shared runtime, as in the storage service.
fn run_shared(
    path: &Path,
    variant: &str,
    bytes: usize,
    depth: usize,
    load: &Arc<Workload>,
    time: Duration,
) -> Result<Measured> {
    let arena = || Arena::new(depth as u16, bytes);
    let reader = Arc::new(match variant {
        "pool-buffered" => Reader::buffered(path)?,
        "pool-direct" => Reader::direct(path, arena())?,
        "uring" => Reader::uring(path, arena())?,
        "hybrid" => Reader::hybrid(path, arena())?,
        _ => return Err("unknown variant".into()),
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_time()
        .build()?;
    let tasks: Vec<_> = (0..depth)
        .map(|_| {
            let (reader, load) = (Arc::clone(&reader), Arc::clone(load));
            runtime.spawn(async move {
                let mut latencies = Vec::new();
                while let Some(extent) = load.next() {
                    let started = Instant::now();
                    std::hint::black_box(&reader.read(extent).await?[..]);
                    load.record(&mut latencies, started);
                    // A request would now wait for the network. Without this, a
                    // task that never waits keeps the others from running.
                    tokio::task::yield_now().await;
                }
                io::Result::Ok(latencies)
            })
        })
        .collect();
    let (before, after) = measure(load, time)?;
    let mut latencies = Vec::new();
    for task in tasks {
        latencies.extend(runtime.block_on(task)??);
    }
    Ok((before, after, latencies))
}

/// One ring per thread and no handoff: the most a redesign of the service
/// around io_uring could gain.
fn run_local(
    path: &Path,
    bytes: usize,
    depth: usize,
    load: &Arc<Workload>,
    time: Duration,
) -> Result<Measured> {
    let threads = depth.min(WORKERS);
    let threads: Vec<_> = (0..threads)
        .map(|_| {
            let (file, load) = (open(path, true)?, Arc::clone(load));
            let depth = depth / threads;
            Ok(thread::spawn(move || -> Result<Vec<u32>> {
                let arena = Arena::new(depth as u16, bytes);
                let mut ring = Ring::new(file, Arc::clone(&arena))?;
                let mut latencies = Vec::new();
                loop {
                    while let Some(slot) = arena.try_acquire() {
                        let Some(extent) = load.next() else { break };
                        ring.read(slot, extent.offset, extent.len, (extent, Instant::now()));
                    }
                    if ring.live() == 0 {
                        return Ok(latencies);
                    }
                    let mut failed = None;
                    ring.wait(|(extent, started): (Extent, _), slot| {
                        match slot.and_then(|slot| extent.verify(&slot)) {
                            Ok(()) => load.record(&mut latencies, started),
                            Err(e) => failed = Some(e),
                        }
                    })?;
                    if let Some(e) = failed {
                        return Err(e.into());
                    }
                }
            }))
        })
        .collect::<Result<_>>()?;
    let (before, after) = measure(load, time)?;
    let mut latencies = Vec::new();
    for thread in threads {
        latencies.extend(thread.join().map_err(|_| "reader panicked")??);
    }
    Ok((before, after, latencies))
}

/// Each measurement gets its own process. The order rotates every round, so
/// slow spells of a shared disk do not always hit the same variant.
fn matrix(
    path: &str,
    state: &str,
    variants: &[&str],
    depths: &[&str],
    rounds: usize,
    ms: &str,
) -> Result<()> {
    let exe = env::current_exe()?;
    println!("{HEADER}");
    for round in 0..rounds {
        for bytes in SIZES {
            for depth in depths {
                for i in 0..variants.len() {
                    let variant = variants[(i + round) % variants.len()];
                    let mut child = Command::new(&exe)
                        .args(["run", path, state, variant, &bytes.to_string(), depth, ms])
                        .stdout(Stdio::piped())
                        .spawn()?;
                    let mut line = String::new();
                    child.stdout.take().unwrap().read_to_string(&mut line)?;
                    if !child.wait()?.success() {
                        return Err(format!("{variant} failed").into());
                    }
                    print!("{round},{line}");
                }
            }
        }
    }
    Ok(())
}

/// The measured columns of every round of one cell.
type Rounds = Vec<Vec<f64>>;

/// Medians across rounds as Markdown tables, one column per design.
fn summary(csv: &Path) -> Result<()> {
    let text = fs::read_to_string(csv)?;
    let mut cells: BTreeMap<(usize, usize), BTreeMap<usize, Rounds>> = BTreeMap::new();
    for line in text.lines().skip(1) {
        let f: Vec<&str> = line.split(',').collect();
        let variant = VARIANTS
            .iter()
            .position(|v| *v == f[1])
            .ok_or("unknown variant")?;
        let values = f[4..].iter().map(|v| v.parse()).collect::<Result<_, _>>()?;
        let row = cells.entry((f[2].parse()?, f[3].parse()?)).or_default();
        row.entry(variant).or_default().push(values);
    }
    let column = |rounds: &Rounds, i: usize| {
        let mut v: Vec<f64> = rounds.iter().map(|r| r[i]).collect();
        v.sort_by(f64::total_cmp);
        (v[0], v[v.len() / 2], v[v.len() - 1])
    };
    let variants = cells.values().next().ok_or("no measurements")?.keys();
    let names: Vec<_> = variants.map(|&v| VARIANTS[v]).collect();
    for (table, title) in [
        "Reads per second, median (lowest–highest)",
        "p99 latency, us",
        "CPU per read, us: process / whole machine",
        "KiB read from the device per read",
    ]
    .iter()
    .enumerate()
    {
        println!("\n### {title}\n");
        println!("| Value | Depth | {} |", names.join(" | "));
        println!("|---|---:|{}", "---:|".repeat(names.len()));
        for ((bytes, depth), row) in &cells {
            print!("| {} KiB | {depth} |", bytes >> 10);
            for rounds in row.values() {
                match table {
                    0 => {
                        let (low, mid, high) = column(rounds, 0);
                        print!(" {mid:.0} ({low:.0}–{high:.0}) |");
                    }
                    1 => print!(" {:.0} |", column(rounds, 2).1),
                    2 => {
                        let (process, machine) = (column(rounds, 4).1, column(rounds, 5).1);
                        print!(" {process:.1} / {machine:.1} |");
                    }
                    _ => print!(" {:.1} |", column(rounds, 6).1 / 1024.0),
                }
            }
            println!();
        }
    }
    Ok(())
}
