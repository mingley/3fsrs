//! Metadata operations on a store that does not fit into memory.
//!
//! `meta_big DIR FILES PER_DIRECTORY MEMORY_MIB[,..] CLIENTS SECONDS`
//!
//! Fills DIR with FILES files unless it has a store already, then opens that
//! store with each memory limit and measures calls of CLIENTS tasks, each waiting for its reply. `uniform`
//! picks any file, `hot` one of 1% of the directories. The kernel's page cache
//! also holds parts of the files, so limit it or drop it for cold numbers. Use
//! one limit for each process to see how much memory that takes.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{ChainTableId, ChainTableVersion, ClientId, Gid, Result, ThreeFsError, Uid};
use threefs_meta::{
    FixedChains, LogOptions, MetaStore, NoStorage, PartitionedKv, StoreOptions, SystemClock,
};
use threefs_proto::services::{
    Access, Caller, CreateFile, Layout, ListDirectory, MakeDirectory, MetaService, PathAt, StatPath,
};

type Store = MetaStore<PartitionedKv, NoStorage>;

const LISTED: u32 = 100;

struct Work {
    store: Store,
    directories: u64,
    per_directory: u64,
    /// Names new files.
    created: AtomicU64,
}

fn caller(client: u64) -> Caller {
    Caller {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
        client: ClientId(u128::from(client) + 1),
        request: 0,
    }
}

fn mix(number: u64) -> u64 {
    let mut state = number.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    state = (state ^ state >> 30).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    state = (state ^ state >> 27).wrapping_mul(0x94d0_49bb_1331_11eb);
    state ^ state >> 31
}

impl Work {
    async fn create(&self, client: u64, path: String) -> Result<()> {
        let request = CreateFile {
            caller: caller(client),
            path: PathAt::root(path),
            mode: 0o644,
            access: Access::Read,
            exclusive: true,
            truncate: false,
            layout: None,
            session: None,
        };
        self.store.create_file(request).await.map(|_| ())
    }

    async fn directory(&self, path: String) -> Result<()> {
        let request = MakeDirectory {
            caller: caller(0),
            path: PathAt::root(path),
            mode: 0o755,
            recursive: false,
            layout: None,
            blobs: false,
        };
        self.store.make_directory(request).await.map(|_| ())
    }

    async fn call(&self, name: &str, client: u64, number: u64) -> Result<()> {
        let random = mix(client << 40 | number);
        let directories = if name.ends_with("hot") {
            self.directories.div_ceil(100)
        } else {
            self.directories
        };
        let directory = random % directories;
        let file = (random >> 32) % self.per_directory;
        match name {
            "create_uniform" => {
                let new = self.created.fetch_add(1, Ordering::Relaxed);
                self.create(client, format!("/d{directory}/new{new}")).await
            }
            "readdir_uniform" => {
                let request = ListDirectory {
                    caller: caller(client),
                    path: PathAt::root(format!("/d{directory}")),
                    after: Bytes::new(),
                    limit: LISTED,
                    attributes: true,
                };
                self.store.list_directory(request).await.map(|_| ())
            }
            _ => {
                let request = StatPath {
                    caller: caller(client),
                    path: PathAt::root(format!("/d{directory}/file-{file:08}")),
                    follow: true,
                };
                self.store.stat_path(request).await.map(|_| ())
            }
        }
    }
}

async fn open(dir: &Path, memory: u64) -> Result<(PartitionedKv, Store)> {
    let log = LogOptions {
        memory_bytes: memory,
        ..LogOptions::default()
    };
    let kv = PartitionedKv::open(dir, 256, log)?;
    let chains = FixedChains {
        table: ChainTableId(1),
        version: ChainTableVersion(1),
        chains: 64,
    };
    let layout = Layout::template(chains.table, 512 << 10, 16);
    let options = StoreOptions::default();
    let store = MetaStore::open(kv.clone(), NoStorage, chains, SystemClock, layout, options);
    Ok((kv, store.await?))
}

/// Run `call` in every client until it returns false. Returns latencies in
/// nanoseconds, sorted.
async fn run<F: Future<Output = Result<bool>> + Send + 'static>(
    clients: u64,
    call: impl Fn(u64, u64) -> F + Send + Sync + 'static,
) -> Result<Vec<u64>> {
    let call = Arc::new(call);
    let mut tasks = Vec::new();
    for client in 0..clients {
        let call = Arc::clone(&call);
        tasks.push(tokio::spawn(async move {
            let mut taken = Vec::new();
            for number in 0.. {
                let begin = Instant::now();
                if !call(client, number).await? {
                    break;
                }
                taken.push(begin.elapsed().as_nanos() as u64);
                if number % 64 == 63 {
                    tokio::task::yield_now().await;
                }
            }
            Ok::<_, ThreeFsError>(taken)
        }));
    }
    let mut all = Vec::new();
    for task in tasks {
        all.extend(task.await.expect("client task")?);
    }
    all.sort_unstable();
    Ok(all)
}

/// Resident memory of this process in MiB, where the system tells.
fn resident() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find_map(|line| line.strip_prefix("VmRSS:"));
    let size = line.and_then(|line| line.split_whitespace().next()?.parse::<u64>().ok());
    size.unwrap_or(0) >> 10
}

fn describe(name: &str, kv: &PartitionedKv, took: Duration) {
    let status = kv.status();
    println!(
        "# {name}: {:.1} s, tables {} MiB, {} partitions partly in memory, {} files with {} MiB, \
         process {} MiB",
        took.as_secs_f64(),
        status.memory_bytes >> 20,
        status.cold_partitions,
        status.files,
        status.file_bytes >> 20,
        resident(),
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [dir, files, per_directory, memory, clients, seconds] = &args[..] else {
        eprintln!("usage: meta_big DIR FILES PER_DIRECTORY MEMORY_MIB[,..] CLIENTS SECONDS");
        std::process::exit(2);
    };
    let number = |value: &str| value.parse::<u64>().expect("a number");
    let (files, per_directory, clients) = (number(files), number(per_directory), number(clients));
    let time = Duration::from_secs(number(seconds));
    let directories = files.div_ceil(per_directory);
    let dir = Path::new(dir);
    let mut limits = memory.split(',').map(number).peekable();
    let work = |store| {
        Arc::new(Work {
            store,
            directories,
            per_directory,
            created: AtomicU64::new(0),
        })
    };

    if !dir.try_exists()? {
        let begin = Instant::now();
        let (kv, store) = open(dir, limits.peek().expect("a limit") << 20).await?;
        let fill = work(store);
        let next = Arc::new(AtomicU64::new(0));
        run(clients, move |client, _| {
            let (fill, next) = (Arc::clone(&fill), Arc::clone(&next));
            async move {
                let directory = next.fetch_add(1, Ordering::Relaxed);
                if directory >= directories {
                    return Ok(false);
                }
                fill.directory(format!("/d{directory}")).await?;
                for file in 0..per_directory {
                    fill.create(client, format!("/d{directory}/file-{file:08}"))
                        .await?;
                }
                Ok(true)
            }
        })
        .await?;
        describe("filled", &kv, begin.elapsed());
    }

    println!("memory_mib,operation,ops_s,p50_us,p99_us");
    for limit in limits {
        let begin = Instant::now();
        let (kv, store) = open(dir, limit << 20).await?;
        describe("opened", &kv, begin.elapsed());
        let work = work(store);
        for name in [
            "stat_hot",
            "stat_uniform",
            "readdir_uniform",
            "create_uniform",
        ] {
            let start = Instant::now();
            let work = Arc::clone(&work);
            // Names that no earlier run used.
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
            let now = now.expect("a clock after 1970").as_micros() as u64;
            work.created.store(now << 10, Ordering::Relaxed);
            let all = run(clients, move |client, number| {
                let work = Arc::clone(&work);
                async move {
                    if start.elapsed() >= time {
                        return Ok(false);
                    }
                    work.call(name, client, number).await?;
                    Ok(true)
                }
            })
            .await?;
            let at = |share: f64| all[((all.len() - 1) as f64 * share) as usize] as f64 / 1000.0;
            println!(
                "{limit},{name},{:.0},{:.1},{:.1}",
                all.len() as f64 / start.elapsed().as_secs_f64(),
                at(0.5),
                at(0.99),
            );
        }
        let begin = Instant::now();
        kv.checkpoint()?;
        describe("snapshot", &kv, begin.elapsed());
    }
    Ok(())
}
