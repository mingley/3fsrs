//! How long a cache pass takes on a filled table, and what it does to clients.
//!
//! `gc_pass BINARY DIR BLOBS BYTES MAX_CHUNK_KIB [READS] [WRITES] [PAIRS] [OPTION ...]`
//!
//! BINARY is a release build of `threefs`. This starts one manager and three
//! storage servers from it, each a process of its own, with four chains over
//! all three servers. It fills a table, times a few passes, restarts the storage
//! servers and times a pass again, because they then know nothing about the data
//! any more. After that it compares windows of the same client load, READS and WRITES per second, with and without `threefs
//! gc-worker cache` running. The load is paced and each latency counts from
//! the time at which the call was due, so a stall delays all calls behind it.
//! PAIRS windows of each kind alternate. The last one evicts half of the table,
//! with any OPTION for the collector. DIR is created and left behind. Everything
//! shares one machine, and so its processors and disk.
//!
//! The data is normally in the page cache. To prevent that, set GC_PASS_CGROUP to
//! the directory of a cgroup (version 1) whose `memory.limit_in_bytes` is far
//! below the size of the table. The storage servers run in it, and what it holds
//! is dropped at the restart. The bytes that they read from the disk are
//! reported for each pass, and include those of clients at the same time.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::kvcache::{BlobKey, ReadBlob, WriteBlob};
use threefs_client::{Cluster, ClusterConfig, KvCacheClient, KvCacheConfig, Placement, Spread};
use threefs_core::{ChainId, ClientId, Result};
use threefs_storage::ManagedMembership;
use tokio::task::JoinSet;
use tokio::time::{Instant as Tick, sleep_until};

const CHAINS: u32 = 4;
const SERVERS: u32 = 3;
const WINDOW: Duration = Duration::from_secs(8);

type Cache = KvCacheClient<Arc<threefs_client::NetworkStore<ManagedMembership>>>;

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Site<'a> {
    binary: &'a str,
    dir: &'a Path,
    /// Limits the memory of the storage servers.
    group: Option<PathBuf>,
}

impl Site<'_> {
    fn path(&self, name: &str) -> String {
        self.dir.join(name).to_str().unwrap().to_owned()
    }

    /// Repeat a command until the servers it needs are up.
    fn call(&self, args: &[&str], input: &str) -> String {
        let start = Instant::now();
        loop {
            let attempt = Instant::now();
            let mut child = Command::new(self.binary)
                .args(args)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
            let output = child.wait_with_output().unwrap();
            if output.status.success() {
                if !input.is_empty() || args[0] != "gc-worker" {
                    return String::from_utf8(output.stdout).unwrap();
                }
                eprint!("{:.2?} for the last attempt, ", attempt.elapsed());
                return String::from_utf8(output.stdout).unwrap();
            }
            let late = start.elapsed() > Duration::from_secs(30);
            assert!(!late, "{args:?}: {output:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn serve_storage(&self, args: &[String]) -> Process {
        let server = self.serve(&args.iter().map(String::as_str).collect::<Vec<_>>());
        if let Some(group) = &self.group {
            fs::write(group.join("cgroup.procs"), server.0.id().to_string()).unwrap();
        }
        server
    }

    fn serve(&self, args: &[&str]) -> Process {
        let mut command = Command::new(self.binary);
        let command = command.args(args).stdin(Stdio::null());
        let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        assert!(!line.is_empty(), "{args:?} did not start");
        std::thread::spawn(move || output.lines().for_each(drop));
        Process(child)
    }
}

/// The address of the manager, its process, and the servers with their commands.
fn start(site: &Site, max_chunk_kib: &str) -> (String, Process, Vec<Vec<String>>, Vec<Process>) {
    let probes: Vec<_> = (0..=2 * SERVERS)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let address = |probe: &TcpListener| probe.local_addr().unwrap().to_string();
    let addresses: Vec<_> = probes.iter().map(address).collect();
    drop(probes);
    let managers = addresses[0].clone();
    let dir = site.path("manager");
    site.call(
        &["mgmtd", "format", &dir, "77", "1", &format!("1={managers}")],
        "",
    );
    let manager = site.serve(&["mgmtd", "run", &dir, &managers]);
    let mut commands: Vec<Vec<String>> = Vec::new();
    for server in 1..=SERVERS {
        let targets: Vec<_> = (1..=CHAINS)
            .map(|chain| {
                let id = (chain * 10 + server).to_string();
                let dir = site.path(&format!("target{id}"));
                let size = ["--max-chunk-kib", max_chunk_kib, "--gib", "8"];
                site.call(
                    &[&["storage", "format", &dir, "77", &id][..], &size].concat(),
                    "",
                );
                format!("{id}={dir}")
            })
            .collect();
        let name = server.to_string();
        let mut args = vec!["storage", "run", &managers, "77", &name];
        args.extend(targets.iter().map(String::as_str));
        let at = server as usize * 2;
        args.extend(["--client", &addresses[at - 1], "--peer", &addresses[at]]);
        commands.push(args.into_iter().map(str::to_owned).collect());
    }
    let servers = commands
        .iter()
        .map(|args| site.serve_storage(args))
        .collect();
    for chain in 1..=CHAINS {
        // Another server leads each chain.
        let targets: Vec<_> = (0..SERVERS)
            .map(|n| (chain * 10 + (chain + n) % SERVERS + 1).to_string())
            .collect();
        let change = format!(
            r#"{{"SetChain":{{"id":{chain},"targets":[{}]}}}}"#,
            targets.join(",")
        );
        site.call(&["mgmtd", "send", &managers], &change);
    }
    let table = r#"{"SetTable":{"id":1,"chains":[1,2,3,4]}}"#;
    site.call(&["mgmtd", "send", &managers], table);
    (managers, manager, commands, servers)
}

/// What these processes have read from the disk so far.
fn disk_reads(processes: &[u32]) -> u64 {
    let read = |id: &u32| {
        let counters = fs::read_to_string(format!("/proc/{id}/io")).unwrap_or_default();
        let line = counters
            .lines()
            .find_map(|l| l.strip_prefix("read_bytes: "));
        line.map_or(0, |bytes| bytes.parse().unwrap())
    };
    processes.iter().map(read).sum()
}

fn cache(cluster: &Cluster, table: &str) -> Result<Arc<Cache>> {
    let chains: Vec<_> = (1..=CHAINS).map(ChainId).collect();
    // As the command places them.
    let placement = Placement::new(chains, CHAINS as usize, Spread::Key)?;
    let id = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    KvCacheClient::new(
        Arc::clone(cluster.store()),
        ClientId(id.unwrap().as_nanos()),
        KvCacheConfig::new(table, placement),
    )
    .map(Arc::new)
}

fn key(n: usize) -> BlobKey {
    BlobKey::root(format!("{n:012}").into_bytes())
}

fn scatter(n: usize, limit: usize) -> usize {
    (n.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20) % limit
}

fn data(n: usize, len: usize) -> Bytes {
    let mut state = n as u64 + 1;
    let mut data = Vec::with_capacity(len + 8);
    while data.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        data.extend(state.to_le_bytes());
    }
    data.truncate(len);
    data.into()
}

/// Issue calls at a fixed rate. Returns sorted latencies in milliseconds.
async fn pace<F: Future<Output = Result<()>> + Send + 'static>(
    rate: usize,
    call: impl Fn(usize) -> F,
) -> Vec<f64> {
    let start = Tick::now();
    let mut calls = JoinSet::new();
    let mut times = Vec::new();
    for n in 0..rate * WINDOW.as_secs() as usize {
        let due = start + Duration::from_secs_f64(n as f64 / rate as f64);
        sleep_until(due).await;
        let call = call(n);
        calls.spawn(async move {
            call.await.unwrap();
            due.elapsed().as_secs_f64() * 1e3
        });
        while let Some(done) = calls.try_join_next() {
            times.push(done.unwrap());
        }
    }
    while let Some(done) = calls.join_next().await {
        times.push(done.unwrap());
    }
    times.sort_unstable_by(f64::total_cmp);
    times
}

struct Load {
    table: Arc<Cache>,
    other: Arc<Cache>,
    blobs: usize,
    len: usize,
    reads: usize,
    writes: usize,
}

impl Load {
    async fn window(&self, name: &str, turn: usize) {
        let reads = pace(self.reads, |n| {
            let table = Arc::clone(&self.table);
            // The older half goes in the end, so read the newer one.
            let half = self.blobs / 2;
            let n = half + scatter(turn << 24 | n, half);
            async move {
                let read = ReadBlob {
                    key: key(n),
                    len_hint: 0,
                };
                let blob = table.read(&[read]).await.remove(0)?;
                assert!(blob.is_some(), "blob {n} is gone");
                Ok(())
            }
        });
        let writes = pace(self.writes, |n| {
            let other = Arc::clone(&self.other);
            let n = turn << 24 | n;
            let write = WriteBlob::new(key(n), data(n, self.len));
            async move { other.write(&[write]).await.remove(0).map(drop) }
        });
        let (reads, writes) = tokio::join!(reads, writes);
        for (kind, times) in [("read", reads), ("write", writes)] {
            let rank = |p: f64| times[((times.len() - 1) as f64 * p) as usize];
            println!(
                "{name},{turn},{kind},{},{:.2},{:.2},{:.2}",
                times.len(),
                rank(0.5),
                rank(0.99),
                rank(1.0)
            );
        }
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [binary, dir, blobs, len, max_chunk_kib, rates @ ..] = &args[..] else {
        panic!(
            "usage: gc_pass BINARY DIR BLOBS BYTES MAX_CHUNK_KIB [READS] [WRITES] [PAIRS] [OPTION ...]"
        );
    };
    let rate = |n: usize, default| rates.get(n).map_or(default, |r| r.parse().expect("rate"));
    let (blobs, len): (usize, usize) = (blobs.parse().unwrap(), len.parse().unwrap());
    fs::create_dir(dir)?;
    let site = Site {
        binary,
        dir: Path::new(dir),
        group: std::env::var_os("GC_PASS_CGROUP").map(PathBuf::from),
    };
    let (managers, _manager, commands, mut servers) = start(&site, max_chunk_kib);
    let runtime = tokio::runtime::Runtime::new()?;
    runtime.block_on(async {
        let config = ClusterConfig::default();
        let cluster = Cluster::connect(vec![managers.clone()], config).await?;
        let table = cache(&cluster, "t")?;
        let begun = Instant::now();
        let mut fill = JoinSet::new();
        for first in 0..blobs.div_ceil(64) {
            let table = Arc::clone(&table);
            fill.spawn(async move {
                let all = first * 64..blobs.min(first * 64 + 64);
                let all = all.map(|n| WriteBlob::new(key(n), data(n, len)));
                for done in table.write(&all.collect::<Vec<_>>()).await {
                    done?;
                }
                Ok::<_, threefs_core::ThreeFsError>(())
            });
            if fill.len() >= 8 {
                fill.join_next().await.unwrap().unwrap()?;
            }
        }
        while let Some(done) = fill.join_next().await {
            done.unwrap()?;
        }
        eprintln!("filled in {:.1?}", begun.elapsed());
        let load = Load {
            other: cache(&cluster, "other")?,
            table,
            blobs,
            len,
            reads: rate(0, 1000),
            writes: rate(1, 100),
        };
        let target = format!("cluster:{managers}");
        let half = format!("--max-bytes={}", blobs / 2 * len);
        let pairs = rate(2, 3);
        let options: Vec<_> = rates.iter().skip(3).map(String::as_str).collect();
        let ids = |servers: &[Process]| servers.iter().map(|s| s.0.id()).collect::<Vec<_>>();
        let gc = |processes: &[u32], limit: &str| {
            let (begun, before) = (Instant::now(), disk_reads(processes));
            let report = site.call(
                &[&["gc-worker", "cache", &target, "t", limit][..], &options].concat(),
                "",
            );
            let line = |name| report.lines().find(|l| l.trim().starts_with(name));
            let found = [line("blobs:"), line("evicted:")].map(Option::unwrap_or_default);
            let found = found.map(str::trim).join(" ");
            let read = (disk_reads(processes) - before) >> 20;
            eprintln!(
                "pass of {:.2?}: {found} {read} MiB from disk",
                begun.elapsed()
            );
        };
        let processes = ids(&servers);
        for _ in 0..3 {
            gc(&processes, "--max-age=100000000");
        }
        servers.clear();
        if let Some(group) = &site.group {
            fs::write(group.join("memory.force_empty"), "0").unwrap();
        }
        servers.extend(commands.iter().map(|args| site.serve_storage(args)));
        // Until they serve all chains again.
        tokio::time::sleep(Duration::from_secs(10)).await;
        eprint!("after a restart: ");
        let processes = &ids(&servers)[..];
        gc(processes, "--max-age=100000000");
        // The servers have forgotten what was used last. The load below reads the
        // newer half, so let the older one go first in the end.
        let newer: Vec<_> = (blobs / 2..blobs).collect();
        for some in newer.chunks(64) {
            let reads = some.iter().map(|&n| ReadBlob {
                key: key(n),
                len_hint: 0,
            });
            for blob in load.table.read(&reads.collect::<Vec<_>>()).await {
                blob?;
            }
        }
        println!("window,turn,kind,calls,p50_ms,p99_ms,max_ms");
        load.window("warmup", 0).await;
        for pair in 0..pairs {
            for step in 0..2 {
                let turn = 1 + pair * 2 + step;
                if (pair + step) % 2 == 0 {
                    load.window("alone", turn).await;
                    continue;
                }
                std::thread::scope(|scope| {
                    let (stop, stopped) = std::sync::mpsc::channel::<()>();
                    scope.spawn(move || {
                        while stopped.try_recv().is_err() {
                            gc(processes, "--max-age=100000000");
                        }
                    });
                    let window = load.window("with_gc", turn);
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(window);
                    });
                    stop.send(()).unwrap();
                });
            }
        }
        std::thread::scope(|scope| {
            scope.spawn(|| gc(processes, &half));
            let window = load.window("evicting", 2 * pairs + 1);
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(window);
            });
        });
        Ok(())
    })
}
