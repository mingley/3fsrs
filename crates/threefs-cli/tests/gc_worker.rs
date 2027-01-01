//! The garbage collector in a cluster of separate processes that all have a
//! certificate. One storage server is killed while the daemon runs.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use threefs_client::{
    Cluster, ClusterConfig, FileStore, KvCacheClient, KvCacheConfig, Placement, Spread,
};
use threefs_core::{ChainId, ClientId, InodeId, Result};
use threefs_net::{Protection, Security};
use threefs_proto::services::{ChainEpoch, ChunkRange, ReadVersions, file_chunk_id};
use threefs_storage::RouteSource;

const CHAIN: ChainId = ChainId(1);
const LIMIT: Duration = Duration::from_secs(60);

struct Process {
    child: Child,
    /// Everything it printed so far.
    lines: Arc<Mutex<Vec<String>>>,
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Site {
    root: PathBuf,
    managers: String,
}

impl Drop for Site {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < LIMIT, "never happened: {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

impl Site {
    fn dir(&self, name: &str) -> String {
        self.root.join(name).to_str().unwrap().to_owned()
    }

    fn command(&self, certificate: &str, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_threefs"));
        command.args(args).stdout(Stdio::piped());
        if !certificate.is_empty() {
            command.env("THREEFS_CERTIFICATE_DIR", self.dir(certificate));
        }
        command
    }

    fn call(&self, certificate: &str, args: &[&str], input: &[u8]) -> Output {
        let mut command = self.command(certificate, args);
        let command = command.stdin(Stdio::piped()).stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        // A command that fails early does not read its input.
        let _ = child.stdin.take().unwrap().write_all(input);
        child.wait_with_output().unwrap()
    }

    /// Repeat a command that depends on servers that are still starting.
    fn succeed(&self, certificate: &str, args: &[&str], input: &[u8]) -> String {
        let start = Instant::now();
        loop {
            let output = self.call(certificate, args, input);
            if output.status.success() {
                return String::from_utf8(output.stdout).unwrap();
            }
            assert!(start.elapsed() < LIMIT, "{args:?}: {output:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Returns once the process has printed its first line.
    fn serve(&self, certificate: &str, args: &[&str]) -> Process {
        let start = Instant::now();
        loop {
            let mut command = self.command(certificate, args);
            let mut child = command.stdin(Stdio::null()).spawn().unwrap();
            let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
            let first = output.next();
            let lines = Arc::new(Mutex::new(Vec::new()));
            let process = Process {
                child,
                lines: Arc::clone(&lines),
            };
            if let Some(Ok(_)) = first {
                std::thread::spawn(move || {
                    for line in output.map_while(|line| line.ok()) {
                        lines.lock().unwrap().push(line);
                    }
                });
                return process;
            }
            assert!(start.elapsed() < LIMIT, "{args:?} never started");
        }
    }
}

fn start() -> (Site, Vec<Process>) {
    let name = format!("gc-worker-{}", std::process::id());
    let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    fs::create_dir(&root).unwrap();
    let probes: Vec<_> = (0..8)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addrs = probes.iter().map(|probe| probe.local_addr().unwrap());
    let addrs: Vec<_> = addrs.map(|addr| addr.to_string()).collect();
    drop(probes);
    let managers = addrs[0].clone();
    let site = Site { root, managers };
    let managers = &site.managers;
    let authority = site.dir("authority");
    site.succeed("", &["auth", "create", &authority], b"");
    for (role, id) in [
        ("storage", "1"),
        ("storage", "2"),
        ("storage", "3"),
        ("manager", "1"),
        ("meta", "1"),
        ("admin", "1"),
        ("client", "1"),
        ("worker", "1"),
    ] {
        let dir = site.dir(&format!("{role}-{id}"));
        site.succeed("", &["auth", "issue", &authority, role, id, &dir], b"");
    }
    let dir = site.dir("manager");
    let member = format!("1={managers}");
    site.succeed("", &["mgmtd", "format", &dir, "77", "1", &member], b"");
    let mut servers = vec![site.serve("manager-1", &["mgmtd", "run", &dir, managers])];
    for id in 1..=3 {
        let (dir, name) = (site.dir(&format!("target{id}")), id.to_string());
        site.succeed(
            "",
            &["storage", "format", &dir, "77", &name, "--gib", "1"],
            b"",
        );
        let target = format!("{id}={dir}");
        let run = ["storage", "run", managers, "77", &name, &target];
        let (client, peer) = (&addrs[2 * id - 1], &addrs[2 * id]);
        let place = ["--client", client, "--peer", peer];
        servers.push(site.serve(&format!("storage-{id}"), &[&run[..], &place].concat()));
    }
    for change in [
        r#"{"SetChain":{"id":1,"targets":[1,2,3]}}"#,
        r#"{"SetTable":{"id":1,"chains":[1]}}"#,
    ] {
        site.succeed("admin-1", &["mgmtd", "send", managers], change.as_bytes());
    }
    let (dir, member) = (site.dir("meta"), format!("1={}", addrs[7]));
    site.succeed("admin-1", &["meta", "format", managers, &member], b"");
    let run = [
        "meta", "run", "1", &dir, &member, managers, "1", "1", "32768",
    ];
    servers.push(site.serve("meta-1", &run));
    (site, servers)
}

fn with_cluster<T>(site: &Site, work: impl AsyncFnOnce(Cluster) -> Result<T>) -> T {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let work = async {
        let mut config = ClusterConfig {
            background: true,
            ..ClusterConfig::default()
        };
        let certificate = PathBuf::from(site.dir("client-1"));
        config.storage.security = Security::open(&certificate, Protection::Encrypted)?;
        work(Cluster::connect(vec![site.managers.clone()], config).await?).await
    };
    runtime.block_on(work).unwrap()
}

/// Store a chunk of an inode that never existed.
fn leave_orphan(site: &Site) {
    with_cluster(site, async |cluster| {
        let id = file_chunk_id(InodeId(1 << 40), 0, 0);
        let store = cluster.store();
        store.write(CHAIN, id, 0, vec![1].into()).await
    });
}

/// Read a blob like a client, but only where the head does not know of it.
fn read_from_last_replica(site: &Site, key: &[u8]) {
    with_cluster(site, async |cluster| {
        let placement = Placement::new(vec![CHAIN], 1, Spread::Key)?;
        let config = KvCacheConfig::new("t", placement);
        let cache = KvCacheClient::new(cluster.store().clone(), ClientId(5), config)?;
        let blobs = cache.list(CHAIN, None, 100).await?.items;
        let blob = blobs.iter().find(|blob| blob.key.key == key).unwrap();
        let routing = cluster.routes().snapshot().await?;
        let route = &routing.chains[&CHAIN];
        let request = ReadVersions {
            at: ChainEpoch {
                chain: CHAIN,
                version: route.version,
            },
            flags: 0,
            ranges: vec![ChunkRange {
                chunk: blob.head().clone(),
                offset: 0,
                len: 100,
            }],
        };
        let last = route.serving().last().unwrap();
        cluster.storage().ask(last, &request, LIMIT).await
    });
}

#[test]
fn the_collector_follows_reads_on_a_cluster_and_survives_a_lost_server() {
    let (site, mut servers) = start();
    let cluster = format!("cluster:{}", site.managers);
    let client = |args: &[&str], input: &[u8]| {
        let args = [&args[..2], &[&cluster], &args[2..]].concat();
        site.succeed("client-1", &args, input)
    };
    let gc = |what: &str, args: &[&str]| {
        let args = [&["gc-worker", what, &cluster], args].concat();
        site.call("worker-1", &args, b"")
    };
    let cached = || -> Vec<String> {
        let list = client(&["kvcache", "ls", "t"], b"");
        let name = |line: &str| line.split(' ').next().unwrap().to_owned();
        list.lines().map(name).collect()
    };
    client(&["fs", "write", "f"], &[7; 100_000]);
    for name in ["a", "b", "c", "d"] {
        client(&["kvcache", "put", "t", name], &[1; 1000]);
    }
    client(&["kvcache", "put", "other", "x"], &[1; 1000]);

    // The oldest blob is read, so by last use it is the newest.
    std::thread::sleep(Duration::from_secs(3));
    read_from_last_replica(&site, b"a");
    // Looking at everything several times does not count as a read.
    for _ in 0..2 {
        let output = gc("cache", &["t"]);
        assert!(output.status.success(), "{output:?}");
    }
    // The commands for people agree with what the collector goes by.
    let admin = |args: &[&str]| {
        let args = [&args[..2], &[&cluster], &args[2..]].concat();
        site.succeed("worker-1", &args, b"")
    };
    let reads = admin(&["kvcache", "ls", "t", "--reads"]);
    let lines: Vec<_> = reads.lines().collect();
    assert_eq!(lines.len(), 4);
    assert!(
        lines[0].starts_with("a 1000 bytes, 1 reads, last "),
        "{reads}"
    );
    assert!(
        lines[1].starts_with("b 1000 bytes, 0 reads, none in "),
        "{reads}"
    );
    let read = admin(&["kvcache", "stat", "t", "a", "--reads"]);
    assert!(read.starts_with("a 1000 bytes, 1 reads, last "), "{read}");
    let stats = admin(&["kvcache", "stats", "t"]);
    assert!(
        stats.starts_with("4 blobs with 4000 bytes\nlast used "),
        "{stats}"
    );
    assert!(stats.ends_with("root a: 1 reads\n"), "{stats}");
    // An ordinary client may not ask who reads what.
    let args = ["kvcache", "stats", &cluster, "t"];
    let refused = site.call("client-1", &args, b"");
    assert!(!refused.status.success(), "{refused:?}");
    let output = gc("cache", &["t", "--max-bytes=1000"]);
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{output:?}");
    assert!(report.contains("evicted: 3"), "{report}");
    assert_eq!(cached(), ["a"]);

    // A chunk that nothing names. The file next to it stays.
    leave_orphan(&site);
    let args = [
        "gc-worker",
        "files",
        &cluster,
        "--wait=1",
        "--max-share=0.9",
        "--every=1",
    ];
    let files = site.serve("worker-1", &args);
    eventually("the orphan is removed", || {
        let lines = files.lines.lock().unwrap();
        lines.iter().any(|line| line.contains("removed_chunks=1"))
    });
    let output = gc("files", &["--wait=0", "--max-share=0"]);
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(report.contains("missing: 0"), "{output:?}");

    for value in [&[1; 9000][..], &[2; 9000]] {
        client(&["blobkv", "put", "t", "k"], value);
    }
    let output = gc("blobs", &["t"]);
    let report = String::from_utf8_lossy(&output.stdout);
    // The old one may belong to a write in progress for a while.
    assert!(report.contains("chunks: 2,"), "{output:?}");
    assert_eq!(
        client(&["blobkv", "get", "t", "k"], b"").as_bytes(),
        [2; 9000]
    );

    // The daemon outlives a storage server, and then evicts what is left.
    let args = [
        "gc-worker",
        "cache",
        &cluster,
        "t",
        "--max-idle=2",
        "--every=1",
    ];
    drop(servers.remove(2));
    let cache = site.serve("worker-1", &args);
    // Reads by a client would keep it.
    eventually("the last blob is idle", || {
        let lines = cache.lines.lock().unwrap();
        lines.iter().any(|line| line.contains(" expired=1 "))
    });
    assert!(cached().is_empty());
    eventually("a pass finds nothing", || {
        let lines = cache.lines.lock().unwrap();
        let last = lines.last();
        last.is_some_and(|line| line.starts_with("cache: kept=0 ") && !line.contains("failures"))
    });
    assert_eq!(
        client(&["kvcache", "get", "other", "x"], b""),
        "\u{1}".repeat(1000)
    );
    let data = client(&["fs", "read", "f"], b"");
    assert_eq!(data.as_bytes(), [7; 100_000]);
}
