//! The client commands against a cluster of separate processes, one of whose
//! storage servers gets killed.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use threefs_client::{ChunkStore, Cluster, ClusterConfig};
use threefs_core::{ChainId, ChunkId, ClientId, Gid, Result, StatusCode, Uid};
use threefs_net::{Protection, Security};
use threefs_proto::services::{Caller, MakeDirectory, MetaService, PathAt, StatPath};

const LIMIT: Duration = Duration::from_secs(60);

struct Site {
    root: PathBuf,
    /// Every process has a certificate.
    certified: bool,
    managers: String,
    servers: Vec<Child>,
}

impl Drop for Site {
    fn drop(&mut self) {
        for server in &mut self.servers {
            let _ = server.kill();
            let _ = server.wait();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn cli(certificate: Option<&str>, args: &[&str], input: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_threefs"))
        .args(args)
        .envs(certificate.map(|dir| ("THREEFS_CERTIFICATE_DIR", dir)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A command that fails early does not read its input.
    let _ = child.stdin.take().unwrap().write_all(input);
    child.wait_with_output().unwrap()
}

impl Site {
    fn new(name: &str, certified: bool, metadata_servers: usize) -> Self {
        let name = format!("client-{name}-{}", std::process::id());
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        fs::create_dir(&root).unwrap();
        let probes: Vec<_> = (0..7 + metadata_servers)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<_> = probes
            .iter()
            .map(|probe| probe.local_addr().unwrap().to_string())
            .collect();
        drop(probes);
        let mut site = Self {
            root,
            certified,
            managers: addrs[0].clone(),
            servers: Vec::new(),
        };
        if certified {
            let authority = site.dir("authority");
            site.eventually(None, &["auth", "create", &authority], b"");
            let storage = (1..=3).map(|id| ("storage", id));
            let rest = [("manager", 1), ("meta", 1), ("admin", 1), ("client", 1)];
            for (role, id) in storage.chain(rest) {
                let dir = site.dir(&format!("{role}-{id}"));
                let issue = ["auth", "issue", &authority, role, &id.to_string(), &dir];
                site.eventually(None, &issue, b"");
            }
        }
        let managers = site.managers.clone();
        let manager = site.dir("manager");
        site.eventually(
            None,
            &[
                "mgmtd",
                "format",
                &manager,
                "77",
                "1",
                &format!("1={managers}"),
            ],
            b"",
        );
        site.serve("manager-1", &["mgmtd", "run", &manager, &managers]);
        for id in 1..=3 {
            let id_text = id.to_string();
            let targets = [id, id + 3].map(|target| {
                let dir = site.dir(&format!("target{target}"));
                let format = ["storage", "format", &dir, "77", &target.to_string()];
                site.eventually(None, &format, b"");
                format!("{target}={dir}")
            });
            let (client, peer) = (&addrs[2 * id - 1], &addrs[2 * id]);
            let place = ["--client", client, "--peer", peer];
            let run = ["storage", "run", &managers, "77", &id_text];
            site.serve(
                &format!("storage-{id}"),
                &[&run[..], &[&targets[0], &targets[1]], &place].concat(),
            );
        }
        let admin = site.certificate("admin-1");
        site.manage(r#"{"SetChain":{"id":1,"targets":[1,2,3]}}"#);
        site.manage(r#"{"SetChain":{"id":2,"targets":[4,5,6]}}"#);
        site.manage(r#"{"SetTable":{"id":1,"chains":[1]}}"#);
        let first = format!("1={}", addrs[7]);
        site.eventually(
            admin.as_deref(),
            &["meta", "format", &managers, &first],
            b"",
        );
        let members = (1..=metadata_servers).map(|id| format!("{id}={}", addrs[6 + id]));
        let members = members.collect::<Vec<_>>().join(",");
        for id in 1..=metadata_servers {
            let (dir, id) = (site.dir(&format!("meta{id}")), id.to_string());
            let run = ["meta", "run", &id, &dir, &members, &managers, "1"];
            // Small chunks, so that a file has several. One site has defaults.
            let layout = ["1", "32768", "--removal-delay", "0"];
            let layout = if metadata_servers == 1 {
                &layout[..]
            } else {
                &[]
            };
            site.serve("meta-1", &[&run[..], layout].concat());
        }
        site
    }

    fn manage(&self, change: &str) {
        let admin = self.certificate("admin-1");
        let send = ["mgmtd", "send", &self.managers];
        self.eventually(admin.as_deref(), &send, change.as_bytes());
    }

    fn dir(&self, name: &str) -> String {
        self.root.join(name).to_str().unwrap().to_owned()
    }

    fn certificate(&self, name: &str) -> Option<String> {
        self.certified.then(|| self.dir(name))
    }

    /// Every live chunk in storage.
    fn chunks(&self) -> Vec<ChunkId> {
        let mut config = ClusterConfig::default();
        if let Some(dir) = self.certificate("client-1") {
            config.storage.security = Security::open(dir.as_ref(), Protection::default()).unwrap();
        }
        let managers = vec![self.managers.clone()];
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let cluster = Cluster::connect(managers, config).await.unwrap();
            let list = cluster.store().list(ChainId(1), Vec::new(), None, 1000);
            list.await.unwrap()
        })
    }

    /// Repeat a command that depends on servers that are still starting.
    fn eventually(&self, certificate: Option<&str>, args: &[&str], input: &[u8]) {
        let start = Instant::now();
        loop {
            let output = cli(certificate, args, input);
            if output.status.success() {
                return;
            }
            assert!(start.elapsed() < LIMIT, "{args:?}: {output:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Returns once the server reports that it listens.
    fn serve(&mut self, certificate: &str, args: &[&str]) {
        let certificate = self.certificate(certificate);
        let start = Instant::now();
        loop {
            let mut child = Command::new(env!("CARGO_BIN_EXE_threefs"))
                .args(args)
                .envs(
                    certificate
                        .iter()
                        .map(|dir| ("THREEFS_CERTIFICATE_DIR", dir)),
                )
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut line = String::new();
            let output = child.stdout.take().unwrap();
            BufReader::new(output).read_line(&mut line).unwrap();
            if !line.is_empty() {
                self.servers.push(child);
                return;
            }
            assert!(!child.wait().unwrap().success());
            assert!(start.elapsed() < LIMIT, "{args:?} never started");
        }
    }
}

#[test]
fn tables_keep_their_keys_when_the_cluster_grows() {
    let site = Site::new("grown", false, 1);
    let cluster = format!("cluster:{}", site.managers);
    let run = |op: &str, rest: &[&str], input: &[u8]| {
        let args = [&["blobkv", op, &cluster, "t"], rest].concat();
        let output = cli(None, &args, input);
        assert!(output.status.success(), "{args:?}: {output:?}");
        output.stdout
    };
    // Too large to live in the record of the key.
    let value = |n: u8| vec![n; 10_000];
    let keys: Vec<_> = (0..12).map(|n| (n, format!("key-{n}"))).collect();
    let check = |keys: &[(u8, String)]| {
        for (n, key) in keys {
            assert_eq!(run("get", &[key], b""), value(*n), "{key}");
        }
    };
    let (old, new) = keys.split_at(8);
    for (n, key) in old {
        run("put", &[key], &value(*n));
    }
    site.manage(r#"{"SetTable":{"id":1,"chains":[1,2]}}"#);
    check(old);
    for (n, key) in new {
        run("put", &[key], &value(*n));
    }
    let report = String::from_utf8(run("maintain", &[], b"")).unwrap();
    assert!(report.contains("chain 1:") && report.contains("chain 2:"));
    check(&keys);
    let listed = run("ls", &[], b"");
    assert_eq!(listed.iter().filter(|&&byte| byte == b'\n').count(), 12);
}

/// Repeat a request while no server can answer it, as the file client does.
async fn patiently<T, F: Future<Output = Result<T>>>(call: impl Fn() -> F) -> T {
    let start = Instant::now();
    loop {
        match call().await {
            Err(error)
                if matches!(error.code(), StatusCode::Unavailable | StatusCode::TimedOut)
                    && start.elapsed() < LIMIT =>
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            result => return result.unwrap(),
        }
    }
}

/// Backups answer some of the reads. Each has to include what this client did
/// before, also while a backup fails.
#[test]
fn reads_see_earlier_changes_on_every_metadata_server() {
    let mut site = Site::new("spread", false, 3);
    let managers = vec![site.managers.clone()];
    let caller = |request: u64| Caller {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
        client: ClientId(1),
        request: request.into(),
    };
    let work = async move {
        let cluster = Cluster::connect(managers, ClusterConfig::default()).await;
        let meta = Arc::new(cluster.unwrap().metadata());
        let serial = Arc::new(AtomicU64::new(1));
        let changes = async |count: u64| {
            let workers = (0..64).map(|_| {
                let (meta, serial) = (meta.clone(), serial.clone());
                tokio::spawn(async move {
                    for _ in 0..count {
                        let n = serial.fetch_add(1, Ordering::Relaxed);
                        let path = PathAt::root(format!("{n}"));
                        let make = MakeDirectory {
                            caller: caller(n),
                            path: path.clone(),
                            mode: 0o755,
                            recursive: false,
                            layout: None,
                            blobs: false,
                        };
                        let made = patiently(|| meta.make_directory(make.clone())).await;
                        for _ in 0..8 {
                            let stat = StatPath {
                                caller: caller(0),
                                path: path.clone(),
                                follow: true,
                            };
                            let found = patiently(|| meta.stat_path(stat.clone())).await;
                            assert_eq!(found.id, made.id);
                        }
                    }
                })
            });
            for worker in workers.collect::<Vec<_>>() {
                worker.await.unwrap();
            }
        };
        let start = Instant::now();
        // They only help while the primary has a queue.
        while meta.spread_reads() < 1000 {
            assert!(start.elapsed() < LIMIT, "backups do not answer");
            changes(2).await;
        }
        let mut backup = site.servers.pop().unwrap();
        let kill = tokio::task::spawn_blocking(move || {
            std::thread::sleep(Duration::from_millis(100));
            backup.kill().unwrap();
            backup.wait().unwrap();
        });
        changes(30).await;
        kill.await.unwrap();
        let before = meta.spread_reads();
        changes(10).await;
        assert!(meta.spread_reads() > before, "the other backup stopped");
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(work);
}

#[test]
fn files_with_default_chunks_fit_default_targets() {
    let site = Site::new("defaults", false, 3);
    let cluster = format!("cluster:{}", site.managers);
    let data: Vec<u8> = (0..1_300_000_u32).map(|i| (i ^ (i >> 9)) as u8).collect();
    for (command, name) in [("fs", vec!["f"]), ("kvcache", vec!["t", "k"])] {
        let (put, get) = match command {
            "fs" => ("write", "read"),
            _ => ("put", "get"),
        };
        for (op, input) in [(put, &data[..]), (get, &[])] {
            let args = [&[command, op, &cluster], &name[..]].concat();
            let output = cli(None, &args, input);
            assert!(output.status.success(), "{args:?}: {output:?}");
            assert!(op == put || output.stdout == data, "{args:?}");
        }
    }
}

#[test]
fn client_commands_outlive_a_storage_server() {
    outlive_a_storage_server(false);
}

#[test]
fn client_commands_with_certificates_outlive_a_storage_server() {
    outlive_a_storage_server(true);
}

fn outlive_a_storage_server(certified: bool) {
    let mut site = Site::new(if certified { "secure" } else { "plain" }, certified, 1);
    let certificate = site.certificate("client-1");
    let cluster = format!("cluster:{}", site.managers);
    let run = |args: &[&str], input: &[u8]| -> Vec<u8> {
        let args = [&args[..2], &[&cluster], &args[2..]].concat();
        let output = cli(certificate.as_deref(), &args, input);
        assert!(output.status.success(), "{args:?}: {output:?}");
        output.stdout
    };
    let empty = site.chunks();
    let data: Vec<u8> = (0..300_000_u32).map(|i| ((i * 7) >> 3) as u8).collect();
    // Unlike the free space, this does not depend on others on this disk.
    let used = || -> u64 {
        let text = String::from_utf8(run(&["fs", "df"], b"")).unwrap();
        let words: Vec<_> = text.split_whitespace().collect();
        let bytes = |at: usize| words[at].trim_end_matches(',').parse::<u64>().unwrap();
        bytes(1) - bytes(words.len() - 2)
    };
    let before = used();
    run(&["fs", "mkdir", "a/b"], b"");
    run(&["fs", "write", "a/b/f"], &data);
    // The metadata server remembers the last answer for a moment.
    let start = Instant::now();
    while used() < before + data.len() as u64 {
        assert!(start.elapsed() < LIMIT, "written data takes no space");
        std::thread::sleep(Duration::from_millis(200));
    }
    // The metadata server removes the data of a deleted file by itself.
    assert_eq!(site.chunks().len(), empty.len() + 10);
    run(&["fs", "write", "gone"], &data);
    assert_eq!(site.chunks().len(), empty.len() + 20);
    run(&["fs", "rm", "gone"], b"");
    let start = Instant::now();
    while site.chunks().len() > empty.len() + 10 {
        assert!(start.elapsed() < LIMIT, "the data of a removed file stays");
        std::thread::sleep(Duration::from_millis(200));
    }
    run(&["fs", "mkblobs", "blobs"], b"");
    run(&["fs", "blob-put", "blobs", "small"], b"few bytes");
    run(&["fs", "blob-put", "blobs", "large"], &data);
    run(&["kvcache", "put", "t", "k"], b"cached");
    run(&["blobkv", "put", "t", "k"], b"value");

    // The head of the chain. The commands themselves have to outlast its lease.
    let mut head = site.servers.remove(1);
    head.kill().unwrap();
    head.wait().unwrap();

    assert_eq!(run(&["fs", "read", "a/b/f"], b""), data);
    assert!(used() > before);
    run(&["fs", "append", "a/b/f"], b"tail");
    run(&["fs", "mv", "a/b/f", "g"], b"");
    assert_eq!(
        run(&["fs", "read", "g"], b""),
        [&data[..], b"tail"].concat()
    );
    run(&["fs", "migrate", "g", "1", "5000", "1"], b"");
    assert_eq!(
        run(&["fs", "read", "g"], b""),
        [&data[..], b"tail"].concat()
    );
    run(&["fs", "truncate", "g", "40000"], b"");
    assert_eq!(run(&["fs", "read", "g"], b""), data[..40_000]);
    assert_eq!(run(&["kvcache", "get", "t", "k"], b""), b"cached");
    run(&["kvcache", "put", "t2", "k"], b"other");
    assert_eq!(run(&["kvcache", "tables"], b""), b"t\nt2\n");
    let counted = run(&["kvcache", "drop", "t2"], b"");
    assert!(counted.starts_with(b"1 blobs with 5 bytes, add --yes"));
    let dropped = run(&["kvcache", "drop", "t2", "--yes"], b"");
    assert_eq!(dropped, b"removed 1 blobs with 5 bytes\n");
    assert_eq!(run(&["kvcache", "tables"], b""), b"t\n");
    run(&["kvcache", "rm", "t", "k"], b"");
    assert!(run(&["kvcache", "ls", "t"], b"").is_empty());
    run(&["blobkv", "put", "t", "k"], b"newer");
    assert_eq!(run(&["blobkv", "get", "t", "k"], b""), b"newer");

    assert_eq!(run(&["fs", "blob-get", "blobs", "large"], b""), data);
    run(&["fs", "blob-rm", "blobs", "large"], b"");
    let listed = String::from_utf8(run(&["fs", "blob-ls", "blobs"], b"")).unwrap();
    assert!(listed.starts_with("           9 ") && listed.trim_end().ends_with(" small"));
    assert_eq!(listed.lines().count(), 1);
    let kept = [&["fs", "rm", &cluster, "blobs"][..]].concat();
    assert!(!cli(certificate.as_deref(), &kept, b"").status.success());
    run(&["fs", "rmtree", "blobs"], b"");

    let refused = cli(certificate.as_deref(), &["fs", "gc", &cluster], b"");
    assert!(!refused.status.success());
}
