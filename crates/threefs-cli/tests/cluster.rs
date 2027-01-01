//! A complete cluster of separate processes: three managers and three storage
//! servers, all started from the command line. Each storage server is killed
//! in turn, and once the leading manager with it, while clients keep writing.
//! In the end every replica must hold every acknowledged write. Another test
//! takes targets out and back in while all processes keep running, and one
//! starts a server that has lost one of its disks. On Linux, where it may mount,
//! another one starts a server with a disk that hangs.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainVersion, ChunkId, NodeId, Result, StatusCode, TargetId, ThreeFsError,
};
use threefs_mgmtd::{Fault, ManagerClient};
use threefs_net::{Protection, Role, Security, TcpTransport, Transport};
use threefs_proto::services::{ChainEpoch, ChunkRange, ReadChunks, RpcRequest, WriteChunk};
use threefs_storage::{
    ChainRoute, ClientConfig, MAX_VALUE, ManagedMembership, Member, RouteSource, StorageClient,
};

mod ports;
use ports::free_addr;
use tokio::task::JoinSet;
use tokio::time::sleep;

const CLUSTER: u64 = 77;
const CHAIN: ChainId = ChainId(1);
const BUDGET: Duration = Duration::from_secs(60);
const WRITERS: u8 = 4;
const KEYS: u8 = 4;
const VALUE: usize = 4096;

fn cli(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_threefs"));
    command.args(args).stdin(Stdio::null());
    command
}

/// Certificates of a cluster, or none if its processes trust the network.
struct Certificates(Option<PathBuf>);

impl Certificates {
    fn issue(&self, role: &str, id: usize) -> Option<PathBuf> {
        let authority = self.0.as_ref()?;
        let dir = authority.with_file_name(format!("{role}-{id}"));
        let paths = [authority, &dir].map(|path| path.to_str().unwrap());
        format(&["auth", "issue", paths[0], role, &id.to_string(), paths[1]]);
        Some(dir)
    }

    fn security(&self, role: &str, id: usize) -> Result<Security> {
        match self.issue(role, id) {
            Some(dir) => Security::open(&dir, Protection::Encrypted),
            None => Ok(Security::trusted_network()),
        }
    }
}

struct Process {
    certificate: Option<PathBuf>,
    args: Vec<String>,
    /// Receives standard error, if set.
    log: Option<PathBuf>,
    child: Option<Child>,
}

impl Process {
    /// Returns once it listens.
    fn start(args: Vec<String>, certificate: Option<PathBuf>) -> Self {
        let mut process = Self {
            certificate,
            args,
            log: None,
            child: None,
        };
        process.restart();
        process
    }

    fn restart(&mut self) {
        assert!(self.child.is_none());
        let deadline = Instant::now() + BUDGET;
        loop {
            let args: Vec<_> = self.args.iter().map(String::as_str).collect();
            let mut command = cli(&args);
            if let Some(dir) = &self.certificate {
                command.env("THREEFS_CERTIFICATE_DIR", dir);
            }
            if let Some(log) = &self.log {
                command.stderr(fs::File::create(log).unwrap());
            }
            let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
            let mut line = String::new();
            let output = child.stdout.take().unwrap();
            BufReader::new(output).read_line(&mut line).unwrap();
            if line.starts_with("listening ") {
                self.child = Some(child);
                return;
            }
            // Refused for now, for instance during an election.
            assert!(!child.wait().unwrap().success());
            assert!(Instant::now() < deadline, "{:?} never started", self.args);
        }
    }

    fn kill(&mut self) {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    fn signal(&self, signal: &str) {
        let pid = self.child.as_ref().unwrap().id().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status();
        assert!(sent.unwrap().success());
    }

    fn terminate(&mut self) {
        self.signal("-TERM");
        let mut child = self.child.take().unwrap();
        assert!(child.wait().unwrap().success(), "{:?}", self.args);
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Site {
    managers: Vec<Process>,
    storage: Vec<Process>,
    client: Arc<ManagerClient>,
    routes: Arc<ManagedMembership>,
    certificates: Certificates,
    // Removed after the processes ended.
    _root: Scratch,
}

fn not_yet(reason: String) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, reason)
}

async fn eventually<T>(mut work: impl AsyncFnMut() -> Result<T>) -> T {
    let deadline = Instant::now() + BUDGET;
    loop {
        match work().await {
            Ok(value) => return value,
            Err(error) if Instant::now() >= deadline => panic!("gave up: {error}"),
            Err(_) => sleep(Duration::from_millis(20)).await,
        }
    }
}

fn format(args: &[&str]) {
    let output = cli(args).output().unwrap();
    assert!(output.status.success(), "{output:?}");
}

impl Site {
    fn new(certified: bool) -> Result<Self> {
        static SITES: AtomicU64 = AtomicU64::new(0);
        let site = SITES.fetch_add(1, Ordering::SeqCst);
        let name = format!("cluster-{}-{site}", std::process::id());
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        fs::create_dir(&root)?;
        let root = Scratch(root);
        let addrs: Vec<_> = (0..9).map(|_| free_addr().to_string()).collect();
        let dir = |name: &str| root.0.join(name).to_str().unwrap().to_owned();
        let certificates = Certificates(certified.then(|| root.0.join("authority")));
        if certified {
            format(&["auth", "create", &dir("authority")]);
        }
        let founders: Vec<_> = (1..=3)
            .map(|id| format!("{id}={}", addrs[id - 1]))
            .collect();
        let mut managers = Vec::new();
        for id in 1..=3 {
            let path = dir(&format!("manager{id}"));
            let id_text = id.to_string();
            let mut args = vec!["mgmtd", "format", &path, "77", &id_text];
            args.extend(founders.iter().map(String::as_str));
            format(&args);
            let run = ["mgmtd", "run", &path, &addrs[id - 1]];
            let certificate = certificates.issue("manager", id);
            managers.push(Process::start(run.map(str::to_owned).to_vec(), certificate));
        }
        let seeds = addrs[..3].join(",");
        let mut storage = Vec::new();
        for id in 1..=3 {
            let path = dir(&format!("target{id}"));
            format(&["storage", "format", &path, "77", &id.to_string()]);
            let run = [
                "storage",
                "run",
                &seeds,
                "77",
                &id.to_string(),
                &format!("{id}={path}"),
                "--client",
                &addrs[1 + 2 * id],
                "--peer",
                &addrs[2 + 2 * id],
            ];
            let certificate = certificates.issue("storage", id);
            storage.push(Process::start(run.map(str::to_owned).to_vec(), certificate));
        }
        let client = ManagerClient::new(NodeId(0), CLUSTER, addrs[..3].to_vec())?;
        let client = Arc::new(client.with_security(certificates.security("admin", 1)?));
        Ok(Self {
            managers,
            storage,
            routes: Arc::new(ManagedMembership::new(Arc::clone(&client))),
            client,
            certificates,
            _root: root,
        })
    }

    async fn route(&self) -> Result<ChainRoute> {
        let snapshot = self.routes.snapshot().await?;
        let route = snapshot.chains.get(&CHAIN);
        route.cloned().ok_or_else(|| not_yet("no chain".to_owned()))
    }

    /// Wait until these nodes serve, in any order.
    async fn serving(&self, nodes: &[u32]) {
        eventually(async || {
            let route = self.route().await?;
            let mut serving: Vec<_> = route.serving().map(|m| m.node.get()).collect();
            serving.sort_unstable();
            if serving == nodes {
                return Ok(());
            }
            Err(not_yet(format!("{serving:?} serve instead of {nodes:?}")))
        })
        .await;
    }

    /// Replace all managers by new ones that know nothing.
    fn reformat_managers(&mut self) {
        let founders: Vec<_> = (1..)
            .zip(&self.managers)
            .map(|(id, manager)| format!("{id}={}", manager.args[3]))
            .collect();
        for (id, manager) in (1..).zip(&mut self.managers) {
            let path = manager.args[2].clone();
            fs::remove_dir_all(&path).unwrap();
            let id = id.to_string();
            let mut args = vec!["mgmtd", "format", &path, "77", &id];
            args.extend(founders.iter().map(String::as_str));
            format(&args);
            manager.restart();
        }
    }

    async fn leader(&self) -> usize {
        eventually(async || {
            let managers = self.client.managers(BUDGET).await?;
            let leader = managers.leader.map(|id| id.get() as usize - 1);
            leader
                .filter(|&index| self.managers[index].child.is_some())
                .ok_or_else(|| not_yet("no leader".to_owned()))
        })
        .await
    }

    /// Every replica has exactly the last acknowledged value of each key.
    async fn verify(&self, expected: &BTreeMap<ChunkId, u64>) {
        self.serving(&[1, 2, 3]).await;
        let security = self.certificates.security("client", 2).unwrap();
        eventually(async || {
            let route = self.route().await?;
            for member in route.serving() {
                let transport = connect(&security, member.node, member.client).await?;
                for (chunk, &counter) in expected {
                    let request = read(chunk, route.version);
                    let packet = request.encode_request(1)?;
                    let reply = transport.call(member.node, packet).await?;
                    let mut values = ReadChunks::decode_response(1, &reply)?.values;
                    let value = values.remove(0).expect("an acknowledged write is lost");
                    assert_eq!(value.len(), VALUE);
                    assert_eq!(parse(&value), counter, "{chunk:?} at {}", member.node);
                }
            }
            Ok(())
        })
        .await;
    }
}

async fn connect(security: &Security, node: NodeId, addr: SocketAddr) -> Result<TcpTransport> {
    TcpTransport::connect_secure(security, NodeId(0), node, true, Role::Storage, addr, 1).await
}

fn at(version: ChainVersion) -> ChainEpoch {
    ChainEpoch {
        chain: CHAIN,
        version,
    }
}

fn read(chunk: &ChunkId, version: ChainVersion) -> ReadChunks {
    ReadChunks {
        at: at(version),
        ranges: vec![ChunkRange {
            chunk: chunk.clone(),
            offset: 0,
            len: 2 * VALUE as u32,
        }],
    }
}

fn value(counter: u64) -> Bytes {
    let mut data = vec![counter.to_be_bytes()[7]; VALUE];
    data[..8].copy_from_slice(&counter.to_be_bytes());
    data.into()
}

fn parse(value: &[u8]) -> u64 {
    assert!(
        value[8..].iter().all(|&byte| byte == value[7]),
        "torn value"
    );
    u64::from_be_bytes(value[..8].try_into().unwrap())
}

#[derive(Default)]
struct Progress {
    acknowledged: Mutex<BTreeMap<ChunkId, u64>>,
    writes: AtomicU64,
    reads: AtomicU64,
    stop: AtomicBool,
}

impl Progress {
    /// Wait until both writers and readers got further answers.
    async fn advance(&self) {
        let counts = || {
            let writes = self.writes.load(Ordering::SeqCst);
            (writes, self.reads.load(Ordering::SeqCst))
        };
        let (writes, reads) = counts();
        eventually(async || {
            let now = counts();
            if now.0 >= writes + 50 && now.1 >= reads + 50 {
                return Ok(());
            }
            Err(not_yet(format!(
                "no progress since {writes}, {reads}: {now:?}"
            )))
        })
        .await;
    }
}

type Client = Arc<StorageClient<ManagedMembership>>;

async fn write(client: Client, progress: Arc<Progress>, writer: u8) -> Result<()> {
    let lane = client.lane()?;
    for counter in 1.. {
        let chunk = ChunkId::new([writer, (counter % u64::from(KEYS)) as u8]);
        let request = WriteChunk {
            at: at(ChainVersion(0)),
            chunk: chunk.clone(),
            tag: lane.tag(),
            flags: 0,
            offset: 0,
            data: value(counter),
        };
        client.call(request, BUDGET).await?;
        progress.acknowledged.lock().unwrap().insert(chunk, counter);
        progress.writes.fetch_add(1, Ordering::SeqCst);
        if progress.stop.load(Ordering::SeqCst) {
            return Ok(());
        }
    }
    unreachable!()
}

/// No read may return less than what was acknowledged before it began.
async fn observe(client: Client, progress: Arc<Progress>, reader: u8) -> Result<()> {
    let mut turn = reader;
    while !progress.stop.load(Ordering::SeqCst) {
        turn = turn.wrapping_add(1);
        let chunk = ChunkId::new([turn % WRITERS, turn / WRITERS % KEYS]);
        let known = progress.acknowledged.lock().unwrap().get(&chunk).copied();
        let request = read(&chunk, ChainVersion(0));
        let value = client.call(request, BUDGET).await?.values.remove(0);
        let value = value.map(|value| parse(&value));
        assert!(value >= known, "stale read: {value:?} after {known:?}");
        progress.reads.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_processes_lose_no_acknowledged_write() -> Result<()> {
    survive(Site::new(false)?, &[1, 2, 3]).await
}

/// The same with certificates for every process, and strangers locked out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn certified_processes_survive_the_same_and_refuse_strangers() -> Result<()> {
    let site = Site::new(true)?;
    let open = Security::trusted_network();
    let client = site.certificates.security("client", 3)?;
    for storage in &site.storage {
        let at = |flag: &str| storage.args.iter().position(|arg| arg == flag).unwrap() + 1;
        let node = NodeId(storage.args[4].parse().unwrap());
        for flag in ["--client", "--peer"] {
            let addr = storage.args[at(flag)].parse().unwrap();
            let request = read(&ChunkId::new([0]), ChainVersion(1)).encode_request(1)?;
            let refused = connect(&open, node, addr).await.err();
            let refused = refused.expect("a stranger got through");
            assert_eq!(refused.code(), StatusCode::PermissionDenied);
            // A client gets through, but may not replicate.
            let known = connect(&client, node, addr).await?;
            let mut private = request;
            private.header.method_id = 101;
            let answer = known.call(node, private).await;
            assert_eq!(answer.unwrap_err().code(), StatusCode::PermissionDenied);
        }
    }
    survive(site, &[2]).await
}

/// Overwrite all chunks of a running server.
fn ruin(site: &Site, target: u32) -> Result<()> {
    use std::os::unix::fs::FileExt;
    let path = site._root.0.join(format!("target{target}/extents.bin"));
    let file = fs::File::options().read(true).write(true).open(path)?;
    let (mut data, mut at) = (vec![0; 1 << 20], 0);
    loop {
        let len = file.read_at(&mut data, at)?;
        if len == 0 {
            return Ok(());
        }
        // The file is large and mostly empty.
        if data[..len].iter().any(|&byte| byte != 0) {
            file.write_all_at(&vec![0xa5; len], at)?;
        }
        at += len as u64;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn targets_leave_and_return_while_their_servers_run() -> Result<()> {
    let site = Site::new(false)?;
    let command = async |command: String| {
        let command = serde_json::from_str(&command).unwrap();
        site.client.apply(&command, BUDGET).await.map(drop)
    };
    command(r#"{"SetChain":{"id":1,"targets":[1,2,3]}}"#.into()).await?;
    let config = ClientConfig::default();
    let client = Arc::new(StorageClient::new(Arc::clone(&site.routes), config)?);
    let lane = client.lane()?;
    for n in 0..64 {
        // Nobody replaces these.
        let request = WriteChunk {
            at: at(ChainVersion(0)),
            chunk: ChunkId::new([b'x', n]),
            tag: lane.tag(),
            flags: 0,
            offset: 0,
            data: vec![n; VALUE].into(),
        };
        client.call(request, BUDGET).await?;
    }
    let progress = Arc::new(Progress::default());
    let mut tasks = JoinSet::new();
    for id in 0..WRITERS {
        tasks.spawn(write(Arc::clone(&client), Arc::clone(&progress), id));
        tasks.spawn(observe(Arc::clone(&client), Arc::clone(&progress), id));
    }
    progress.advance().await;

    for node in 1..=3 {
        let rest: Vec<_> = (1..=3).filter(|&id| id != node).collect();
        command(format!(r#"{{"DisableTarget":{node}}}"#)).await?;
        site.serving(&rest).await;
        progress.advance().await;
        command(format!(r#"{{"EnableTarget":{node}}}"#)).await?;
        site.serving(&[1, 2, 3]).await;
        progress.advance().await;
    }

    ruin(&site, 2)?;
    let values = async |member: &Member, version| {
        let security = Security::trusted_network();
        let transport = connect(&security, member.node, member.client).await?;
        let mut values = Vec::new();
        for n in 0..64 {
            let request = read(&ChunkId::new([b'x', n]), version).encode_request(1)?;
            let reply = transport.call(member.node, request).await;
            let reply = reply.and_then(|reply| ReadChunks::decode_response(1, &reply));
            values.push(reply.map(|mut reply| reply.values.remove(0)));
        }
        Ok::<_, ThreeFsError>(values)
    };
    let route = site.route().await?;
    let ruined = route.serving().find(|member| member.node == NodeId(2));
    let found = values(ruined.unwrap(), route.version).await?;
    assert!(found.iter().filter(|value| value.is_err()).count() >= 16);
    site.serving(&[1, 3]).await;
    progress.advance().await;
    sleep(Duration::from_secs(1)).await;
    site.serving(&[1, 3]).await;
    site.storage[1].signal("-USR1");
    site.serving(&[1, 2, 3]).await;
    progress.advance().await;

    progress.stop.store(true, Ordering::SeqCst);
    while let Some(task) = tasks.join_next().await {
        task.expect("client failed")?;
    }
    let expected = progress.acknowledged.lock().unwrap().clone();
    site.verify(&expected).await;
    let route = site.route().await?;
    for member in route.serving() {
        for (n, value) in values(member, route.version).await?.into_iter().enumerate() {
            let expected = [n as u8; VALUE];
            assert_eq!(value?.as_deref(), Some(&expected[..]), "{}", member.node);
        }
    }
    Ok(())
}

/// A machine comes back without one of its disks, and the file system that
/// should be mounted there is an empty directory. Later the disk appears.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_starts_without_one_of_its_disks() -> Result<()> {
    const ALONE: ChainId = ChainId(2);
    let mut site = Site::new(false)?;
    let disk = site._root.0.join("target2");
    let (second, kept) = (disk.with_file_name("target12"), disk.with_file_name("kept"));
    let log = disk.with_file_name("log");
    let text = || fs::read_to_string(&log).unwrap();
    format(&["storage", "format", second.to_str().unwrap(), "77", "12"]);
    site.storage[1].terminate();
    site.storage[1].log = Some(log.clone());
    site.storage[1]
        .args
        .insert(6, format!("12={}", second.display()));
    site.storage[1].restart();
    for command in [
        r#"{"SetChain":{"id":1,"targets":[1,2,3]}}"#,
        r#"{"SetChain":{"id":2,"targets":[12]}}"#,
    ] {
        let command = serde_json::from_str(command).unwrap();
        site.client.apply(&command, BUDGET).await?;
    }
    let client = StorageClient::new(Arc::clone(&site.routes), ClientConfig::default())?;
    let lane = client.lane()?;
    let put = async |chain, n: u64| {
        let request = WriteChunk {
            at: ChainEpoch {
                chain,
                version: ChainVersion(0),
            },
            chunk: ChunkId::new(b"key"),
            tag: lane.tag(),
            flags: 0,
            offset: 0,
            data: value(n),
        };
        client.call(request, BUDGET).await.map(drop)
    };
    for chain in [CHAIN, ALONE] {
        put(chain, 1).await?;
    }
    site.serving(&[1, 2, 3]).await;

    let alone = async || {
        let routing = site.client.routing(Default::default(), BUDGET).await?;
        Ok::<_, ThreeFsError>(routing.unwrap().chains[&ALONE].version)
    };
    let before = alone().await?;
    let killed = Instant::now();
    site.storage[1].kill();
    fs::rename(&disk, &kept)?;
    fs::create_dir(&disk)?;
    site.storage[1].restart();
    site.serving(&[1, 3]).await;
    for chain in [CHAIN, ALONE] {
        put(chain, 2).await?;
    }
    // The managers wait for ten seconds before they give up a server.
    if killed.elapsed() < Duration::from_secs(9) {
        assert_eq!(alone().await?, before, "the good disk had to wait");
    }
    let fault = async || {
        let routing = site.client.routing(Default::default(), BUDGET).await?;
        Ok::<_, ThreeFsError>(routing.unwrap().targets[&TargetId(2)].fault)
    };
    assert_eq!(fault().await?, Some(Fault::Missing));
    let lines = || {
        let lines = text();
        let about = |line: &&str| {
            line.starts_with("target 2: does not serve")
                && line.contains("has no formatted disk")
                && line.contains("waits for an operator")
        };
        lines
            .lines()
            .filter(about)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    eventually(async || match lines().len() {
        0 => Err(not_yet(text())),
        _ => Ok(()),
    })
    .await;
    let found = lines();
    assert_eq!(found.len(), 1, "{}", text());
    assert!(found[0].contains(disk.to_str().unwrap()), "{found:?}");

    // Too early. It says so again and leaves the directory alone.
    site.storage[1].signal("-USR1");
    eventually(async || match lines().len() {
        2 => Ok(()),
        _ => Err(not_yet(text())),
    })
    .await;
    assert_eq!(fs::read_dir(&disk)?.count(), 0);
    put(ALONE, 3).await?;

    fs::remove_dir(&disk)?;
    fs::rename(&kept, &disk)?;
    site.storage[1].signal("-USR1");
    site.serving(&[1, 2, 3]).await;
    assert_eq!(fault().await?, None);
    site.verify(&BTreeMap::from([(ChunkId::new(b"key"), 2)]))
        .await;

    // Without any disk, or with somebody else's, it does not start.
    site.storage[1].terminate();
    fs::rename(&disk, &kept)?;
    let refused = |site: &Site, reason: &str| {
        let args: Vec<_> = site.storage[1].args.iter().map(String::as_str).collect();
        let output = cli(&args).output().unwrap();
        let text = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success() && text.contains(reason), "{text}");
    };
    fs::rename(&second, &disk)?;
    refused(&site, "found the disk of");
    fs::rename(&disk, disk.with_file_name("other"))?;
    refused(&site, "no target can be opened");
    assert!(!disk.exists() && !second.exists());
    Ok(())
}

/// A file system whose process can be stopped. Until it goes on, everybody who
/// touches the file system waits in the kernel, as with a disk that hangs.
#[cfg(all(target_os = "linux", feature = "fuse"))]
struct HangingDisk(Child, PathBuf);

#[cfg(all(target_os = "linux", feature = "fuse"))]
impl HangingDisk {
    /// `None` without the right to mount.
    fn new(data: &str, path: PathBuf) -> Option<Self> {
        let status = fs::read_to_string("/proc/self/status").unwrap();
        let mask = status.lines().find_map(|line| line.strip_prefix("CapEff:"));
        let mask = u64::from_str_radix(mask.unwrap().trim(), 16).unwrap();
        if mask & (1 << 21) == 0 || !std::path::Path::new("/dev/fuse").exists() {
            eprintln!("not run: this needs /dev/fuse and CAP_SYS_ADMIN");
            return None;
        }
        fs::create_dir(&path).unwrap();
        // Nothing may be answered from a cache of names.
        let mut command = cli(&["fuse", data, path.to_str().unwrap(), "--timeout=0"]);
        let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
        let output = child.stdout.take().unwrap();
        let disk = Self(child, path);
        let mut line = String::new();
        BufReader::new(output).read_line(&mut line).unwrap();
        assert!(line.starts_with("mounted on "), "{line}");
        Some(disk)
    }

    fn signal(&self, signal: &str) {
        let pid = self.0.id().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status();
        assert!(sent.unwrap().success());
    }
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
impl Drop for HangingDisk {
    fn drop(&mut self) {
        // Whoever waits gets an error from this.
        let _ = self.0.kill();
        let _ = self.0.wait();
        let _ = Command::new("umount").arg("-l").arg(&self.1).status();
    }
}

#[cfg(all(target_os = "linux", feature = "fuse"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_starts_while_one_of_its_disks_hangs() -> Result<()> {
    const ALONE: ChainId = ChainId(2);
    let mut site = Site::new(false)?;
    let root = site._root.0.clone();
    let data = root.join("slow-data");
    let Some(disk) = HangingDisk::new(data.to_str().unwrap(), root.join("slow")) else {
        return Ok(());
    };
    let (slow, log) = (disk.1.join("target12"), root.join("log"));
    format(&["storage", "format", slow.to_str().unwrap(), "77", "12"]);
    site.storage[1].terminate();
    site.storage[1].log = Some(log.clone());
    let slow = format!("12={}", slow.display());
    site.storage[1].args.insert(6, slow);
    site.storage[1].restart();
    for command in [
        r#"{"SetChain":{"id":1,"targets":[1,2,3]}}"#,
        r#"{"SetChain":{"id":2,"targets":[12]}}"#,
    ] {
        let command = serde_json::from_str(command).unwrap();
        site.client.apply(&command, BUDGET).await?;
    }
    let client = StorageClient::new(Arc::clone(&site.routes), ClientConfig::default())?;
    let lane = client.lane()?;
    let put = async |chain, n: u64| {
        let request = WriteChunk {
            at: ChainEpoch {
                chain,
                version: ChainVersion(0),
            },
            chunk: ChunkId::new(b"key"),
            tag: lane.tag(),
            flags: 0,
            offset: 0,
            data: value(n),
        };
        client.call(request, BUDGET).await.map(drop)
    };
    for chain in [CHAIN, ALONE] {
        put(chain, 1).await?;
    }
    site.serving(&[1, 2, 3]).await;

    site.storage[1].kill();
    disk.signal("-STOP");
    // The second time, a process that waits for the disk was told to end.
    for n in 2..4 {
        site.storage[1].restart();
        site.serving(&[1, 2, 3]).await;
        put(CHAIN, n).await?;
        eventually(async || {
            let text = fs::read_to_string(&log)?;
            let waits = text.lines().any(|line| {
                line.starts_with("target 12: does not serve")
                    && line.contains("still being opened")
                    && line.contains("returns by itself")
            });
            waits.then_some(()).ok_or_else(|| not_yet(text))
        })
        .await;
        if n == 2 {
            site.storage[1].terminate();
        }
    }
    disk.signal("-CONT");
    let request = ReadChunks {
        at: ChainEpoch {
            chain: ALONE,
            version: ChainVersion(0),
        },
        ..read(&ChunkId::new(b"key"), ChainVersion(0))
    };
    let found = client.call(request, BUDGET).await?.values.remove(0);
    assert_eq!(found.as_deref().map(parse), Some(1));
    put(ALONE, 4).await?;
    site.verify(&BTreeMap::from([(ChunkId::new(b"key"), 3)]))
        .await;
    site.storage[1].terminate();
    Ok(())
}

async fn survive(mut site: Site, victims: &[usize]) -> Result<()> {
    let start = Instant::now();
    let create = serde_json::from_str(r#"{"SetChain":{"id":1,"targets":[1,2,3]}}"#);
    site.client.apply(&create.unwrap(), BUDGET).await?;
    let config = ClientConfig {
        security: site.certificates.security("client", 1)?,
        ..ClientConfig::default()
    };
    let client = Arc::new(StorageClient::new(Arc::clone(&site.routes), config)?);
    let progress = Arc::new(Progress::default());
    let mut tasks = JoinSet::new();
    for id in 0..WRITERS {
        tasks.spawn(write(Arc::clone(&client), Arc::clone(&progress), id));
        tasks.spawn(observe(Arc::clone(&client), Arc::clone(&progress), id));
    }
    progress.advance().await;
    println!("{:?}: the chain works", start.elapsed());
    let export = site.client.export(BUDGET).await?;

    for &node in victims {
        site.storage[node - 1].kill();
        let leader = site.leader().await;
        if node == 2 {
            site.managers[leader].kill();
        }
        let rest: Vec<_> = (1..=3).filter(|&id| id != node as u32).collect();
        site.serving(&rest).await;
        progress.advance().await;
        println!("{:?}: continued without server {node}", start.elapsed());
        if node == 2 {
            site.managers[leader].restart();
        }
        site.storage[node - 1].restart();
        site.serving(&[1, 2, 3]).await;
        progress.advance().await;
        println!("{:?}: server {node} caught up", start.elapsed());
    }

    progress.stop.store(true, Ordering::SeqCst);
    while let Some(task) = tasks.join_next().await {
        task.expect("client failed")?;
    }
    let expected = progress.acknowledged.lock().unwrap().clone();
    assert_eq!(expected.len(), usize::from(WRITERS * KEYS));
    site.verify(&expected).await;

    // Targets hold the largest chunk unless formatted otherwise.
    let largest = ChunkId::new(b"largest");
    let lane = client.lane()?;
    let request = WriteChunk {
        at: at(ChainVersion(0)),
        chunk: largest.clone(),
        tag: lane.tag(),
        flags: 0,
        offset: 0,
        data: vec![7; MAX_VALUE].into(),
    };
    client.call(request, BUDGET).await?;

    // A complete stop and start, in an order that needs the last server back.
    for storage in &mut site.storage {
        storage.terminate();
    }
    for storage in &mut site.storage {
        storage.restart();
    }
    site.verify(&expected).await;
    for _ in 0..3 {
        // Reads take turns between the replicas.
        let request = ReadChunks {
            ranges: vec![ChunkRange {
                chunk: largest.clone(),
                offset: 0,
                len: MAX_VALUE as u32,
            }],
            ..read(&largest, ChainVersion(0))
        };
        let value = client.call(request, BUDGET).await?.values.remove(0);
        assert!(value.is_some_and(|value| value == vec![7; MAX_VALUE]));
    }
    // All managers are lost, and only an export from the start is left. Since
    // then the chain changed many times.
    for manager in &mut site.managers {
        manager.kill();
    }
    site.reformat_managers();
    site.client.import(export, BUDGET).await?;
    site.verify(&expected).await;
    let addr = site.managers[0].args[3].clone();
    let certificate = site.certificates.issue("admin", 2);
    let check = |args: &[&str]| {
        let mut check = cli(&[&["mgmtd", "check", &addr], args].concat());
        if let Some(dir) = &certificate {
            check.env("THREEFS_CERTIFICATE_DIR", dir);
        }
        check.status().unwrap().code()
    };
    assert_eq!(check(&["60"]), Some(0));
    println!("{:?}: continued with new managers", start.elapsed());
    println!(
        "{:?}: verified {} writes and {} reads",
        start.elapsed(),
        progress.writes.load(Ordering::SeqCst),
        progress.reads.load(Ordering::SeqCst)
    );
    // The managers do not miss a server at once, but the patient check does.
    site.storage[0].kill();
    assert_eq!(check(&[]), Some(0));
    assert_eq!(check(&["20"]), Some(1));
    Ok(())
}
