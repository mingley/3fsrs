//! A complete cluster of separate processes: three managers and three storage
//! servers, all started from the command line. Each storage server is killed
//! in turn, and once the leading manager with it, while clients keep writing.
//! In the end every replica must hold every acknowledged write.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use threefs_core::{ChainId, ChainVersion, ChunkId, NodeId, Result, StatusCode, ThreeFsError};
use threefs_mgmtd::ManagerClient;
use threefs_net::{TcpTransport, Transport};
use threefs_proto::services::{ChainEpoch, ChunkRange, ReadChunks, RpcRequest, WriteChunk};
use threefs_storage::{ChainRoute, ClientConfig, ManagedMembership, RouteSource, StorageClient};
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

struct Process {
    args: Vec<String>,
    child: Option<Child>,
}

impl Process {
    /// Returns once it listens.
    fn start(args: Vec<String>) -> Self {
        let mut process = Self { args, child: None };
        process.restart();
        process
    }

    fn restart(&mut self) {
        assert!(self.child.is_none());
        let deadline = Instant::now() + BUDGET;
        loop {
            let args: Vec<_> = self.args.iter().map(String::as_str).collect();
            let mut child = cli(&args).stdout(Stdio::piped()).spawn().unwrap();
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

    fn terminate(&mut self) {
        let mut child = self.child.take().unwrap();
        let pid = child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(sent.unwrap().success());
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
    fn new() -> Result<Self> {
        let name = format!("cluster-{}", std::process::id());
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        fs::create_dir(&root)?;
        let root = Scratch(root);
        let probes: Vec<_> = (0..9)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<_> = probes
            .iter()
            .map(|probe| probe.local_addr().unwrap().to_string())
            .collect();
        drop(probes);
        let dir = |name: &str| root.0.join(name).to_str().unwrap().to_owned();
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
            managers.push(Process::start(run.map(str::to_owned).to_vec()));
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
            storage.push(Process::start(run.map(str::to_owned).to_vec()));
        }
        let client = Arc::new(ManagerClient::new(NodeId(0), CLUSTER, addrs[..3].to_vec())?);
        Ok(Self {
            managers,
            storage,
            routes: Arc::new(ManagedMembership::new(Arc::clone(&client))),
            client,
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
        eventually(async || {
            let route = self.route().await?;
            for member in route.serving() {
                let transport = connect(member.node, member.client).await?;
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

async fn connect(node: NodeId, addr: SocketAddr) -> Result<TcpTransport> {
    TcpTransport::connect(NodeId(0), node, addr).await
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
        let mut data = vec![counter.to_be_bytes()[7]; VALUE];
        data[..8].copy_from_slice(&counter.to_be_bytes());
        let request = WriteChunk {
            at: at(ChainVersion(0)),
            chunk: chunk.clone(),
            tag: lane.tag(),
            flags: 0,
            offset: 0,
            data: data.into(),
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
    let start = Instant::now();
    let mut site = Site::new()?;
    let create = serde_json::from_str(r#"{"SetChain":{"id":1,"targets":[1,2,3]}}"#);
    site.client.apply(&create.unwrap(), BUDGET).await?;
    let config = ClientConfig::default();
    let client = Arc::new(StorageClient::new(Arc::clone(&site.routes), config)?);
    let progress = Arc::new(Progress::default());
    let mut tasks = JoinSet::new();
    for id in 0..WRITERS {
        tasks.spawn(write(Arc::clone(&client), Arc::clone(&progress), id));
        tasks.spawn(observe(Arc::clone(&client), Arc::clone(&progress), id));
    }
    progress.advance().await;
    println!("{:?}: the chain works", start.elapsed());

    for node in [1, 2, 3] {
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

    // A complete stop and start, in an order that needs the last server back.
    for storage in &mut site.storage {
        storage.terminate();
    }
    for storage in &mut site.storage {
        storage.restart();
    }
    site.verify(&expected).await;
    println!(
        "{:?}: verified {} writes and {} reads",
        start.elapsed(),
        progress.writes.load(Ordering::SeqCst),
        progress.reads.load(Ordering::SeqCst)
    );
    Ok(())
}
