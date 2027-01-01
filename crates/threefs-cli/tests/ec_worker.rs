//! The erasure-coding daemon in a cluster of separate processes. One storage
//! server is killed for good, and a new one takes over its chains.

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::process::{Child, Command as Program, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainTableId, ChunkId, ChunkVer, CrEcMappingId, NodeId, Result, TargetId,
};
use threefs_ec::{Chains, Change, Descriptor, EcStore, RemoteChains, State};
use threefs_mgmtd::{Codec, Command, EncodingArgs, ManagerClient};
use threefs_storage::{ClientConfig, MAX_VALUE, ManagedMembership, StorageClient};

const BUDGET: Duration = Duration::from_secs(60);
const SOURCE: ChainId = ChainId(1);
const KEYS: usize = 4;

struct Process(Child);

impl Process {
    /// Returns once it printed a line that starts with `ready`.
    fn start(args: &[&str], ready: &str) -> Self {
        let deadline = Instant::now() + BUDGET;
        loop {
            let mut program = Program::new(env!("CARGO_BIN_EXE_threefs"));
            let program = program.args(args).stdin(Stdio::null());
            let mut process = Self(program.stdout(Stdio::piped()).spawn().unwrap());
            let mut output = BufReader::new(process.0.stdout.take().unwrap());
            let mut line = String::new();
            output.read_line(&mut line).unwrap();
            if line.starts_with(ready) {
                // Keep the pipe open and show the rest if the test fails.
                std::thread::spawn(move || {
                    output
                        .lines()
                        .map_while(|l| l.ok())
                        .for_each(|l| println!("{l}"))
                });
                return process;
            }
            assert!(Instant::now() < deadline, "{args:?} never started");
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn threefs(args: &[&str]) -> std::process::Output {
    let mut program = Program::new(env!("CARGO_BIN_EXE_threefs"));
    program.args(args).stdin(Stdio::null()).output().unwrap()
}

fn succeed(args: &[&str]) -> String {
    let output = threefs(args);
    assert!(output.status.success(), "{args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

/// Space that the files of these targets take up on disk.
fn occupied(root: &Scratch, targets: [u32; 3]) -> u64 {
    let files = targets.into_iter().flat_map(|target| {
        let dir = root.0.join(format!("target{target}"));
        fs::read_dir(dir).unwrap()
    });
    files
        .map(|file| file.unwrap().metadata().unwrap().blocks() * 512)
        .sum()
}

fn free_address() -> String {
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    probe.local_addr().unwrap().to_string()
}

/// A storage server with one target of a replicated chain and one that holds
/// smaller fragments, numbered `node` and `node + 10`.
fn storage(root: &Scratch, managers: &str, node: u32) -> Process {
    let targets = [(node, "1024"), (node + 10, "512")].map(|(target, max)| {
        let dir = root.0.join(format!("target{target}"));
        let dir = dir.to_str().unwrap().to_owned();
        let id = target.to_string();
        let layout = ["--max-chunk-kib", max, "--gib", "1"];
        succeed(&[&["storage", "format", &dir, "77", &id], &layout[..]].concat());
        format!("{target}={dir}")
    });
    let (client, peer, node) = (free_address(), free_address(), node.to_string());
    let args = [
        "storage",
        "run",
        managers,
        "77",
        &node,
        &targets[0],
        &targets[1],
    ];
    let addresses = ["--client", &client, "--peer", &peer];
    Process::start(&[&args[..], &addresses].concat(), "listening ")
}

/// As large as a chunk can be, or a little less.
fn value(seed: usize) -> Bytes {
    (0..MAX_VALUE - seed * 1_001)
        .map(|i| (i.wrapping_mul(31 + seed) >> 3) as u8)
        .collect()
}

fn key(index: usize) -> ChunkId {
    ChunkId::new([b'k', index as u8])
}

type Store = EcStore<RemoteChains<ManagedMembership>>;

async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + BUDGET;
    while !done().await {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn check(store: &Store, keys: usize) -> Result<()> {
    for index in 0..keys {
        let found = store.read(SOURCE, &key(index)).await?;
        assert!(found.data == Some(value(index)), "key {index}");
    }
    Ok(())
}

fn mapping() -> Command {
    Command::CreateMapping {
        id: CrEcMappingId(1),
        cr: ChainTableId(1),
        ec: ChainTableId(2),
        cr_group_size: 1,
        encoding: EncodingArgs {
            k: 2,
            m: 1,
            word_size: 8,
            codec: Codec::Cauchy,
        },
    }
}

/// Whether this key is a stripe with every fragment in place.
async fn whole(store: &Store, index: usize) -> bool {
    let chains = store.chains();
    let Ok(found) = chains.read(SOURCE, &key(index), 0, 0).await else {
        return false;
    };
    let State::Sealed(bytes) = found.state else {
        return false;
    };
    for placed in Descriptor::decode(&bytes).unwrap().fragments {
        // Only one stripe per key exists, so its fragment is all there is.
        let rows = chains.list(placed.chain, &[], None, 100).await;
        if !rows.is_ok_and(|(rows, _)| rows.len() > index) {
            return false;
        }
    }
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_daemon_converts_and_refills_a_replaced_server() -> Result<()> {
    let name = format!("ec-worker-{}", std::process::id());
    let root = Scratch(PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name));
    fs::create_dir(&root.0)?;
    let managers = free_address();
    let dir = root.0.join("manager").to_str().unwrap().to_owned();
    succeed(&["mgmtd", "format", &dir, "77", "1", &format!("1={managers}")]);
    let _manager = Process::start(&["mgmtd", "run", &dir, &managers], "listening ");
    let mut servers: Vec<_> = (1..=3)
        .map(|n| Some(storage(&root, &managers, n)))
        .collect();

    let client = Arc::new(ManagerClient::new(NodeId(0), 77, vec![managers.clone()])?);
    let chain = |id, targets: &[u64]| Command::SetChain {
        id: ChainId(id),
        targets: targets.iter().copied().map(TargetId).collect(),
    };
    let table = |id, chains: &[u32]| Command::SetTable {
        id: ChainTableId(id),
        chains: chains.iter().copied().map(ChainId).collect(),
    };
    for command in [
        chain(1, &[1, 2, 3]),
        chain(11, &[11]),
        chain(12, &[12]),
        chain(13, &[13]),
        table(1, &[1]),
        table(2, &[11, 12, 13]),
        mapping(),
    ] {
        client.apply(&command, BUDGET).await?;
    }

    let source = Arc::new(ManagedMembership::new(Arc::clone(&client)));
    let blocks = StorageClient::new(Arc::clone(&source), ClientConfig::default())?;
    let store = EcStore::new(RemoteChains::connect(Arc::new(blocks), source).await?);
    let chains = store.chains();
    let all = [1, 11, 12, 13].map(ChainId);
    eventually("all chains serve", async || {
        let _ = chains.refresh().await;
        all.iter().all(|&chain| chains.available(chain))
    })
    .await;
    // Routing can name a server that is not ready yet, and the outcome of a
    // failed update is unknown, so look before each attempt.
    let put = async |index| {
        eventually("a write succeeds", async || {
            let id = key(index);
            let found = chains.read(SOURCE, &id, 0, 1).await;
            if found.is_ok_and(|found| found.version > ChunkVer(0)) {
                return true;
            }
            let change = Change::Put(value(index));
            let result = chains.update(SOURCE, &id, ChunkVer(0), change).await;
            result.is_ok()
        })
        .await;
    };
    let empty = [[1, 2, 3], [11, 12, 13]].map(|targets| occupied(&root, targets));
    for index in 0..KEYS {
        put(index).await;
    }
    let copies = occupied(&root, [1, 2, 3]);

    // A single pass, then the daemon for whatever comes next.
    let report = succeed(&["ec-worker", "once", &managers]);
    assert!(
        report.contains(&format!("convert: converted={KEYS} ")),
        "{report}"
    );
    check(&store, KEYS).await?;
    let after = [[1, 2, 3], [11, 12, 13]].map(|targets| occupied(&root, targets));
    let user: usize = (0..KEYS).map(|index| value(index).len()).sum();
    println!("{user} bytes of data: empty {empty:?}, copies {copies}, then {after:?}");
    let share = |bytes: u64| bytes as f64 / user as f64;
    // Other systems do not give unused parts of a file back in the same way.
    if cfg!(target_os = "linux") {
        assert!((2.9..3.2).contains(&share(copies - empty[0])));
        assert!((1.4..1.7).contains(&share(after[1] - empty[1])));
    }
    let report = succeed(&["ec-worker", "once", &managers, "--verify"]);
    assert_eq!(report, "maintain:\nconvert:\n");
    let options = ["--cold-after=1", "--convert-every=1", "--maintain-every=1"];
    let run = [&["ec-worker", "run", managers.as_str()], &options[..]].concat();
    let _worker = Process::start(&run, "running");
    // A server gives up replaced copies with its next write, or once its disk
    // was idle for two looks.
    tokio::time::sleep(Duration::from_secs(2)).await;
    put(KEYS).await;
    eventually("the daemon converts a new key", async || {
        whole(&store, KEYS).await
    })
    .await;

    // It took the space that the converted copies gave up.
    let reused = occupied(&root, [1, 2, 3]);
    if cfg!(target_os = "linux") {
        assert!(reused < after[0] + (1 << 19), "{after:?}, then {reused}");
    }

    // Reads go on while one server and its fragments are gone.
    drop(servers[2].take());
    check(&store, KEYS + 1).await?;
    servers.push(Some(storage(&root, &managers, 4)));
    // A fragment chain has no other replica, so a new chain replaces it.
    let commands = [
        chain(1, &[1, 2, 4]),
        chain(14, &[14]),
        Command::DeleteMapping(CrEcMappingId(1)),
        table(2, &[11, 12, 14]),
        mapping(),
    ];
    for command in &commands {
        // Refused until the lease of the lost server has ended.
        eventually("the routing change is accepted", async || {
            let result = client.apply(command, BUDGET).await;
            if let Err(error) = &result {
                println!("{command:?}: {error}");
            }
            result.is_ok()
        })
        .await;
    }
    put(KEYS + 1).await;
    eventually("the new server is refilled", async || {
        let _ = chains.refresh().await;
        for index in 0..KEYS + 2 {
            if !whole(&store, index).await {
                return false;
            }
        }
        true
    })
    .await;
    // Another server is lost. Now the rebuilt fragments have to be right.
    drop(servers[0].take());
    check(&store, KEYS + 2).await
}
