//! Real manager processes while their network and disks fail, under load.
//!
//! The test starts itself again in network and mount namespaces of its own.
//! There, each of three managers has its own address and a small disk. Each
//! round breaks one or two managers while clients write, read, hold node
//! leases and give up on requests early. It checks that
//!
//! - no confirmed change is lost or undone, and no read is outdated,
//! - no node goes offline while it holds a lease,
//! - one broken manager does not stop the others, and
//! - everything works again soon after each repair, without help.
//!
//! It needs root, `ip`, `iptables`, `curl`, `fsfreeze` and `mkfs.ext4`, so run it by hand:
//! `cargo test -p threefs-cli --test manager_faults -- --ignored --nocapture`.
//! `THREEFS_FAULT_SEED` repeats the order of faults, but not the exact timing.
#![cfg(target_os = "linux")]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command as Process, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use threefs_core::{NodeId, StatusCode};
use threefs_mgmtd::{Command, ManagerClient};
use threefs_proto::services::{Heartbeat, Label, RegisterNode, TagClients};

const CLUSTER: u64 = 77;
const MANAGERS: usize = 3;
const WRITERS: u32 = 8;
const NODES: u32 = 24;
const HURRIED: u32 = 48;
/// Failover takes up to three seconds, and a client may first wait two more
/// for the old leader.
const PATIENCE: Duration = Duration::from_secs(15);

type Random = Mutex<u64>;

fn random(state: &Random, below: u64) -> u64 {
    let mut state = state.lock().unwrap();
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state % below
}

fn run(program: &str, args: &[&str]) {
    let output = Process::new(program).args(args).output().unwrap();
    assert!(output.status.success(), "{program} {args:?}: {output:?}");
}

fn address(id: usize) -> String {
    format!("10.77.0.{id}:7000")
}

struct Manager {
    id: usize,
    root: PathBuf,
    child: Option<Child>,
    frozen: bool,
}

impl Manager {
    fn disk(&self) -> String {
        self.root
            .join(format!("disk{}", self.id))
            .display()
            .to_string()
    }

    fn create(id: usize, root: &Path) -> Self {
        let manager = Self {
            id,
            root: root.to_owned(),
            child: None,
            frozen: false,
        };
        let (net, outer) = (format!("m{id}"), format!("v{id}"));
        run("ip", &["netns", "add", &net]);
        let pair = [
            "link", "add", &outer, "type", "veth", "peer", "name", "eth0",
        ];
        run("ip", &[&pair[..], &["netns", &net]].concat());
        run("ip", &["link", "set", &outer, "master", "br0", "up"]);
        let addr = format!("10.77.0.{id}/24");
        run("ip", &["-n", &net, "addr", "add", &addr, "dev", "eth0"]);
        run("ip", &["-n", &net, "link", "set", "eth0", "up"]);
        run("ip", &["-n", &net, "link", "set", "lo", "up"]);

        let (disk, image) = (manager.disk(), format!("{}.img", manager.disk()));
        fs::create_dir(&disk).unwrap();
        File::create(&image).unwrap().set_len(64 << 20).unwrap();
        run("mkfs.ext4", &["-q", &image]);
        run("mount", &["-o", "loop", &image, &disk]);
        let founders: Vec<_> = (1..=MANAGERS)
            .map(|id| format!("{id}={}", address(id)))
            .collect();
        let (data, id, cluster) = (format!("{disk}/data"), id.to_string(), CLUSTER.to_string());
        let mut args = vec!["mgmtd", "format", &data, &cluster, &id];
        args.extend(founders.iter().map(String::as_str));
        run(env!("CARGO_BIN_EXE_threefs"), &args);
        manager
    }

    fn start(&mut self) {
        let log = self.root.join(format!("manager{}.log", self.id));
        let log = OpenOptions::new().create(true).append(true).open(log);
        let log = log.unwrap();
        let child = Process::new("ip")
            .args(["netns", "exec", &format!("m{}", self.id)])
            .arg(env!("CARGO_BIN_EXE_threefs"))
            .args(["mgmtd", "run", &format!("{}/data", self.disk())])
            .arg(address(self.id))
            .env("THREEFS_METRICS_ADDR", "127.0.0.1:7001")
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn();
        self.child = Some(child.unwrap());
    }

    fn signal(&self, name: &str) {
        let pid = self.child.as_ref().unwrap().id().to_string();
        run("kill", &[name, &pid]);
    }

    fn kill(&mut self) {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    fn exited(&mut self) -> bool {
        let child = self.child.as_mut();
        child.is_some_and(|child| child.try_wait().unwrap().is_some())
    }

    fn filter(&self, rule: &[&str]) {
        let net = format!("m{}", self.id);
        let program = ["netns", "exec", &net, "iptables", "-w"];
        run("ip", &[&program[..], rule].concat());
    }

    fn freeze(&mut self, on: bool) {
        if self.frozen != on {
            run("fsfreeze", &[if on { "-f" } else { "-u" }, &self.disk()]);
            self.frozen = on;
        }
    }

    fn ballast(&self) -> PathBuf {
        Path::new(&self.disk()).join("ballast")
    }

    fn fill(&self) {
        let mut file = File::create(self.ballast()).unwrap();
        for size in [1 << 20, 4096, 1] {
            while file.write_all(&vec![7; size]).is_ok() {}
        }
        let _ = file.sync_all();
    }

    /// From its metrics: the committed index, if it answers.
    fn commit(&self) -> Option<u64> {
        let net = format!("m{}", self.id);
        let output = Process::new("ip")
            .args([
                "netns",
                "exec",
                &net,
                "curl",
                "-s",
                "--noproxy",
                "127.0.0.1",
            ])
            .args(["--max-time", "1", "http://127.0.0.1:7001/metrics"])
            .output()
            .unwrap();
        let text = String::from_utf8(output.stdout).ok()?;
        let line = text
            .lines()
            .find(|line| line.starts_with(COMMIT_METRIC) && !line.starts_with('#'))?;
        line.split_whitespace().last()?.parse().ok()
    }
}

impl Drop for Manager {
    fn drop(&mut self) {
        // A process that waits for a frozen disk cannot be killed.
        self.freeze(false);
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

const COMMIT_METRIC: &str = "threefs_manager_commit_index";

#[derive(Debug, Clone, Copy)]
enum Fault {
    /// Nothing that this manager sends to another one arrives there.
    OneWay(usize),
    /// It hears everybody, but nobody hears it.
    Mute,
    /// Nobody hears it for most of each second.
    Flapping,
    /// The other way round.
    Deaf,
    Isolated,
    Killed,
    Paused,
    /// Each write can take up to 300 ms.
    SlowDisk,
    StuckDisk,
    FullDisk,
}

impl Fault {
    fn pick(rng: &Random, manager: usize) -> Self {
        let other = (manager + random(rng, 2) as usize) % MANAGERS + 1;
        match random(rng, 12) {
            0..=2 => Self::OneWay(other),
            3 => Self::Mute,
            4 => Self::Deaf,
            5 => Self::Isolated,
            6 => Self::Killed,
            7 => Self::Paused,
            8 => Self::SlowDisk,
            9 => Self::StuckDisk,
            10 => Self::Flapping,
            _ => Self::FullDisk,
        }
    }

    fn start(self, manager: &mut Manager) {
        match self {
            Self::OneWay(to) => {
                let to = format!("10.77.0.{to}");
                manager.filter(&["-A", "OUTPUT", "-d", &to, "-j", "DROP"]);
            }
            Self::Mute => manager.filter(&["-P", "OUTPUT", "DROP"]),
            Self::Deaf => manager.filter(&["-P", "INPUT", "DROP"]),
            Self::Isolated => {
                manager.filter(&["-P", "OUTPUT", "DROP"]);
                manager.filter(&["-P", "INPUT", "DROP"]);
            }
            Self::Killed => manager.kill(),
            Self::Paused => manager.signal("-STOP"),
            Self::SlowDisk | Self::Flapping => {}
            Self::StuckDisk => manager.freeze(true),
            Self::FullDisk => manager.fill(),
        }
    }

    fn stop(self, manager: &mut Manager) {
        match self {
            Self::OneWay(_) => manager.filter(&["-F", "OUTPUT"]),
            Self::Mute | Self::Deaf | Self::Isolated | Self::Flapping => {
                manager.filter(&["-P", "OUTPUT", "ACCEPT"]);
                manager.filter(&["-P", "INPUT", "ACCEPT"]);
            }
            Self::Killed => manager.start(),
            Self::Paused => manager.signal("-CONT"),
            Self::SlowDisk | Self::StuckDisk => manager.freeze(false),
            Self::FullDisk => {
                fs::remove_file(manager.ballast()).unwrap();
                // It stops when it cannot write. A service manager would
                // start it again.
                if manager.exited() {
                    manager.child = None;
                    manager.start();
                }
            }
        }
    }
}

#[derive(Default)]
struct Register {
    attempted: AtomicU64,
    confirmed: AtomicU64,
}

#[derive(Default)]
struct Held {
    /// Zero while it registers.
    incarnation: u64,
    until: Option<Instant>,
}

struct Load {
    random: Random,
    stop: AtomicBool,
    registers: Vec<Register>,
    nodes: Vec<Mutex<Held>>,
    configs: Mutex<BTreeMap<u64, u32>>,
    /// Time and longest pause between confirmed writes.
    writes: Mutex<(Instant, Duration)>,
    counts: [AtomicU64; 4],
    problems: Mutex<Vec<String>>,
}

impl Load {
    fn problem(&self, text: String) {
        eprintln!("PROBLEM: {text}");
        self.problems.lock().unwrap().push(text);
    }

    fn wrote(&self) {
        let (now, mut writes) = (Instant::now(), self.writes.lock().unwrap());
        writes.1 = writes.1.max(now - writes.0);
        writes.0 = now;
        self.counts[0].fetch_add(1, SeqCst);
    }

    /// The longest pause so far, including the current one.
    fn pause(&self, restart: bool) -> Duration {
        let (now, mut writes) = (Instant::now(), self.writes.lock().unwrap());
        let longest = writes.1.max(now - writes.0);
        if restart {
            *writes = (now, Duration::ZERO);
        }
        longest
    }

    fn running(&self) -> bool {
        !self.stop.load(SeqCst)
    }
}

fn client(id: u32) -> ManagerClient {
    let managers = (1..=MANAGERS).map(address).collect();
    ManagerClient::new(NodeId(id), CLUSTER, managers).unwrap()
}

fn tag(id: u32, value: u64) -> Command {
    Command::TagNode {
        id: NodeId(id),
        set: BTreeMap::from([("value".to_owned(), value.to_string())]),
        remove: Vec::new(),
    }
}

const BUDGET: Duration = Duration::from_secs(10);

/// The only one to change its node's label, so it knows what must be there.
async fn write(load: Arc<Load>, writer: u32) {
    let client = client(5000 + writer);
    let register = &load.registers[writer as usize];
    for value in 1.. {
        if !load.running() {
            return;
        }
        register.attempted.store(value, SeqCst);
        match client.apply(&tag(1000 + writer, value), BUDGET).await {
            Ok(_) => {
                register.confirmed.store(value, SeqCst);
                load.wrote();
            }
            Err(error)
                if matches!(
                    error.code(),
                    StatusCode::TimedOut | StatusCode::Unavailable | StatusCode::VersionMismatch
                ) => {}
            Err(error) => load.problem(format!("write: {error}")),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Each version of a configuration belongs to one of the competing writers.
async fn configure(load: Arc<Load>, writer: u32) {
    let client = client(5100 + writer);
    while load.running() {
        let known = load
            .configs
            .lock()
            .unwrap()
            .last_key_value()
            .map_or(0, |(v, _)| *v);
        let content = format!("writer {writer}");
        let result = client
            .set_config("storage", known, content, String::new(), BUDGET)
            .await;
        if let Ok(version) = result {
            let before = load.configs.lock().unwrap().insert(version, writer);
            if let Some(other) = before {
                load.problem(format!("config {version} belongs to {other} and {writer}"));
            }
            load.wrote();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn read(load: Arc<Load>, reader: u32) {
    let client = client(5200 + reader);
    while load.running() {
        let confirmed: Vec<_> = load
            .registers
            .iter()
            .map(|register| register.confirmed.load(SeqCst))
            .collect();
        let held = |load: &Load| -> Vec<_> {
            let held = load.nodes.iter().map(|held| held.lock().unwrap());
            held.map(|held| (held.incarnation, held.until)).collect()
        };
        let before = held(&load);
        let Ok(routing) = client.routing(Default::default(), BUDGET).await else {
            continue;
        };
        let (now, after) = (Instant::now(), held(&load));
        let routing = routing.expect("the table is not empty");
        for (writer, confirmed) in (0..).zip(confirmed) {
            let node = &routing.nodes[&NodeId(1000 + writer)];
            let value = node.tags.get("value").map_or(0, |v| v.parse().unwrap());
            let attempted = load.registers[writer as usize].attempted.load(SeqCst);
            if value < confirmed || value > attempted {
                load.problem(format!(
                    "register {writer} is {value} at {:?}, confirmed {confirmed}, attempted {attempted}",
                    routing.version
                ));
            }
        }
        for (id, (before, after)) in (1..).zip(before.into_iter().zip(after)) {
            // Only if it kept one incarnation and its lease for the whole read.
            if before.0 == 0 || before.0 != after.0 || before.1.is_none_or(|until| until <= now) {
                continue;
            }
            let node = &routing.nodes[&NodeId(id)];
            if !node.online || node.incarnation != before.0 {
                load.problem(format!(
                    "node {id} lost its place during its lease: {node:?}"
                ));
            }
        }
        load.counts[1].fetch_add(1, SeqCst);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A storage node without targets that keeps its lease.
async fn hold(load: Arc<Load>, client: Arc<ManagerClient>, id: u32) {
    let held = &load.nodes[id as usize - 1];
    while load.running() {
        let incarnation = held.lock().unwrap().incarnation;
        if incarnation == 0 {
            let request = RegisterNode {
                cluster: CLUSTER,
                node: NodeId(id),
                addr: format!("10.1.0.{id}:1"),
                peer_addr: None,
                targets: Vec::new(),
            };
            if let Ok(reply) = client.call(&request, BUDGET).await {
                held.lock().unwrap().incarnation = reply.incarnation;
            }
            continue;
        }
        let request = Heartbeat {
            cluster: CLUSTER,
            node: NodeId(id),
            incarnation,
            targets: Vec::new(),
            unreachable: Vec::new(),
        };
        let sent = Instant::now();
        match client.call(&request, Duration::from_secs(3)).await {
            Ok(reply) => {
                let until = sent + Duration::from_micros(reply.lease_micros);
                held.lock().unwrap().until = Some(until);
                load.counts[2].fetch_add(1, SeqCst);
            }
            Err(error) if error.code() == StatusCode::VersionMismatch => {
                let mut held = held.lock().unwrap();
                if held.until.is_some_and(|until| until > Instant::now()) {
                    load.problem(format!("node {id} was replaced during its lease: {error}"));
                }
                *held = Held::default();
                continue;
            }
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Gives up on most requests, at any point of their way.
async fn hurry(load: Arc<Load>, client: Arc<ManagerClient>, id: u32) {
    for value in 0u64.. {
        if !load.running() {
            return;
        }
        let budget = Duration::from_micros(200 + random(&load.random, 60_000));
        // This does not change the routing table, which would make the writers
        // start over.
        let request = TagClients {
            cluster: CLUSTER,
            universal: format!("client {id}"),
            set: vec![Label {
                key: "value".into(),
                value: value.to_string(),
            }],
            remove: Vec::new(),
        };
        if client.call(&request, budget).await.is_ok() {
            load.counts[3].fetch_add(1, SeqCst);
        }
        let pause = random(&load.random, 200);
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
}

/// All managers run, answer, and have the same log up to now.
async fn settled(managers: &[Arc<Mutex<Manager>>]) -> bool {
    let commits = || -> Option<Vec<u64>> {
        let all = managers.iter();
        all.map(|manager| manager.lock().unwrap().commit())
            .collect()
    };
    let Some(first) = tokio::task::block_in_place(commits) else {
        return false;
    };
    let goal = first.into_iter().max();
    tokio::time::sleep(Duration::from_millis(500)).await;
    tokio::task::block_in_place(commits).is_some_and(|now| now.into_iter().min() >= goal)
}

async fn wait_until_settled(load: &Load, managers: &[Arc<Mutex<Manager>>]) -> Option<Duration> {
    let start = Instant::now();
    let written = load.counts[0].load(SeqCst);
    while start.elapsed() < PATIENCE * 2 {
        if load.counts[0].load(SeqCst) > written && settled(managers).await {
            return Some(start.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    None
}

async fn torture(root: &Path, seed: u64, rounds: u64) -> Vec<String> {
    let managers: Vec<_> = (1..=MANAGERS)
        .map(|id| {
            let mut manager = Manager::create(id, root);
            manager.start();
            Arc::new(Mutex::new(manager))
        })
        .collect();
    let admin = client(1);
    let register = |id| Command::AddNode(NodeId(id));
    for id in 1000..1000 + WRITERS {
        admin.apply(&register(id), BUDGET * 3).await.unwrap();
    }
    for id in 1..=NODES {
        admin.apply(&register(id), BUDGET).await.unwrap();
    }
    let load = Arc::new(Load {
        random: Mutex::new(seed.rotate_left(32) | 1),
        stop: AtomicBool::new(false),
        registers: (0..WRITERS).map(|_| Register::default()).collect(),
        nodes: (0..NODES).map(|_| Mutex::default()).collect(),
        configs: Mutex::default(),
        writes: Mutex::new((Instant::now(), Duration::ZERO)),
        counts: Default::default(),
        problems: Mutex::default(),
    });
    let mut tasks = tokio::task::JoinSet::new();
    for id in 0..WRITERS {
        tasks.spawn(write(Arc::clone(&load), id));
    }
    for id in 0..2 {
        tasks.spawn(configure(Arc::clone(&load), id));
        tasks.spawn(read(Arc::clone(&load), id));
    }
    let shared: Vec<_> = (0..4).map(|id| Arc::new(client(5300 + id))).collect();
    for id in 1..=NODES {
        tasks.spawn(hold(
            Arc::clone(&load),
            Arc::clone(&shared[id as usize % 2]),
            id,
        ));
    }
    for id in 0..HURRIED {
        let client = Arc::clone(&shared[2 + id as usize % 2]);
        tasks.spawn(hurry(Arc::clone(&load), client, id));
    }

    let rng: Random = Mutex::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    for round in 1..=rounds {
        let leader = admin.managers(BUDGET).await.ok().and_then(|m| m.leader);
        let leader = leader.map_or(1, |id| id.get() as usize);
        let first = match random(&rng, 3) {
            0 => random(&rng, MANAGERS as u64) as usize + 1,
            _ => leader,
        };
        let mut faults = vec![(first, Fault::pick(&rng, first))];
        if random(&rng, 4) == 0 {
            let second = first % MANAGERS + 1;
            faults.push((second, Fault::pick(&rng, second)));
        }
        let length = Duration::from_millis(4000 + random(&rng, 16_000));
        load.pause(true);
        for &(id, fault) in &faults {
            tokio::task::block_in_place(|| fault.start(&mut managers[id - 1].lock().unwrap()));
        }
        let (start, mut step) = (Instant::now(), 0);
        while start.elapsed() < length {
            for &(id, fault) in &faults {
                let mut manager = managers[id - 1].lock().unwrap();
                tokio::task::block_in_place(|| match fault {
                    // Frozen for 300 ms, then free for 50 ms.
                    Fault::SlowDisk => manager.freeze(step % 7 != 6),
                    Fault::Flapping if step % 20 == 0 => {
                        manager.filter(&["-P", "OUTPUT", "DROP"]);
                    }
                    Fault::Flapping if step % 20 == 14 => {
                        manager.filter(&["-P", "OUTPUT", "ACCEPT"]);
                    }
                    _ => {}
                });
            }
            step += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let pause = load.pause(false);
        for &(id, fault) in &faults {
            tokio::task::block_in_place(|| fault.stop(&mut managers[id - 1].lock().unwrap()));
        }
        if faults.len() == 1 && pause > PATIENCE {
            load.problem(format!("no write for {pause:?} with {faults:?}"));
        }
        let recovery = wait_until_settled(&load, &managers).await;
        if recovery.is_none() {
            let commits: Vec<_> = managers
                .iter()
                .map(|m| m.lock().unwrap().commit())
                .collect();
            load.problem(format!("no recovery after {faults:?}, commits {commits:?}"));
        }
        println!(
            "round {round}: leader {leader}, {faults:?} for {length:.1?}: \
             longest pause {pause:.1?}, settled after {recovery:.1?}"
        );
        for manager in &managers {
            let mut manager = manager.lock().unwrap();
            if manager.exited() {
                load.problem(format!("manager {} stopped by itself", manager.id));
            }
        }
        if !load.problems.lock().unwrap().is_empty() {
            break;
        }
    }
    load.stop.store(true, SeqCst);
    while let Some(task) = tasks.join_next().await {
        if let Err(error) = task {
            load.problem(format!("a client failed: {error}"));
        }
    }

    // Everything confirmed is on disk, not only in memory.
    for manager in &managers {
        manager.lock().unwrap().kill();
    }
    for manager in &managers {
        manager.lock().unwrap().start();
    }
    let fresh = client(2);
    match fresh.routing(Default::default(), BUDGET * 3).await {
        Ok(routing) => {
            let routing = routing.unwrap();
            for (writer, register) in (0..).zip(&load.registers) {
                let tags = &routing.nodes[&NodeId(1000 + writer)].tags;
                let value: u64 = tags.get("value").map_or(0, |v| v.parse().unwrap());
                let confirmed = register.confirmed.load(SeqCst);
                if value < confirmed {
                    load.problem(format!("lost: {writer} is {value}, not {confirmed}"));
                }
            }
        }
        Err(error) => load.problem(format!("no start after the end: {error}")),
    }
    let [writes, reads, beats, hurried] = load.counts.each_ref().map(|count| count.load(SeqCst));
    println!(
        "{writes} writes, {reads} reads, {beats} heartbeats, {hurried} hurried requests in time"
    );
    load.problems.lock().unwrap().clone()
}

fn number(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|value| value.parse().unwrap())
}

#[test]
#[ignore = "needs root and network tools, and takes minutes"]
fn managers_survive_broken_networks_and_disks() {
    const INSIDE: &str = "THREEFS_FAULT_ROOT";
    let Some(root) = std::env::var_os(INSIDE).map(PathBuf::from) else {
        let name = format!("faults-{}", std::process::id());
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        fs::create_dir(&root).unwrap();
        let status = Process::new("unshare")
            .args(["--net", "--mount"])
            .arg(std::env::current_exe().unwrap())
            .args(["managers_survive", "--ignored", "--nocapture"])
            .env(INSIDE, &root)
            .status()
            .unwrap();
        assert!(
            status.success(),
            "the managers' logs are in {}",
            root.display()
        );
        fs::remove_dir_all(&root).unwrap();
        return;
    };
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let seed = number("THREEFS_FAULT_SEED").unwrap_or(now.unwrap().subsec_nanos().into());
    println!("THREEFS_FAULT_SEED={seed}");
    fs::create_dir_all("/run/netns").unwrap();
    run("mount", &["-t", "tmpfs", "tmpfs", "/run/netns"]);
    run("ip", &["link", "set", "lo", "up"]);
    run("ip", &["link", "add", "br0", "type", "bridge"]);
    run("ip", &["addr", "add", "10.77.0.254/24", "dev", "br0"]);
    run("ip", &["link", "set", "br0", "up"]);
    let rounds = number("THREEFS_FAULT_ROUNDS").unwrap_or(12);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let problems = runtime.block_on(torture(&root, seed, rounds));
    let distinct: BTreeSet<_> = problems.iter().collect();
    assert!(distinct.is_empty(), "seed {seed}: {distinct:#?}");
}
