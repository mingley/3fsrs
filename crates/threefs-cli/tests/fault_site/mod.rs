//! A whole cluster of separate processes that fail at random: managers,
//! metadata servers, storage servers and mounts. Further processes can join.
//!
//! [`Site::torment`] kills, pauses and restarts them and takes disks away. A
//! seed decides what happens in which order, but not the timing of the
//! processes, so a seed repeats the plan and not always the outcome.
//! [`Site::heal`] ends all faults, and fails unless every replica serves again.
//! Only processes that this module started get a signal.
//!
//! [`load::Load`] works on the mounts meanwhile and knows what was confirmed.
//!
//! This process must not open files on the mounts while processes start. A new
//! process closes its copies of them, which waits for an answer of the mount,
//! and that may need the very server that is about to start.

#![allow(dead_code)]

pub mod load;

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use threefs_chunk::EngineConfig;
use threefs_core::TargetId;
use threefs_storage::format_target;

use crate::ports::free_addr;

const CLUSTER: &str = "77";
const START: Duration = Duration::from_secs(90);
const STEP: Duration = Duration::from_millis(20);

pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }

    pub fn millis(&mut self, from: u64, to: u64) -> Duration {
        Duration::from_millis(from + self.below(to - from))
    }

    pub fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[self.below(from.len() as u64) as usize]
    }
}

pub struct Setup {
    /// Names the directory of this run.
    pub name: String,
    pub seed: u64,
    /// Three replicas of each chain are spread over at least three servers.
    pub storage_servers: usize,
    pub chains: usize,
    pub mounts: usize,
    /// More options of `threefs storage format`.
    pub format: Vec<String>,
    /// Instead of that command, for targets of less than a GiB.
    pub layout: Option<EngineConfig>,
    /// More options of `threefs storage run`.
    pub storage: Vec<String>,
    /// Chains for fragments, with one target each. Half of them hold data, the
    /// other half parity. Zero leaves out erasure coding.
    pub fragments: usize,
}

/// The chains for fragments come after this number.
pub const FRAGMENTS: usize = 100;

impl Setup {
    pub fn new(name: &str, seed: u64) -> Self {
        Self {
            name: name.to_owned(),
            seed,
            storage_servers: 4,
            chains: 4,
            mounts: 2,
            format: vec!["--gib".to_owned(), "2".to_owned()],
            layout: None,
            storage: Vec::new(),
            fragments: 0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Manager,
    Metadata,
    Storage,
    Mount,
    /// Added by the caller.
    Other,
}

/// What a worker needs to know about its mount. The workers are another
/// process, so this is in a file next to the directory.
pub struct MountState {
    pub path: PathBuf,
    /// A number that is odd while the mount is there. Every end and every
    /// start counts.
    generation: File,
}

impl MountState {
    pub fn open(path: PathBuf) -> Self {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        let generation = options.open(path.with_extension("generation")).unwrap();
        Self { path, generation }
    }

    fn generation(&self) -> u64 {
        let mut number = [0; 8];
        // Empty at first.
        let _ = self.generation.read_exact_at(&mut number, 0);
        u64::from_le_bytes(number)
    }

    fn advance(&self) {
        let next = self.generation() + 1;
        self.generation
            .write_all_at(&next.to_le_bytes(), 0)
            .unwrap();
    }

    /// A number that stays the same as long as this mount lives.
    pub fn alive(&self) -> Option<u64> {
        Some(self.generation()).filter(|generation| generation % 2 == 1)
    }
}

struct Process {
    name: String,
    kind: Kind,
    args: Vec<String>,
    log: PathBuf,
    /// The line that says that it is ready begins with this.
    ready: &'static str,
    child: Option<Child>,
    /// Where the output of the running process starts in the log.
    output: u64,
    is_ready: bool,
    paused: bool,
    /// When to start it again, or to let it go on.
    due: Option<Instant>,
    started: Instant,
    mount: Option<Arc<MountState>>,
}

impl Process {
    fn spawn(&mut self) {
        assert!(self.child.is_none());
        let log = OpenOptions::new().append(true).create(true).open(&self.log);
        let mut log = log.unwrap();
        self.output = log.seek(SeekFrom::End(0)).unwrap();
        self.child = Some(
            Command::new(env!("CARGO_BIN_EXE_threefs"))
                .args(&self.args)
                .stdin(Stdio::null())
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        (self.is_ready, self.due) = (false, None);
        self.started = Instant::now();
    }

    fn signal(&self, signal: &str) {
        // Not reaped yet, so the number cannot belong to anyone else.
        let pid = self.child.as_ref().unwrap().id().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status();
        assert!(sent.unwrap().success());
    }

    fn kill(&mut self) {
        if let Some(mount) = &self.mount
            && mount.alive().is_some()
        {
            mount.advance();
        }
        if let Some(mut child) = self.child.take() {
            child.kill().unwrap();
            child.wait().unwrap();
        }
        (self.paused, self.due, self.is_ready) = (false, None, false);
        if let Some(mount) = &self.mount {
            unmount(&mount.path);
        }
    }

    fn output(&self) -> String {
        let mut text = Vec::new();
        let mut log = File::open(&self.log).unwrap();
        log.seek(SeekFrom::Start(self.output)).unwrap();
        log.read_to_end(&mut text).unwrap();
        String::from_utf8_lossy(&text).into_owned()
    }
}

/// Remove a mount that belongs to this site, if it is there.
fn unmount(path: &Path) {
    // A dead mount answers with an error.
    let device = |path: &Path| fs::metadata(path).map(|info| info.dev()).ok();
    for _ in 0..3 {
        if device(path) == device(path.parent().unwrap()) {
            return;
        }
        let _ = Command::new("umount")
            .arg("-l")
            .arg(path)
            .stderr(Stdio::null())
            .status();
    }
    panic!("{} cannot be unmounted", path.display());
}

struct Target {
    id: usize,
    server: usize,
    dir: PathBuf,
    state: Disk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Disk {
    Present,
    /// The managers were told to disable it. Enabled again when due.
    Disabled(Instant),
    /// The directory has another name. Back when due.
    Missing(Instant),
}

pub struct Site {
    pub root: PathBuf,
    /// Addresses of the managers.
    pub managers: String,
    pub mounts: Vec<Arc<MountState>>,
    processes: Vec<Process>,
    targets: Vec<Target>,
    /// Commands to the managers that may still wait for an answer.
    commands: Vec<Child>,
    rng: Rng,
    start: Instant,
    events: File,
    pub faults: usize,
}

fn may_mount() -> bool {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let mask = status.lines().find_map(|line| line.strip_prefix("CapEff:"));
    let mask = u64::from_str_radix(mask.unwrap().trim(), 16).unwrap();
    mask & (1 << 21) != 0 && Path::new("/dev/fuse").exists()
}

impl Site {
    /// `None` where nobody can mount, after saying so.
    pub fn start(setup: &Setup) -> Option<Self> {
        if setup.mounts > 0 && !may_mount() {
            eprintln!("not run: this needs /dev/fuse and CAP_SYS_ADMIN");
            return None;
        }
        assert!(setup.storage_servers >= 3);
        let name = format!("{}-{}-{}", setup.name, setup.seed, std::process::id());
        let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        fs::create_dir(&root).unwrap();
        let addrs = |count| {
            (0..count)
                .map(|_| free_addr().to_string())
                .collect::<Vec<_>>()
        };
        let (managers, metadata) = (addrs(3), addrs(3));
        let members = |addrs: &[String]| {
            let pairs = (1..).zip(addrs);
            pairs
                .map(|(id, addr)| format!("{id}={addr}"))
                .collect::<Vec<_>>()
        };
        let mut site = Self {
            events: File::create(root.join("events.log")).unwrap(),
            managers: managers.join(","),
            mounts: Vec::new(),
            processes: Vec::new(),
            targets: Vec::new(),
            commands: Vec::new(),
            rng: Rng(setup.seed),
            start: Instant::now(),
            faults: 0,
            root,
        };
        for (id, addr) in (1..).zip(&managers) {
            let (dir, id) = (site.dir(&format!("manager{id}")), id.to_string());
            let mut format = vec!["mgmtd", "format", &dir, CLUSTER, &id];
            let founders = members(&managers);
            format.extend(founders.iter().map(String::as_str));
            site.run(&format, "");
            let run = ["mgmtd", "run", &dir, addr];
            site.launch(&format!("manager{id}"), Kind::Manager, &run, "listening ");
        }
        site.ready();

        let servers = setup.storage_servers;
        let mut disks = vec![Vec::new(); servers];
        let replicas = setup.chains * 3;
        for target in 0..replicas + setup.fragments {
            let server = match target.checked_sub(replicas) {
                Some(fragment) => fragment % servers,
                None => (target / 3 + target % 3) % servers,
            };
            let (dir, id) = (site.dir(&format!("target{}", target + 1)), target + 1);
            let number = id.to_string();
            if let Some(layout) = setup.layout {
                let cluster = CLUSTER.parse().unwrap();
                format_target(Path::new(&dir), cluster, TargetId(id as u64), layout).unwrap();
            } else {
                let mut format = vec!["storage", "format", &dir, CLUSTER, &number];
                format.extend(setup.format.iter().map(String::as_str));
                site.run(&format, "");
            }
            disks[server].push(format!("{id}={dir}"));
            site.targets.push(Target {
                id,
                server,
                dir: dir.into(),
                state: Disk::Present,
            });
        }
        let managers = site.managers.clone();
        for (id, disks) in (1..).zip(&disks) {
            let (addrs, id) = (addrs(2), id.to_string());
            let mut run = vec!["storage", "run", &managers, CLUSTER, &id];
            run.extend(disks.iter().map(String::as_str));
            run.extend(["--client", &addrs[0], "--peer", &addrs[1]]);
            run.extend(setup.storage.iter().map(String::as_str));
            site.launch(&format!("storage{id}"), Kind::Storage, &run, "listening ");
        }
        site.ready();
        for chain in 0..setup.chains {
            let targets = [1, 2, 3].map(|replica| chain * 3 + replica);
            let change = format!(
                r#"{{"SetChain":{{"id":{},"targets":{targets:?}}}}}"#,
                chain + 1
            );
            site.run(&["mgmtd", "send", &managers], &change);
        }
        let chains: Vec<_> = (1..=setup.chains).collect();
        let change = format!(r#"{{"SetTable":{{"id":1,"chains":{chains:?}}}}}"#);
        site.run(&["mgmtd", "send", &managers], &change);

        if setup.fragments > 0 {
            let chains: Vec<_> = (1..=setup.fragments).map(|n| FRAGMENTS + n).collect();
            for (chain, target) in chains.iter().zip(replicas + 1..) {
                let change = format!(r#"{{"SetChain":{{"id":{chain},"targets":[{target}]}}}}"#);
                site.run(&["mgmtd", "send", &managers], &change);
            }
            let (k, group) = (setup.fragments / 2, setup.chains);
            let m = setup.fragments - k;
            for change in [
                format!(r#"{{"SetTable":{{"id":2,"chains":{chains:?}}}}}"#),
                format!(
                    r#"{{"CreateMapping":{{"id":1,"cr":1,"ec":2,"cr_group_size":{group},
                    "encoding":{{"k":{k},"m":{m},"word_size":8,"codec":"Cauchy"}}}}}}"#
                ),
            ] {
                site.run(&["mgmtd", "send", &managers], &change);
            }
        }

        let servers = members(&metadata);
        site.run(&["meta", "format", &managers, &servers[0]], "");
        for id in 1..=3 {
            let (dir, number) = (site.dir(&format!("meta{id}")), id.to_string());
            let servers = servers.join(",");
            // Small chunks, so that a write often takes several chains.
            let run = [
                "meta", "run", &number, &dir, &servers, &managers, "1", "4", "65536",
            ];
            let run = [&run[..], &["--removal-delay", "1"]].concat();
            site.launch(&format!("meta{id}"), Kind::Metadata, &run, "serving ");
        }
        site.ready();
        for id in 1..=setup.mounts {
            // The first keeps names for a second. The others always ask.
            let timeout = ["--timeout=1", "--timeout=0"][usize::from(id > 1)];
            site.mount(&format!("mount{id}"), &[timeout]);
        }
        site.ready();
        site.note("everything runs");
        Some(site)
    }

    fn dir(&self, name: &str) -> String {
        self.root.join(name).to_str().unwrap().to_owned()
    }

    /// Write down what happens, next to the logs of the processes.
    pub fn note(&mut self, what: &str) {
        let at = self.start.elapsed().as_secs_f64();
        writeln!(self.events, "{at:8.2} {what}").unwrap();
    }

    /// Run a command of `threefs` until it succeeds.
    pub fn run(&self, args: &[&str], input: &str) -> String {
        let deadline = Instant::now() + START;
        loop {
            let mut child = Command::new(env!("CARGO_BIN_EXE_threefs"))
                .args(args)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            // A command that fails early does not read its input.
            let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
            let output = child.wait_with_output().unwrap();
            if output.status.success() {
                return String::from_utf8_lossy(&output.stdout).into_owned();
            }
            assert!(Instant::now() < deadline, "{args:?}: {output:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Start one more process, which then fails like the others. It is ready
    /// once a line of its output begins with `ready`.
    pub fn launch(&mut self, name: &str, kind: Kind, args: &[&str], ready: &'static str) {
        let mut process = Process {
            name: name.to_owned(),
            kind,
            args: args.iter().map(|&arg| arg.to_owned()).collect(),
            log: self.root.join(format!("{name}.log")),
            ready,
            child: None,
            output: 0,
            is_ready: false,
            paused: false,
            due: None,
            started: Instant::now(),
            mount: None,
        };
        process.spawn();
        self.processes.push(process);
    }

    fn mount(&mut self, name: &str, options: &[&str]) {
        let path = self.root.join(name);
        fs::create_dir(&path).unwrap();
        let (dir, cluster) = (self.dir(name), format!("cluster:{}", self.managers));
        let args = [&["fuse", &cluster, &dir], options].concat();
        self.launch(name, Kind::Mount, &args, "mounted on ");
        let state = Arc::new(MountState::open(path));
        self.processes.last_mut().unwrap().mount = Some(Arc::clone(&state));
        self.mounts.push(state);
    }

    /// A mount that has seen nothing so far. It takes no part in faults,
    /// so call this after [`Self::heal`].
    pub fn fresh_mount(&mut self) -> PathBuf {
        let name = format!("fresh{}", self.mounts.len());
        self.mount(&name, &[]);
        self.ready();
        self.mounts.last().unwrap().path.clone()
    }

    /// Look after all processes. Panics if one ended that nobody killed.
    fn tend(&mut self) {
        let now = Instant::now();
        let mut notes = Vec::new();
        for process in &mut self.processes {
            let Some(child) = &mut process.child else {
                if process.due.is_some_and(|due| due <= now) {
                    notes.push(format!("{} starts", process.name));
                    process.spawn();
                }
                continue;
            };
            if process.paused && process.due.is_some_and(|due| due <= now) {
                process.signal("-CONT");
                (process.paused, process.due) = (false, None);
                notes.push(format!("{} goes on", process.name));
            } else if let Some(status) = child.try_wait().unwrap() {
                let output = process.output();
                let last: Vec<_> = output.lines().rev().take(3).collect();
                let crashed = output.contains("panicked");
                assert!(
                    !process.is_ready && !crashed,
                    "{} ended by itself with {status}: {last:?}",
                    process.name
                );
                // Refused for now, for instance during an election.
                process.child = None;
                process.due = Some(now + Duration::from_millis(300));
                notes.push(format!("{} did not start: {last:?}", process.name));
            } else if !process.is_ready && !process.paused {
                let output = process.output();
                process.is_ready = output.lines().any(|line| line.starts_with(process.ready));
                if process.is_ready {
                    if let Some(mount) = &process.mount {
                        mount.advance();
                    }
                    let took = process.started.elapsed().as_secs_f64();
                    notes.push(format!("{} is ready after {took:.1} s", process.name));
                }
            }
        }
        self.commands
            .retain_mut(|child| child.try_wait().unwrap().is_none());
        for note in notes {
            self.note(&note);
        }
    }

    /// Wait until every process runs.
    fn ready(&mut self) {
        let deadline = Instant::now() + START;
        loop {
            self.tend();
            let waiting = self.processes.iter().find(|process| !process.is_ready);
            let Some(waiting) = waiting else { return };
            let output = waiting.output();
            assert!(
                Instant::now() < deadline,
                "{} does not get ready: {output}",
                waiting.name
            );
            std::thread::sleep(STEP);
        }
    }

    /// Ask the managers for a change without waiting. It may get lost.
    fn ask(&mut self, change: &str) {
        let path = self.root.join("commands.log");
        let log = OpenOptions::new().append(true).create(true).open(path);
        let log = log.unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_threefs"))
            .args(["mgmtd", "send", &self.managers])
            .stdin(Stdio::piped())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(change.as_bytes());
        self.commands.push(child);
    }

    fn return_disks(&mut self, now: Instant) {
        for index in 0..self.targets.len() {
            let Target {
                id,
                server,
                ref dir,
                state,
            } = self.targets[index];
            match state {
                Disk::Disabled(due) if due <= now => {
                    self.ask(&format!(r#"{{"EnableTarget":{id}}}"#));
                    self.note(&format!("target {id} gets enabled"));
                }
                Disk::Missing(due) if due <= now => {
                    fs::rename(dir.with_extension("away"), dir).unwrap();
                    self.note(&format!("the disk of target {id} is back"));
                    self.bring_back(server);
                }
                _ => continue,
            }
            self.targets[index].state = Disk::Present;
        }
    }

    /// Tell a storage server to try its lost targets again. One that starts
    /// does so anyway.
    fn bring_back(&self, server: usize) {
        let mut servers = self.processes.iter().filter(|p| p.kind == Kind::Storage);
        let server = servers.nth(server).unwrap();
        if server.is_ready {
            server.signal("-USR1");
        }
    }

    /// Let things fail for this long. Between faults there are quiet times in
    /// which replicas can catch up.
    pub fn torment(&mut self, time: Duration) {
        let end = Instant::now() + time;
        let mut next = Instant::now();
        while Instant::now() < end && !BROKEN.load(Ordering::SeqCst) {
            self.tend();
            self.return_disks(Instant::now());
            if Instant::now() >= next {
                self.fail();
                self.faults += 1;
                let pause = match self.rng.below(10) {
                    0 => (15_000, 30_000),
                    1..4 => (10, 300),
                    _ => (500, 6_000),
                };
                let pause = self.rng.millis(pause.0, pause.1);
                next = Instant::now() + pause.min(time / 10);
            }
            std::thread::sleep(STEP);
        }
    }

    fn fail(&mut self) {
        match self.rng.below(20) {
            0..8 => {
                let index = self.rng.below(self.processes.len() as u64) as usize;
                self.kill(index);
            }
            8..14 => {
                let index = self.rng.below(self.processes.len() as u64) as usize;
                let time = self.rng.millis(100, 20_000);
                let process = &mut self.processes[index];
                if process.child.is_some() && !process.paused {
                    process.signal("-STOP");
                    (process.paused, process.due) = (true, Some(Instant::now() + time));
                    let note = format!("{} pauses for {time:.1?}", process.name);
                    self.note(&note);
                }
            }
            14..17 => {
                let index = self.rng.below(self.targets.len() as u64) as usize;
                let time = self.rng.millis(100, 20_000);
                let target = &mut self.targets[index];
                if target.state == Disk::Present {
                    target.state = Disk::Disabled(Instant::now() + time);
                    let id = target.id;
                    self.ask(&format!(r#"{{"DisableTarget":{id}}}"#));
                    self.note(&format!("target {id} is disabled for {time:.1?}"));
                }
            }
            17..19 => self.lose_disk(),
            _ => {
                // The power fails for one kind, or for all.
                let kinds = [
                    &[Kind::Manager][..],
                    &[Kind::Metadata],
                    &[Kind::Storage],
                    &[Kind::Manager, Kind::Metadata, Kind::Storage],
                ];
                let kinds = *self.rng.pick(&kinds);
                self.note(&format!("power failure: {kinds:?}"));
                for index in 0..self.processes.len() {
                    if kinds.contains(&self.processes[index].kind) {
                        self.kill(index);
                    }
                }
            }
        }
    }

    fn kill(&mut self, index: usize) {
        let time = self.rng.millis(10, 15_000);
        let process = &mut self.processes[index];
        if process.child.is_some() {
            process.kill();
            process.due = Some(Instant::now() + time);
            let note = format!("{} is killed for {time:.1?}", process.name);
            self.note(&note);
        }
    }

    /// Restart a server without one of its disks.
    fn lose_disk(&mut self) {
        let index = self.rng.below(self.targets.len() as u64) as usize;
        let time = self.rng.millis(1_000, 20_000);
        let target = &self.targets[index];
        let (id, server) = (target.id, target.server);
        // It does not start without any.
        let others = self.targets.iter().filter(|other| {
            other.server == server && other.id != id && !matches!(other.state, Disk::Missing(_))
        });
        if target.state != Disk::Present || others.count() == 0 {
            return;
        }
        let servers = self.processes.iter().enumerate();
        let mut servers = servers.filter(|(_, process)| process.kind == Kind::Storage);
        let process = servers.nth(server).unwrap().0;
        self.kill(process);
        let target = &mut self.targets[index];
        fs::rename(&target.dir, target.dir.with_extension("away")).unwrap();
        target.state = Disk::Missing(Instant::now() + time);
        self.note(&format!("the disk of target {id} is gone for {time:.1?}"));
    }

    /// End all faults. Every process runs again and every disk is back, but
    /// replicas may still have to catch up.
    pub fn relent(&mut self) {
        self.note("no more faults");
        let start = Instant::now();
        for process in &mut self.processes {
            if process.due.is_some() {
                process.due = Some(start);
            }
        }
        self.ready();
        for target in &mut self.targets {
            if let Disk::Disabled(due) | Disk::Missing(due) = &mut target.state {
                *due = start;
            }
        }
        self.return_disks(start);
        // Of a command whose answer got lost, nobody knows the effect.
        for child in &mut self.commands {
            child.wait().unwrap();
        }
        for index in 0..self.targets.len() {
            let change = format!(r#"{{"EnableTarget":{}}}"#, self.targets[index].id);
            self.run(&["mgmtd", "send", &self.managers], &change);
        }
        // A chain may have no other replica, and then its data cannot be used
        // before.
        self.bring_all_back();
    }

    /// What an operator does about targets that wait.
    fn bring_all_back(&self) {
        let servers = self.targets.iter().map(|target| target.server);
        for server in 0..=servers.max().unwrap() {
            self.bring_back(server);
        }
    }

    /// End all faults and wait until every replica serves again.
    pub fn heal(&mut self, limit: Duration) {
        self.relent();
        let start = Instant::now();
        let mut asked = Instant::now();
        loop {
            self.tend();
            let check = Command::new(env!("CARGO_BIN_EXE_threefs"))
                .args(["mgmtd", "check", &self.managers])
                .output()
                .unwrap();
            if check.status.success() {
                break;
            }
            let problems = String::from_utf8_lossy(&check.stdout).into_owned();
            assert!(start.elapsed() < limit, "does not heal: {problems}");
            if asked.elapsed() > Duration::from_secs(10) {
                self.note(&format!("still not healed: {problems:?}"));
                self.bring_all_back();
                asked = Instant::now();
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        let took = start.elapsed().as_secs_f64();
        self.note(&format!("healed after {took:.1} s"));
    }

    /// Without one storage server, and back with all of them. Reads in between
    /// have to take other replicas.
    pub fn without_storage<T>(&mut self, server: usize, work: impl FnOnce() -> T) -> T {
        let servers = self.processes.iter().enumerate();
        let mut servers = servers.filter(|(_, process)| process.kind == Kind::Storage);
        let index = servers.nth(server).unwrap().0;
        self.processes[index].kill();
        let name = self.processes[index].name.clone();
        self.note(&format!("{name} is killed for a check"));
        let done = work();
        self.processes[index].due = Some(Instant::now());
        self.heal(Duration::from_secs(240));
        done
    }

    pub fn storage_servers(&self) -> usize {
        let servers = self.processes.iter();
        servers
            .filter(|process| process.kind == Kind::Storage)
            .count()
    }

    /// The run was fine. Everything else keeps its data and logs.
    pub fn passed(mut self) {
        self.finish();
        if std::env::var_os("THREEFS_FAULT_KEEP").is_none() {
            fs::remove_dir_all(&self.root).unwrap();
        }
    }

    fn finish(&mut self) {
        // Mounts first, while there is someone to answer them.
        for process in self.processes.iter_mut().rev() {
            process.kill();
        }
        for mut child in self.commands.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for Site {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.finish();
            eprintln!("data and logs are in {}", self.root.display());
        }
    }
}

/// Set when a worker found something wrong, to end a long run early.
pub static BROKEN: AtomicBool = AtomicBool::new(false);
