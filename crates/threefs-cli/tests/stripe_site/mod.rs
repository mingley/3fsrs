//! A cluster of separate processes with room for replicas and for stripes:
//! one manager, one metadata server and six storage servers. Six chains keep
//! three copies each. Six more take fragments of 4+2 stripes, one per server.
#![allow(dead_code)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use threefs_chunk::EngineConfig;
use threefs_client::fs::RemoteMeta;
use threefs_client::{Cluster, ClusterConfig, FsClient, FsConfig, NetworkStore};
use threefs_core::{ChainId, Gid, Result, TargetId, Uid, UserInfo};
use threefs_storage::{ManagedMembership, format_target};

const LIMIT: Duration = Duration::from_secs(60);
pub const SERVERS: usize = 6;
/// Fragment chains are numbered from here, the other ones from 1.
pub const FRAGMENTS: u32 = 11;

pub type Store = Arc<NetworkStore<ManagedMembership>>;
pub type Files = FsClient<RemoteMeta, Store>;

/// What the storage targets are like.
#[derive(Debug, Clone, Copy)]
pub struct Targets {
    /// The largest chunk of the replicated ones, with its header.
    pub slot: u32,
    /// Size of each, about.
    pub bytes: u64,
    /// How long removals are remembered.
    pub forget_minutes: u32,
}

pub struct Site {
    program: PathBuf,
    root: PathBuf,
    pub managers: String,
    /// The manager, the metadata server, then the storage servers.
    pub servers: Vec<Option<Child>>,
    commands: Vec<Vec<String>>,
}

impl Drop for Site {
    fn drop(&mut self) {
        for server in self.servers.iter_mut().flatten() {
            let _ = server.kill();
            let _ = server.wait();
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn free_addresses<const N: usize>() -> [String; N] {
    let probes = [(); N].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    probes.map(|probe| probe.local_addr().unwrap().to_string())
}

impl Site {
    /// `root` must not exist. It is removed in the end.
    pub fn new(program: &Path, root: PathBuf, chunk: u32) -> Self {
        // A short header comes on top.
        let slot = (chunk + 512).next_multiple_of(4096);
        let targets = Targets {
            slot,
            bytes: 4 << 30,
            forget_minutes: 60,
        };
        Self::with_targets(program, root, chunk, targets)
    }

    /// Files have chunks of `chunk` bytes.
    pub fn with_targets(program: &Path, root: PathBuf, chunk: u32, targets: Targets) -> Self {
        let Targets {
            slot,
            bytes,
            forget_minutes,
        } = targets;
        fs::create_dir(&root).unwrap();
        let [managers, metadata] = free_addresses();
        let mut site = Self {
            program: program.to_owned(),
            root,
            managers: managers.clone(),
            servers: Vec::new(),
            commands: Vec::new(),
        };
        let dir = site.dir("manager");
        let founder = format!("1={managers}");
        site.eventually(&["mgmtd", "format", &dir, "77", "1", &founder], b"");
        site.serve(&["mgmtd", "run", &dir, &managers]);
        // Started last, but it has its place already.
        site.servers.push(None);
        site.commands.push(Vec::new());
        for server in 0..SERVERS {
            // Copy c of chain n is on server n + c.
            let mut targets = Vec::new();
            for copy in 0..3 {
                let chain = (server + SERVERS - copy) % SERVERS + 1;
                targets.push((copy * 10 + chain, slot));
            }
            targets.push((100 + server, (slot / 4 + 512).next_multiple_of(4096)));
            let mut run = vec!["storage".to_owned(), "run".to_owned(), managers.clone()];
            run.extend(["77".to_owned(), (server + 1).to_string()]);
            for (target, max) in targets {
                let dir = site.dir(&format!("target{target}"));
                let id = TargetId(target as u64);
                let layout = EngineConfig::with_capacity(max, bytes).unwrap();
                format_target(Path::new(&dir), 77, id, layout).unwrap();
                run.push(format!("{target}={dir}"));
            }
            let [client, peer] = free_addresses();
            run.extend(["--client".to_owned(), client, "--peer".to_owned(), peer]);
            run.extend(["--forget-minutes".to_owned(), forget_minutes.to_string()]);
            site.serve(&run.iter().map(String::as_str).collect::<Vec<_>>());
        }
        for chain in 1..=SERVERS {
            let targets = [chain, chain + 10, chain + 20];
            site.manage(&format!(
                r#"{{"SetChain":{{"id":{chain},"targets":{targets:?}}}}}"#
            ));
            let (id, target) = (FRAGMENTS as usize + chain - 1, 99 + chain);
            site.manage(&format!(
                r#"{{"SetChain":{{"id":{id},"targets":[{target}]}}}}"#
            ));
        }
        site.manage(r#"{"SetTable":{"id":1,"chains":[1,2,3,4,5,6]}}"#);
        site.manage(r#"{"SetTable":{"id":2,"chains":[11,12,13,14,15,16]}}"#);
        site.manage(
            r#"{"CreateMapping":{"id":1,"cr":1,"ec":2,"cr_group_size":6,
            "encoding":{"k":4,"m":2,"word_size":8,"codec":"Cauchy"}}}"#,
        );
        let founder = format!("1={metadata}");
        site.eventually(&["meta", "format", &managers, &founder], b"");
        let (dir, chunk) = (site.dir("meta"), chunk.to_string());
        let args = [
            "meta", "run", "1", &dir, &founder, &managers, "1", "6", &chunk,
        ];
        let args = [&args[..], &["--removal-delay", "0"]].concat();
        site.commands[1] = args.iter().map(|&arg| arg.to_owned()).collect();
        site.start(1);
        site
    }

    fn dir(&self, name: &str) -> String {
        self.root.join(name).to_str().unwrap().to_owned()
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(&self.program);
        command
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        command
    }

    /// Repeat a command that depends on servers that are still starting.
    pub fn eventually(&self, args: &[&str], input: &[u8]) -> String {
        let start = Instant::now();
        loop {
            let mut command = self.command(args);
            let mut child = command.stderr(Stdio::piped()).spawn().unwrap();
            let _ = child.stdin.take().unwrap().write_all(input);
            let output = child.wait_with_output().unwrap();
            if output.status.success() {
                return String::from_utf8(output.stdout).unwrap();
            }
            assert!(start.elapsed() < LIMIT, "{args:?}: {output:?}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn manage(&self, change: &str) {
        self.eventually(&["mgmtd", "send", &self.managers], change.as_bytes());
    }

    pub fn serve(&mut self, args: &[&str]) {
        self.servers.push(None);
        self.commands
            .push(args.iter().map(|&arg| arg.to_owned()).collect());
        self.start(self.servers.len() - 1);
    }

    /// Returns once the server reports that it listens.
    pub fn start(&mut self, index: usize) {
        assert!(self.servers[index].is_none());
        let args: Vec<_> = self.commands[index].iter().map(String::as_str).collect();
        let start = Instant::now();
        loop {
            let mut child = self.command(&args).spawn().unwrap();
            let mut line = String::new();
            let mut output = BufReader::new(child.stdout.take().unwrap());
            output.read_line(&mut line).unwrap();
            if !line.is_empty() {
                // Keep the pipe open.
                std::thread::spawn(move || output.lines().map_while(|l| l.ok()).for_each(drop));
                self.servers[index] = Some(child);
                return;
            }
            assert!(!child.wait().unwrap().success());
            assert!(start.elapsed() < LIMIT, "{args:?} never started");
        }
    }

    /// Kill storage server `server`, counted from 0.
    pub fn kill(&mut self, server: usize) {
        let mut child = self.servers[server + 2].take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    pub fn restart(&mut self, server: usize) {
        self.start(server + 2);
    }

    /// Space on disk of the replicated targets and of the fragment targets.
    pub fn occupied(&self) -> (u64, u64) {
        let mut sums = (0, 0);
        for entry in fs::read_dir(&self.root).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            let Some(target) = name.strip_prefix("target") else {
                continue;
            };
            let files = fs::read_dir(entry.path()).unwrap();
            let bytes: u64 = files
                .map(|f| f.unwrap().metadata().unwrap().blocks() * 512)
                .sum();
            if target.parse::<u32>().unwrap() < 100 {
                sums.0 += bytes;
            } else {
                sums.1 += bytes;
            }
        }
        sums
    }

    pub async fn connect(&self, stripe_from: Option<u64>) -> Result<(Files, Cluster)> {
        let managers = vec![self.managers.clone()];
        let cluster = Cluster::connect(managers, ClusterConfig::default()).await?;
        let config = FsConfig {
            stripe_from,
            ..FsConfig::default()
        };
        let (store, tables) = (cluster.store().clone(), cluster.tables().clone());
        let files = FsClient::start(cluster.metadata(), store, tables, config).await?;
        Ok((files, cluster))
    }
}

pub fn root() -> UserInfo {
    UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: Vec::new(),
    }
}

pub fn chains() -> impl Iterator<Item = ChainId> {
    (1..=SERVERS as u32).map(ChainId)
}
