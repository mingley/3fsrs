//! cargo run --release --locked -p threefs-storage --example networked_load -- \
//!     SECONDS write|patch|read BYTES CALLERS [CHAINS [KEYS]]
//! Closed-loop load through the public path: [`StorageClient`], TCP, and three
//! storage servers. Each server has one target of every chain, and the heads
//! rotate over the servers. All servers share one process and one disk. The
//! client is a second process, so that its work is counted apart.
//!
//! * `write` replaces whole values. Each caller has KEYS of its own, 4 by default.
//! * `patch` does the same with BYTES somewhere in values of 256 KiB.
//! * `read` takes whole values from KEYS shared by all callers, 64 by default.
//!   These fit in the cache of a replica if they take less than 64 MiB.
//!
//! Each caller has one request outstanding. TMPDIR chooses the filesystem. On
//! tmpfs a sync is free, which shows the cost of everything but the disk. CPU
//! and switches are those of all three servers together for one operation, as
//! counted by Linux while the callers run. Every value read is compared, and the
//! written ones are read back at the end, which is not timed.

#[path = "../tests/cluster/mod.rs"]
mod cluster;

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command as Process, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use cluster::{CLUSTER, Cluster, config};
use threefs_chunk::EngineConfig;
use threefs_core::{
    ChainId, ChainVersion, ChunkId, NodeId, PublicTargetState, RoutingInfoVersion, TargetId,
};
use threefs_mgmtd::Command;
use threefs_proto::services::{ChainEpoch, ChunkRange, ReadChunks, WriteChunk};
use threefs_storage::{
    ChainRoute, ClientConfig, Member, RouteSource, Snapshot, StorageClient, TargetPath,
    format_target,
};
use tokio::sync::Barrier;

type Result<T, E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

const NODES: u32 = 3;
const PATTERNS: usize = 8;
const PATCHED: usize = 256 << 10;
const BUDGET: Duration = Duration::from_secs(30);
/// Before counting starts, so that connections and caches are in place.
const WARM_UP: Duration = Duration::from_millis(300);

const USAGE: &str = "usage: networked_load SECONDS write|patch|read BYTES CALLERS [CHAINS [KEYS]]";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Write,
    Patch,
    Read,
}

#[derive(Clone, Copy)]
struct Plan {
    limit: Duration,
    mode: Mode,
    bytes: usize,
    callers: usize,
    chains: u32,
    keys: usize,
}

impl Plan {
    fn parse(args: &[String]) -> Result<Self> {
        let [seconds, mode, bytes, callers, rest @ ..] = args else {
            return Err(USAGE.into());
        };
        let mode = match mode.as_str() {
            "write" => Mode::Write,
            "patch" => Mode::Patch,
            "read" => Mode::Read,
            _ => return Err(USAGE.into()),
        };
        let number = |at: usize, default| rest.get(at).map_or(Ok(default), |text| text.parse());
        let plan = Self {
            limit: Duration::from_secs(seconds.parse()?),
            mode,
            bytes: bytes.parse()?,
            callers: callers.parse()?,
            chains: number(0, 1)? as u32,
            keys: number(1, if mode == Mode::Read { 64 } else { 4 })?,
        };
        let most = match mode {
            Mode::Patch => PATCHED,
            _ => threefs_storage::MAX_VALUE,
        };
        let sizes = 1..=most;
        if rest.len() > 2
            || plan.limit.is_zero()
            || !sizes.contains(&plan.bytes)
            || [plan.callers, plan.chains as usize, plan.keys].contains(&0)
        {
            return Err(USAGE.into());
        }
        Ok(plan)
    }

    fn value(&self) -> usize {
        match self.mode {
            Mode::Patch => PATCHED,
            _ => self.bytes,
        }
    }

    fn total(&self) -> usize {
        match self.mode {
            Mode::Read => self.keys,
            _ => self.keys * self.callers,
        }
    }

    fn chain(&self, key: usize) -> ChainId {
        ChainId(key as u32 % self.chains + 1)
    }
}

fn patterns(size: usize) -> Vec<Bytes> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut byte = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 32) as u8
    };
    let mut pattern = || (0..size).map(|_| byte()).collect();
    (0..PATTERNS).map(|_| pattern()).collect()
}

/// A routing that never changes.
struct Fixed(Arc<Snapshot>);

impl RouteSource for Fixed {
    async fn snapshot(&self) -> threefs_core::Result<Arc<Snapshot>> {
        Ok(Arc::clone(&self.0))
    }
}

/// `VERSION,NODE=ADDRESS,...` for each chain in order.
fn encode(route: &ChainRoute) -> String {
    let members = route.members.iter();
    let members = members.map(|m| format!(",{}={}", m.node.get(), m.client));
    format!("{}{}", route.version.get(), members.collect::<String>())
}

fn decode(text: &str) -> Result<ChainRoute> {
    let mut parts = text.split(',');
    let version = ChainVersion(parts.next().ok_or(USAGE)?.parse()?);
    let members = parts.map(|part| {
        let (node, address) = part.split_once('=').ok_or(USAGE)?;
        let (node, address) = (node.parse()?, address.parse()?);
        Ok(Member {
            target: TargetId(u64::from(node)),
            node: NodeId(node),
            state: PublicTargetState::Serving,
            disabled: false,
            enabled: RoutingInfoVersion(0),
            client: address,
            peer: address,
        })
    });
    Ok(ChainRoute {
        version,
        members: members.collect::<Result<_>>()?,
    })
}

struct Load {
    client: StorageClient<Fixed>,
    plan: Plan,
    data: Vec<Bytes>,
    begin: Barrier,
}

impl Load {
    fn at(&self, key: usize) -> ChainEpoch {
        ChainEpoch {
            chain: self.plan.chain(key),
            version: ChainVersion(0),
        }
    }

    /// Different for neighbouring keys and turns.
    fn pick(&self, key: usize, turn: usize) -> &Bytes {
        &self.data[(key + turn) % PATTERNS]
    }

    async fn write(
        &self,
        lane: &threefs_storage::Lane,
        key: usize,
        offset: usize,
        data: Bytes,
    ) -> Result<Duration> {
        let request = WriteChunk {
            at: self.at(key),
            chunk: ChunkId::new((key as u32).to_be_bytes()),
            tag: lane.tag(),
            flags: 0,
            offset: offset as u32,
            data,
        };
        let start = Instant::now();
        self.client.call(request, BUDGET).await?;
        Ok(start.elapsed())
    }

    async fn read(&self, key: usize, turn: usize) -> Result<Duration> {
        let request = ReadChunks {
            at: self.at(key),
            ranges: vec![ChunkRange {
                chunk: ChunkId::new((key as u32).to_be_bytes()),
                offset: 0,
                len: self.plan.value() as u32,
            }],
        };
        let start = Instant::now();
        let reply = self.client.call(request, BUDGET).await?;
        let took = start.elapsed();
        if reply.values != [Some(self.pick(key, turn).clone())] {
            return Err(format!("wrong bytes for key {key}").into());
        }
        Ok(took)
    }

    async fn caller(self: Arc<Self>, caller: usize) -> Result<Vec<Duration>> {
        let Plan {
            mode, keys, bytes, ..
        } = self.plan;
        let lane = self.client.lane()?;
        let own = |slot: usize| match mode {
            Mode::Read => slot,
            _ => caller * keys + slot,
        };
        // Callers of `read` share this work.
        let fill = 0..keys;
        let fill = fill.filter(|slot| mode != Mode::Read || slot % self.plan.callers == caller);
        for slot in fill {
            let key = own(slot);
            self.write(&lane, key, 0, self.pick(key, 0).clone()).await?;
        }
        self.begin.wait().await;
        let mut turns = vec![0; keys];
        let mut samples = Vec::new();
        let start = Instant::now();
        let (mut counted, mut step) = (false, 0);
        loop {
            let now = start.elapsed();
            if !counted && now >= WARM_UP {
                counted = true;
                samples.clear();
                self.begin.wait().await;
            }
            if now >= WARM_UP + self.plan.limit {
                break;
            }
            step += 1;
            samples.push(match mode {
                Mode::Read => self.read((caller * 7 + step) % keys, 0).await?,
                Mode::Write => {
                    let slot = step % keys;
                    turns[slot] += 1;
                    let data = self.pick(own(slot), turns[slot]).clone();
                    self.write(&lane, own(slot), 0, data).await?
                }
                Mode::Patch => {
                    let offset = step.wrapping_mul(0x9e37_79b1) % (PATCHED - bytes + 1);
                    let data = self.pick(caller, step).slice(..bytes);
                    self.write(&lane, own(step % keys), offset, data).await?
                }
            });
        }
        self.begin.wait().await;
        if mode == Mode::Write {
            // Each replica gets its turn if the others read as often.
            for (slot, turn) in turns.into_iter().enumerate() {
                for _ in 0..NODES {
                    self.read(own(slot), turn).await?;
                }
            }
        }
        Ok(samples)
    }
}

/// The second process.
async fn client(args: &[String]) -> Result<()> {
    let split = args.iter().position(|arg| arg == "--").ok_or(USAGE)?;
    let plan = Plan::parse(&args[..split])?;
    let routes = args[split + 1..].iter().zip(1..);
    let chains = routes.map(|(text, id)| Ok((ChainId(id), decode(text)?)));
    let snapshot = Snapshot {
        cluster: CLUSTER,
        version: RoutingInfoVersion(1),
        chains: chains.collect::<Result<BTreeMap<_, _>>>()?,
    };
    let source = Arc::new(Fixed(Arc::new(snapshot)));
    let load = Arc::new(Load {
        client: StorageClient::new(source, ClientConfig::default())?,
        plan,
        data: patterns(plan.value()),
        begin: Barrier::new(plan.callers + 1),
    });
    let callers: Vec<_> = (0..plan.callers)
        .map(|caller| tokio::spawn(Arc::clone(&load).caller(caller)))
        .collect();
    let all = async {
        let mut samples = Vec::new();
        for caller in callers {
            samples.extend(caller.await??);
        }
        Result::<_>::Ok(samples)
    };
    let watch = async {
        load.begin.wait().await;
        load.begin.wait().await;
        let (start, used) = (Instant::now(), Usage::now());
        say("begin")?;
        load.begin.wait().await;
        say("end")?;
        Result::<_>::Ok((start.elapsed(), Usage::now().cpu - used.cpu))
    };
    // A caller that fails would keep the others waiting.
    let (mut samples, (wall, cpu)) = tokio::try_join!(all, watch)?;
    samples.sort_unstable();
    let count = samples.len();
    let us = |p: usize| samples[(count * p).div_ceil(100) - 1].as_micros();
    let rate = count as f64 / wall.as_secs_f64();
    say(&format!(
        "{count},{},{rate:.0},{:.1},{},{},{},{:.1}",
        wall.as_micros(),
        rate * plan.bytes as f64 / 1e6,
        us(50),
        us(99),
        us(100),
        cpu.as_secs_f64() * 1e6 / count as f64,
    ))
}

fn say(line: &str) -> Result<()> {
    let mut out = std::io::stdout();
    writeln!(out, "{line}")?;
    Ok(out.flush()?)
}

/// What this process has used so far.
struct Usage {
    cpu: Duration,
    switches: u64,
}

impl Usage {
    fn now() -> Self {
        let stat = fs::read_to_string("/proc/self/stat").expect("needs Linux");
        let fields = stat.rsplit(')').next().unwrap().split_whitespace();
        let ticks = fields.skip(11).take(2).map(|t| t.parse::<u64>().unwrap());
        let mut switches = 0;
        for task in fs::read_dir("/proc/self/task").unwrap().flatten() {
            // A thread may have ended meanwhile.
            let status = fs::read_to_string(task.path().join("status")).unwrap_or_default();
            let counts = status
                .lines()
                .filter(|line| line.contains("_ctxt_switches"));
            let counts = counts.filter_map(|line| line.split_whitespace().last());
            switches += counts.filter_map(|n| n.parse::<u64>().ok()).sum::<u64>();
        }
        Self {
            cpu: Duration::from_millis(ticks.sum::<u64>() * 10),
            switches,
        }
    }
}

async fn servers(plan: Plan, args: &[String]) -> Result<()> {
    // Room for the values, for those that replace them, and for logs.
    let room = ((plan.value() + (64 << 10)) * plan.total() * 4).max(1 << 30) as u64;
    let layout = EngineConfig::with_capacity(1 << 20, room)?;
    let mut cluster = Cluster::empty("networked-load");
    let target = |node: u32, chain: u32| TargetId((chain * 10 + node).into());
    for node in 1..=NODES {
        let mut config = config(&cluster.root, node, false);
        config.targets.clear();
        for chain in 1..=plan.chains {
            let id = target(node, chain);
            let path = cluster.root.join(format!("{node}-{chain}"));
            format_target(&path, CLUSTER, id, layout)?;
            config.targets.push(TargetPath { id, path });
        }
        cluster.start_with(config).await?;
    }
    for chain in 1..=plan.chains {
        let order = (0..NODES).map(|place| target((chain + place - 1) % NODES + 1, chain));
        cluster.manager.apply(Command::SetChain {
            id: ChainId(chain),
            targets: order.collect(),
        })?;
    }
    cluster.settle().await;
    let snapshot = cluster.manager.current();
    let mut child = Process::new(std::env::current_exe()?);
    child.arg("client").args(args).arg("--");
    child.args(snapshot.chains.values().map(encode));
    let mut child = child.stdout(Stdio::piped()).spawn()?;
    let lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (used, switches, text) = tokio::task::spawn_blocking(move || {
        let mut usage = Vec::new();
        let mut last = String::new();
        for line in lines {
            last = line?;
            usage.push(Usage::now());
        }
        if !child.wait()?.success() || usage.len() != 3 {
            return Err("the client failed".into());
        }
        let used = usage[1].cpu - usage[0].cpu;
        Result::<_>::Ok((used, usage[1].switches - usage[0].switches, last))
    })
    .await??;
    let count: f64 = text.split(',').next().unwrap().parse()?;
    println!(
        "mode,value_B,callers,operations,wall_us,ops_per_s,MB_per_s,p50_us,p99_us,max_us,\
         client_cpu_us,server_cpu_us,server_switches,chains,keys"
    );
    println!(
        "{},{},{},{text},{:.1},{:.1},{},{}",
        args[1],
        plan.bytes,
        plan.callers,
        used.as_secs_f64() * 1e6 / count,
        switches as f64 / count,
        plan.chains,
        plan.keys
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.split_first() {
        Some((first, rest)) if first == "client" => client(rest).await,
        _ => servers(Plan::parse(&args)?, &args).await,
    }
}
