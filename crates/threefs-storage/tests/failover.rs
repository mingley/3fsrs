//! Clients keep reading and writing while a seed decides which servers crash,
//! return, lose contact with the authority or change places, and which disks
//! are full, reject writes, hang or lose chunks, and which servers cannot reach
//! each other. Targets that had to leave return while their server keeps running. Clients often act on outdated routes and ask replicas that were
//! replaced long ago.
//!
//! Every write is retried under one identity until its outcome is known. The
//! replies then give the writes of a key a total order, which makes checking
//! simple. The seed fixes the faults and the choices of each client. Sockets
//! and disks still decide how these interleave, so a failure may need several
//! runs to appear again.

mod cluster;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use cluster::*;
use threefs_core::{ChunkId, Result, StatusCode, TargetId};
use threefs_mgmtd::Command;
use threefs_proto::services::{ChainEpoch, ChunkRange, ReadChunks, WriteChunk};
use threefs_storage::{ChainRoute, StorageServer};

const KEYS: usize = 3;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        // SplitMix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
}

/// An operation that wrote or observed `version` of a key.
#[derive(Debug, Clone, Copy)]
struct Op {
    start: usize,
    end: usize,
    version: usize,
    write: bool,
}

/// With one total order of writes, a history is linearizable if every read
/// began before the end of time but not before its write began, and real time
/// never contradicts the order of versions.
fn check(ops: &[Op]) -> std::result::Result<(), String> {
    let mut begun = BTreeMap::from([(0, 0)]);
    for op in ops.iter().filter(|op| op.write) {
        if begun.insert(op.version, op.start).is_some() {
            return Err(format!("version {} was written twice", op.version));
        }
    }
    if begun.keys().copied().ne(0..begun.len()) {
        return Err(format!("missing versions, found {:?}", begun.keys()));
    }
    for op in ops {
        if begun[&op.version] > op.end {
            return Err(format!("{op:?} precedes its write"));
        }
    }
    let mut order: Vec<_> = ops.iter().collect();
    order.sort_by_key(|op| op.start);
    let mut ended: Vec<_> = ops.iter().collect();
    ended.sort_by_key(|op| op.end);
    let mut ended = ended.into_iter().peekable();
    let mut floor: Option<&Op> = None;
    for op in order {
        while let Some(done) = ended.next_if(|done| done.end < op.start) {
            if floor.is_none_or(|f| f.version < done.version) {
                floor = Some(done);
            }
        }
        if let Some(floor) = floor
            && (op.version < floor.version || (op.write && op.version == floor.version))
        {
            return Err(format!("{op:?} follows {floor:?}"));
        }
    }
    Ok(())
}

#[test]
fn the_checker_rejects_stale_reads_lost_writes_and_duplicates() {
    let op = |start, end, version, write| Op {
        start,
        end,
        version,
        write,
    };
    let write = op(0, 9, 1, true);
    assert!(check(&[write, op(1, 2, 0, false), op(3, 4, 1, false)]).is_ok());
    assert!(check(&[write, op(1, 2, 1, false), op(3, 4, 0, false)]).is_err());
    assert!(check(&[write, op(1, 4, 1, false), op(3, 5, 0, false)]).is_ok());
    assert!(check(&[write, op(10, 11, 0, false)]).is_err());
    assert!(check(&[write, op(10, 11, 1, true)]).is_err());
    assert!(check(&[write, op(10, 11, 3, true)]).is_err());
    assert!(check(&[op(3, 4, 1, true), op(1, 2, 1, false)]).is_err());
}

/// Start, end and observed value.
type Read = (usize, usize, Option<String>);

struct Shared {
    pool: Pool,
    manager: Arc<Manager>,
    tick: AtomicUsize,
    stop: AtomicBool,
    abandoned: AtomicUsize,
    /// Recent routes, including those replaced since.
    routes: Mutex<VecDeque<ChainRoute>>,
    /// Value to version, per key.
    versions: Mutex<Vec<BTreeMap<String, usize>>>,
    writes: Mutex<Vec<Vec<Op>>>,
    reads: Mutex<Vec<Vec<Read>>>,
}

impl Shared {
    fn tick(&self) -> usize {
        self.tick.fetch_add(1, Ordering::SeqCst)
    }

    fn route(&self, rng: &mut Rng) -> ChainRoute {
        let current = self.manager.current().chains[&CHAIN].clone();
        let mut routes = self.routes.lock().unwrap();
        if routes.back() != Some(&current) {
            routes.push_back(current.clone());
            if routes.len() > 4 {
                routes.pop_front();
            }
        }
        if rng.below(3) > 0 {
            return current;
        }
        routes[rng.below(routes.len())].clone()
    }
}

fn at(route: &ChainRoute) -> ChainEpoch {
    ChainEpoch {
        chain: CHAIN,
        version: route.version,
    }
}

/// Unknown and temporary outcomes only. Anything else is a bug.
fn expected(code: StatusCode) -> bool {
    matches!(
        code,
        StatusCode::Unavailable
            | StatusCode::NoSpace
            | StatusCode::NotAdmitted
            | StatusCode::VersionMismatch
            | StatusCode::TimedOut
            // Injected. Nobody but the replica at hand is asked for the chunk.
            | StatusCode::ChecksumMismatch
    )
}

/// Make a disk misbehave or a full one recover, or change which servers this
/// one can reach. Returns whether it needs a
/// restart to be readable again.
#[cfg(feature = "fault-injection")]
async fn disturb(server: &StorageServer<Manager>, disk: TargetId, rng: &mut Rng) -> bool {
    use threefs_storage::WriteFault;
    match rng.below(12) {
        n @ 8.. => {
            let peer = threefs_core::NodeId(1 + rng.below(3) as u32);
            server.cut_off(peer, n > 8);
            false
        }
        0 | 1 => server.fail_writes(disk, Some(WriteFault::Full)).is_err(),
        2 | 3 => server.fail_writes(disk, None).is_err(),
        4 => server
            .fail_writes(disk, Some(WriteFault::ReadOnly))
            .is_err(),
        _ => {
            let key = ChunkId::new([rng.below(KEYS) as u8]);
            // It may have no version of it yet.
            server.fail_reads(disk, &key).await.is_ok()
        }
    }
}

/// A connection breaks while nothing else happens for long enough that the
/// manager has to pick one of the two servers. Clients go on meanwhile.
#[cfg(feature = "fault-injection")]
async fn part(c: &Cluster, rng: &mut Rng) {
    let (from, to) = (1 + rng.below(3) as u32, 1 + rng.below(3) as u32);
    if let Some(server) = c.servers.get(&from) {
        server.cut_off(threefs_core::NodeId(to), true);
    }
    for _ in 0..20 {
        c.clock.pass(LEASE / 3);
        for server in c.servers.values() {
            let _ = server.heartbeat().await;
            let _ = server.advance().await;
            let _ = server.check_replication().await;
        }
        c.manager.expire();
    }
}

#[cfg(feature = "fault-injection")]
fn heal(server: &StorageServer<Manager>) {
    for peer in 1..=3 {
        server.cut_off(threefs_core::NodeId(peer), false);
    }
}

#[cfg(not(feature = "fault-injection"))]
fn heal(_: &StorageServer<Manager>) {}

#[cfg(not(feature = "fault-injection"))]
async fn part(_: &Cluster, _: &mut Rng) {}

#[cfg(not(feature = "fault-injection"))]
async fn disturb(_: &StorageServer<Manager>, _: TargetId, _: &mut Rng) -> bool {
    false
}

/// Hanging operations by node.
type Hangs = BTreeMap<u32, std::sync::mpsc::Sender<()>>;

#[cfg(feature = "fault-injection")]
fn hang(server: &StorageServer<Manager>, node: u32, hangs: &mut Hangs) {
    // A made up write would be one too many for the last replica.
    let hung = server.hang(TargetId(node.into()), None);
    hangs.extend(hung.map(|(release, _)| (node, release)));
}

#[cfg(not(feature = "fault-injection"))]
fn hang(_: &StorageServer<Manager>, _: u32, _: &mut Hangs) {}

fn has_failed(server: &StorageServer<Manager>) -> bool {
    let trouble = server.status().remove(0).trouble;
    trouble.is_some_and(|error| error.message().starts_with("target failed"))
}

async fn writer(shared: Arc<Shared>, client: u128, mut rng: Rng) {
    let mut sequences = [0; KEYS];
    'next: while !shared.stop.load(Ordering::SeqCst) {
        let key = rng.below(KEYS);
        sequences[key] += 1;
        let value = format!("{client:03}-{:06}", sequences[key]);
        let start = shared.tick();
        let mut harmless = true;
        let version = loop {
            let route = shared.route(&mut rng);
            let head = route.serving().next().map(|m| m.client);
            let request = WriteChunk {
                at: at(&route),
                chunk: ChunkId::new([key as u8]),
                tag: tag(client, sequences[key]),
                flags: 0,
                offset: 0,
                data: Bytes::from(value.clone()),
            };
            if let Some(head) = head {
                match shared.pool.call(head, &request).await {
                    Ok(reply) => break reply.version.get() as usize,
                    Err(error) => {
                        let code = error.code();
                        assert!(expected(code), "write failed: {error}");
                        let refused = matches!(
                            code,
                            StatusCode::NotAdmitted
                                | StatusCode::NoSpace
                                | StatusCode::ChecksumMismatch
                        );
                        harmless &= refused || code == StatusCode::VersionMismatch;
                        if harmless && refused && rng.below(2) == 0 {
                            // Give up. If it had any effect, a read of this
                            // value or a gap in the versions reveals it.
                            shared.abandoned.fetch_add(1, Ordering::SeqCst);
                            tokio::task::yield_now().await;
                            continue 'next;
                        }
                    }
                }
            }
            tokio::task::yield_now().await;
        };
        let end = shared.tick();
        shared.versions.lock().unwrap()[key].insert(value, version);
        shared.writes.lock().unwrap()[key].push(Op {
            start,
            end,
            version,
            write: true,
        });
    }
}

async fn reader(shared: Arc<Shared>, mut rng: Rng) {
    while !shared.stop.load(Ordering::SeqCst) {
        let key = rng.below(KEYS);
        let route = shared.route(&mut rng);
        let member = &route.members[rng.below(route.members.len())];
        let start = shared.tick();
        let request = ReadChunks {
            at: at(&route),
            ranges: vec![ChunkRange {
                chunk: ChunkId::new([key as u8]),
                offset: 0,
                len: 2048,
            }],
        };
        match shared.pool.call(member.client, &request).await {
            Ok(mut reply) => {
                let value = reply.values.pop().expect("one value");
                let value = value.map(|data| String::from_utf8(data.to_vec()).unwrap());
                let end = shared.tick();
                shared.reads.lock().unwrap()[key].push((start, end, value));
            }
            Err(error) => {
                assert!(expected(error.code()), "read failed: {error}");
                tokio::task::yield_now().await;
            }
        }
    }
}

async fn run(seed: u64) -> Result<()> {
    PEER_TIMEOUT.store(100, Ordering::SeqCst);
    DISK_TIMEOUT.store(400, Ordering::SeqCst);
    let mut c = Cluster::new(&format!("random{seed}"), 3).await?;
    let mut rng = Rng(seed);
    let shared = Arc::new(Shared {
        pool: Pool::default(),
        manager: Arc::clone(&c.manager),
        tick: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        abandoned: AtomicUsize::new(0),
        routes: Mutex::default(),
        versions: Mutex::new(vec![BTreeMap::new(); KEYS]),
        writes: Mutex::new(vec![Vec::new(); KEYS]),
        reads: Mutex::new(vec![Vec::new(); KEYS]),
    });
    let mut tasks = tokio::task::JoinSet::new();
    for client in 0..4 {
        let rng = Rng(seed ^ ((client + 1) << 32));
        tasks.spawn(writer(Arc::clone(&shared), u128::from(client) + 10, rng));
        let rng = Rng(seed ^ ((client + 1) << 48));
        tasks.spawn(reader(Arc::clone(&shared), rng));
    }

    let mut versions = BTreeSet::new();
    let (mut hung, mut lonely) = (0, 0);
    let mut held = BTreeMap::new();
    let mut disturbed = 0;
    let mut hangs = Hangs::new();
    let (mut failed, mut returned) = (BTreeSet::new(), 0);
    for _ in 0..60 {
        let node = 1 + rng.below(3) as u32;
        let up = c.servers.contains_key(&node);
        match rng.below(12) {
            0 | 1 if up => c.kill(node),
            2 if up => {
                let server = c.servers.remove(&node).unwrap();
                // An isolated server cannot hand over. Its lease runs out.
                let _ = server.shutdown().await;
            }
            0 if !up => {
                // It renews its lease but does not answer other servers.
                held.extend(c.start_hung(node).await.map(|stream| (node, stream)));
            }
            1..=4 if !up => {
                // Refused while isolated.
                let _ = c.start(node).await;
            }
            3 | 4 => c.manager.isolate(node, true),
            5 | 6 => c.manager.isolate(node, false),
            7 => c.manager.apply(Command::Rotate(CHAIN))?,
            8 if up => {
                // Isolated, it can only stop. Later checks report it.
                let disk = TargetId(node.into());
                let _ = c.servers[&node].fail_target(disk, "random").await;
            }
            9 if rng.below(3) == 0 => part(&c, &mut rng).await,
            10 if up => hang(&c.servers[&node], node, &mut hangs),
            11 => drop(hangs.remove(&node)),
            _ => {}
        }
        // A dead process has no threads.
        hangs.retain(|node, _| c.servers.contains_key(node));
        if let Some(server) = c.servers.get(&node)
            && rng.below(3) == 0
        {
            // Refused by one that has not failed.
            let _ = server.reopen_target(TargetId(node.into()));
        }
        for (&node, server) in &c.servers {
            if rng.below(12) == 0 {
                let disk = TargetId(node.into());
                disturbed += usize::from(disturb(server, disk, &mut rng).await);
            }
        }
        // Servers renew at different times, or miss their turn.
        c.clock.pass(rng.below(LEASE as usize / 3) as u64);
        for _ in 0..rng.below(4) {
            for server in c.servers.values() {
                if rng.below(5) > 0 {
                    let _ = server.heartbeat().await;
                }
                let _ = server.check_disks().await;
                // Those that fell behind for long enough give up as well.
                let _ = server.check_replication().await;
                if rng.below(3) == 0 {
                    let _ = server.scrub(1 << 20).await;
                }
                let _ = server.check_chunks().await;
                let _ = server.check_space().await;
                if rng.below(4) > 0 {
                    let _ = server.advance().await;
                }
            }
            c.manager.expire();
        }
        versions.insert(c.route().version);
        for node in 1..=3 {
            match c.servers.get(&node) {
                Some(server) if has_failed(server) => _ = failed.insert(node),
                Some(_) => returned += usize::from(failed.remove(&node)),
                None => _ = failed.remove(&node),
            }
        }
        let status = c.servers.values().flat_map(StorageServer::status);
        for trouble in status.filter_map(|status| status.trouble) {
            hung += usize::from(trouble.message().contains("hangs"));
            lonely += usize::from(trouble.message().contains("cannot be reached"));
        }
    }

    // Repair everything. Then the remaining writes have to complete.
    for node in 1..=3 {
        c.manager.isolate(node, false);
    }
    c.expire().await;
    for node in 1..=3 {
        // Injected faults end when the disk is opened again.
        let silent = held.remove(&node).is_some();
        let faulty = cfg!(feature = "fault-injection");
        hangs.remove(&node);
        let Some(server) = c.servers.get(&node) else {
            continue;
        };
        if silent || seed.is_multiple_of(2) && (faulty || has_failed(server)) {
            c.kill(node);
        } else if faulty || has_failed(server) {
            let disk = TargetId(node.into());
            heal(server);
            // Tells the managers, if they do not know yet.
            server.fail_target(disk, "to be sure").await?;
            server.reopen_target(disk)?;
        }
    }
    for node in 1..=3 {
        if !c.servers.contains_key(&node) {
            c.start(node).await?;
        }
    }
    c.settle().await;
    shared.stop.store(true, Ordering::SeqCst);
    let finish = async {
        while let Some(task) = tasks.join_next().await {
            task.expect("client failed");
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(60), finish)
        .await
        .expect("a write never completed");
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    assert!(versions.len() > 3, "seed {seed} caused no failover");

    let writes = std::mem::take(&mut *shared.writes.lock().unwrap());
    let reads = std::mem::take(&mut *shared.reads.lock().unwrap());
    let known = std::mem::take(&mut *shared.versions.lock().unwrap());
    println!(
        "seed {seed}: {} chain versions, {} writes, {} abandoned, {} reads, hung {hung}, unreachable {lonely}, unreadable {disturbed}, returned {returned}",
        versions.len(),
        writes.iter().map(Vec::len).sum::<usize>(),
        shared.abandoned.load(Ordering::SeqCst),
        reads.iter().map(Vec::len).sum::<usize>()
    );
    for (key, ((mut ops, reads), known)) in writes.into_iter().zip(reads).zip(known).enumerate() {
        let last = known.iter().max_by_key(|(_, version)| **version);
        let name = String::from_utf8(vec![key as u8]).unwrap();
        c.check(&name, last.map(|(value, _)| value.as_str())).await;
        for (start, end, value) in reads {
            ops.push(Op {
                start,
                end,
                version: value.map_or(0, |value| known[&value]),
                write: false,
            });
        }
        if let Err(error) = check(&ops) {
            panic!("seed {seed}, key {key}: {error}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acknowledged_operations_stay_linearizable_across_failovers() -> Result<()> {
    let seeds = std::env::var("THREEFS_SEEDS").map_or(0..20, |range| {
        let (from, to) = range.split_once("..").expect("FROM..TO");
        from.parse().unwrap()..to.parse().unwrap()
    });
    for seed in seeds {
        run(seed).await?;
    }
    Ok(())
}
