//! Removed chunks disappear completely after a while, and nothing of them ever
//! returns. See `src/forget.rs` for the reasons.

mod cluster;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use cluster::*;
use threefs_chunk::EngineConfig;
#[cfg(feature = "fault-injection")]
use threefs_core::NodeId;
use threefs_core::{ChunkId, ChunkVer, FeatureFlags, Result, StatusCode, TargetId};
use threefs_mgmtd::Command;
use threefs_proto::services::{
    ChainEpoch, ChunkChange, ChunkContent, ChunkGuard, ChunkRange, ChunkRow, ListChunks,
    ReadVersions, ReplaceChunk,
};
use threefs_storage::{ChainRoute, StorageConfig, format_target};

const AGE: Duration = Duration::from_micros(500);

fn forgetting(c: &Cluster, node: u32) -> StorageConfig {
    StorageConfig {
        forget_after: AGE,
        ..config(&c.root, node, false)
    }
}

/// Like [`Cluster::new`], with servers that forget.
async fn new(name: &str) -> Result<Cluster> {
    with_layout(name, LAYOUT).await
}

async fn with_layout(name: &str, layout: EngineConfig) -> Result<Cluster> {
    let mut c = Cluster::with_layout(name, 3, layout).await?;
    for node in 1..=3 {
        restart(&mut c, node).await?;
    }
    c.expire().await;
    c.settle().await;
    while c.serving() != [1, 2, 3] {
        c.manager.apply(Command::Rotate(CHAIN))?;
        c.settle().await;
    }
    Ok(c)
}

async fn restart(c: &mut Cluster, node: u32) -> Result<()> {
    if c.servers.contains_key(&node) {
        c.kill(node);
    }
    c.start_with(forgetting(c, node)).await
}

/// Let the tombstones get old enough and forget them.
async fn forget(c: &Cluster) -> Result<()> {
    for _ in 0..2 {
        for server in c.servers.values() {
            server.forget_removed().await?;
        }
        c.clock.pass(AGE.as_micros() as u64);
    }
    for server in c.servers.values() {
        server.forget_removed().await?;
    }
    Ok(())
}

async fn change(
    c: &Cluster,
    key: &str,
    sequence: u64,
    guard: ChunkGuard,
    change: ChunkChange,
) -> Result<u32> {
    let head = c.servers[&c.serving()[0]].addresses().0;
    update(head, c.at(), key, sequence, guard, change).await
}

fn put(data: &str) -> ChunkChange {
    ChunkChange::Put(Bytes::copy_from_slice(data.as_bytes()))
}

async fn remove(c: &Cluster, key: &str, sequence: u64) -> Result<u32> {
    change(c, key, sequence, ChunkGuard::Any, ChunkChange::Remove).await
}

/// Everything in the index of a server, with tombstones.
async fn rows(c: &Cluster, node: u32) -> Result<Vec<ChunkRow>> {
    let (mut rows, mut after) = (Vec::new(), None);
    loop {
        let request = ListChunks {
            at: c.at(),
            prefix: Bytes::new(),
            after,
            limit: 100,
            tombstones: true,
            reverse: false,
            peek: None,
        };
        let page = call(c.servers[&node].addresses().0, &request).await?;
        rows.extend(page.rows);
        after = page.next;
        if after.is_none() {
            return Ok(rows);
        }
    }
}

async fn count(c: &Cluster) -> Result<Vec<usize>> {
    let mut counts = Vec::new();
    for node in c.serving() {
        counts.push(rows(c, node).await?.len());
    }
    Ok(counts)
}

/// The version and the value at one server.
async fn version(c: &Cluster, node: u32, key: &str) -> Result<(u32, Option<Bytes>)> {
    let request = read_request(c.at(), key);
    let reply = call(c.servers[&node].addresses().0, &request).await?;
    Ok(open(reply.values))
}

fn read_request(at: ChainEpoch, key: &str) -> ReadVersions {
    ReadVersions {
        at,
        ranges: vec![ChunkRange {
            chunk: ChunkId::new(key),
            offset: 0,
            len: 2048,
        }],
        flags: 0,
    }
}

fn open(mut values: Vec<threefs_proto::services::ChunkVersion>) -> (u32, Option<Bytes>) {
    let value = values.pop().expect("one value");
    let data = match value.content {
        ChunkContent::Absent => None,
        ChunkContent::Data(data) => Some(data),
        ChunkContent::Sealed(_) => panic!("nothing is sealed"),
    };
    (value.version.get(), data)
}

#[tokio::test]
async fn versions_go_on_after_a_chunk_is_forgotten() -> Result<()> {
    let mut c = new("forget-versions").await?;
    for sequence in 1..=4 {
        c.write(1, "a", sequence, "old").await?;
    }
    c.write(1, "b", 1, "other").await?;
    assert_eq!(version(&c, 2, "c").await?, (0, None));
    assert_eq!(remove(&c, "a", 5).await?, 5);
    // A retry finds the receipt for as long as was promised.
    c.servers[&1].forget_removed().await?;
    c.clock.pass(AGE.as_micros() as u64 - 1);
    c.servers[&1].forget_removed().await?;
    assert_eq!(remove(&c, "a", 5).await?, 5);
    assert_eq!(count(&c).await?, [2; 3]);

    forget(&c).await?;
    assert_eq!(count(&c).await?, [1; 3]);
    for key in ["a", "c"] {
        for node in 1..=3 {
            assert_eq!(version(&c, node, key).await?, (5, None));
        }
    }
    // A creation that was meant for the state before cannot apply now.
    for old in [0, 4, 6] {
        let late = change(&c, "c", 1, ChunkGuard::Version(ChunkVer(old)), put("late")).await;
        assert_eq!(late.unwrap_err().code(), StatusCode::PreconditionFailed);
    }
    let guard = ChunkGuard::Version(ChunkVer(5));
    assert_eq!(change(&c, "c", 1, guard, put("new")).await?, 6);
    assert_eq!(c.write(1, "a", 6, "new").await?, 6);
    assert_eq!(c.write(1, "b", 2, "again").await?, 2);
    assert_eq!(change(&c, "d", 1, ChunkGuard::Absent, put("d")).await?, 6);

    // The floor and what is above it outlive all servers.
    for node in 1..=3 {
        restart(&mut c, node).await?;
    }
    c.expire().await;
    c.settle().await;
    c.check("a", Some("new")).await;
    assert_eq!(version(&c, 2, "e").await?, (5, None));
    let head = c.serving()[0];
    assert_eq!(c.write(head, "e", 1, "e").await?, 6);
    Ok(())
}

/// The queue is lost with the process. A walk finds the tombstones again.
#[tokio::test]
async fn a_restarted_server_finds_its_tombstones() -> Result<()> {
    let mut c = new("forget-restart").await?;
    for n in 0..20 {
        c.write(1, &format!("k{n}"), 1, "old").await?;
        if n % 2 == 0 {
            remove(&c, &format!("k{n}"), 2).await?;
        }
    }
    for node in 1..=3 {
        restart(&mut c, node).await?;
    }
    c.expire().await;
    c.settle().await;
    assert_eq!(count(&c).await?, [20; 3]);
    forget(&c).await?;
    assert_eq!(count(&c).await?, [10; 3]);
    let head = c.serving()[0];
    let chunks = c.servers[&head].status()[0].chunks;
    assert_eq!((chunks.forgotten, chunks.tombstones), (10, 0));
    Ok(())
}

/// The others need not wait for a server that may never return.
#[tokio::test]
async fn a_returning_server_drops_what_was_forgotten_without_it() -> Result<()> {
    let mut c = new("forget-return").await?;
    for key in ["a", "b", "c", "d"] {
        c.write(1, key, 1, "old").await?;
    }
    c.kill(3);
    c.expire().await;
    c.settle().await;
    assert_eq!(c.serving(), [1, 2]);
    for key in ["a", "b", "d"] {
        remove(&c, key, 2).await?;
    }
    forget(&c).await?;
    assert_eq!(count(&c).await?, [1; 2]);
    assert_eq!(c.write(1, "b", 3, "new").await?, 3);

    c.start_with(forgetting(&c, 3)).await?;
    c.settle().await;
    assert_eq!(c.serving(), [1, 2, 3]);
    assert_eq!(count(&c).await?, [2; 3]);
    c.check("a", None).await;
    c.check("b", Some("new")).await;
    c.check("c", Some("old")).await;
    // It serves alone with the same floor.
    c.kill(1);
    c.kill(2);
    c.expire().await;
    c.settle().await;
    assert_eq!(c.serving(), [3]);
    assert_eq!(version(&c, 3, "a").await?, (2, None));
    assert_eq!(c.write(3, "a", 3, "new").await?, 3);
    Ok(())
}

#[tokio::test]
async fn nothing_is_forgotten_while_a_server_catches_up() -> Result<()> {
    let mut c = new("forget-syncing").await?;
    c.write(1, "a", 1, "old").await?;
    c.kill(3);
    c.expire().await;
    c.settle().await;
    c.start_with(forgetting(&c, 3)).await?;
    // It joins and receives everything, but does not say so yet.
    while c.route().syncing().is_none() || c.servers[&3].status()[0].epoch.is_none() {
        for server in c.servers.values() {
            server.heartbeat().await?;
            let _ = server.advance().await;
        }
    }
    for node in [1, 2, 1, 2] {
        let _ = c.servers[&node].advance().await;
    }
    remove(&c, "a", 2).await?;
    forget(&c).await?;
    assert!(c.route().syncing().is_some());
    assert_eq!(count(&c).await?, [1; 2]);
    c.settle().await;
    assert_eq!(c.serving(), [1, 2, 3]);
    forget(&c).await?;
    assert_eq!(count(&c).await?, [0; 3]);
    Ok(())
}

/// The head cannot reach one of the others at first, so floors and tombstones
/// differ between the servers. Then one of them dies.
#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn an_interruption_at_any_member_is_repaired() -> Result<()> {
    for unreachable in [2, 3] {
        for dies in 0..=3 {
            let mut c = new(&format!("forget-part-{unreachable}-{dies}")).await?;
            for key in ["a", "b"] {
                c.write(1, key, 1, "old").await?;
                remove(&c, key, 2).await?;
            }
            c.servers[&1].forget_removed().await?;
            c.clock.pass(AGE.as_micros() as u64);
            c.servers[&1].cut_off(NodeId(unreachable), true);
            assert!(c.servers[&1].forget_removed().await.is_err());
            // Nobody has dropped anything, and nobody shows the new floor.
            assert_eq!(rows(&c, 3).await?.len(), 2);
            assert_eq!(version(&c, 3, "new").await?, (0, None));
            assert_eq!(version(&c, 2, "new").await?, (0, None));
            c.servers[&1].cut_off(NodeId(unreachable), false);
            if dies > 0 {
                c.kill(dies);
                c.expire().await;
                c.settle().await;
            } else {
                c.servers[&1].forget_removed().await?;
            }
            let head = c.serving()[0];
            // Unless the only one with the new floor is gone.
            let fresh = if (unreachable, dies) == (2, 1) { 1 } else { 3 };
            for (sequence, key, version) in [(3, "a", 3), (1, "c", fresh)] {
                let created = c.write(head, key, sequence, "new").await?;
                assert_eq!(created, version, "{key} at {head}");
                c.check(key, Some("new")).await;
            }
            forget(&c).await?;
            assert_eq!(count(&c).await?, vec![2; c.serving().len()]);
            if dies > 0 {
                c.start_with(forgetting(&c, dies)).await?;
                c.settle().await;
            }
            assert_eq!(count(&c).await?, [2; 3]);
            c.check("a", Some("new")).await;
            c.check("b", None).await;
        }
    }
    Ok(())
}

/// A value that only the head has so far is older than the floor to be. No
/// other member would take it afterwards.
#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn a_pending_creation_is_finished_first() -> Result<()> {
    let c = new("forget-pending").await?;
    c.write(1, "a", 1, "old").await?;
    remove(&c, "a", 2).await?;
    c.servers[&1].forget_removed().await?;
    c.clock.pass(AGE.as_micros() as u64);
    c.servers[&1].cut_off(NodeId(2), true);
    assert!(c.write(1, "b", 1, "new").await.is_err());
    // The head cannot finish it and leaves everything as it is.
    assert!(c.servers[&1].forget_removed().await.is_err());
    c.servers[&1].cut_off(NodeId(2), false);
    c.servers[&1].forget_removed().await?;
    assert_eq!(count(&c).await?, [1; 3]);
    c.check("b", Some("new")).await;
    assert_eq!(version(&c, 2, "b").await?.0, 1);
    assert_eq!(c.write(1, "b", 2, "newer").await?, 2);
    c.settle().await;
    Ok(())
}

/// Many times more chunks than fit, each under a new key.
#[tokio::test]
async fn a_small_target_survives_any_number_of_new_keys() -> Result<()> {
    let mut c = Cluster::new("forget-churn", 1).await?;
    let small = EngineConfig {
        max_chunk: 4096,
        regions: 3,
    };
    format_target(&c.path(2), CLUSTER, TargetId(2), small)?;
    let mut settings = forgetting(&c, 2);
    restart(&mut c, 1).await?;
    c.start_with(settings.clone()).await?;
    c.manager.apply(Command::SetChain {
        id: CHAIN,
        targets: vec![TargetId(1), TargetId(2)],
    })?;
    c.expire().await;
    c.settle().await;
    assert_eq!(c.serving(), [1, 2]);
    let mut refused = None;
    for round in 0..2 {
        for n in 0..4000 {
            let key = format!("{round}-{n}");
            if let Err(error) = patiently(async || c.write(1, &key, 1, "value").await).await {
                refused = Some((round, n, error.code()));
                break;
            }
            patiently(async || remove(&c, &key, 2).await).await?;
            if n % 100 == 0 {
                c.servers[&1].forget_removed().await?;
                c.clock.pass(AGE.as_micros() as u64);
                for server in c.servers.values() {
                    server.heartbeat().await?;
                    server.check_space().await?;
                }
            }
        }
        if round == 0 {
            assert_eq!(refused, None);
            forget(&c).await?;
            assert_eq!(count(&c).await?, [0; 2]);
            assert!(fs::metadata(c.path(2).join("metadata.wal"))?.len() < 1 << 20);
            // The same without forgetting ends after the 512 slots.
            settings = config(&c.root, 1, false);
            c.kill(1);
            c.expire().await;
            c.settle().await;
            c.start_with(settings.clone()).await?;
            c.settle().await;
            c.manager.apply(Command::Rotate(CHAIN))?;
            c.settle().await;
            assert_eq!(c.serving(), [1, 2]);
        }
    }
    let (round, n, code) = refused.expect("a full target");
    assert_eq!((round, code), (1, StatusCode::NoSpace));
    assert!((400..=512).contains(&n), "{n}");
    Ok(())
}

/// Repeat the same request if a slow machine did not finish it in time.
async fn patiently<T>(request: impl AsyncFn() -> Result<T>) -> Result<T> {
    for _ in 0..10 {
        match request().await {
            Err(error) if error.code() == StatusCode::TimedOut => {}
            result => return result,
        }
    }
    request().await
}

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

/// A state of a key that somebody saw or produced.
#[derive(Debug, Clone)]
struct Seen {
    start: usize,
    end: usize,
    version: u32,
    value: Option<String>,
    write: bool,
}

/// An update that may have taken effect.
#[derive(Debug, Clone)]
struct Tried {
    start: usize,
    guard: Option<u32>,
    /// `None` for a removal.
    value: Option<String>,
}

/// Versions tell in which order the states of a key followed each other.
fn check(seen: &[Seen], tried: &[Tried]) -> std::result::Result<(), String> {
    let mut values: BTreeMap<u32, &str> = BTreeMap::new();
    let mut versions: BTreeMap<&str, u32> = BTreeMap::new();
    let mut absent = BTreeSet::new();
    let mut written = BTreeSet::new();
    for s in seen {
        match s.value.as_deref() {
            Some(value) => {
                if *values.entry(s.version).or_insert(value) != value {
                    return Err(format!("{s:?} repeats a version"));
                }
                if *versions.entry(value).or_insert(s.version) != s.version {
                    return Err(format!("{s:?} returned"));
                }
                let source = tried.iter().find(|t| t.value.as_deref() == Some(value));
                if source.is_none_or(|t| t.start > s.end) {
                    return Err(format!("{s:?} has no source"));
                }
            }
            None => {
                absent.insert(s.version);
            }
        }
        if s.write && !written.insert(s.version) {
            return Err(format!("{s:?} was written twice"));
        }
    }
    if let Some(version) = absent.iter().find(|v| values.contains_key(v)) {
        return Err(format!("version {version} is live and absent"));
    }
    let mut order: Vec<_> = seen.iter().collect();
    order.sort_by_key(|s| s.start);
    let mut ended: Vec<_> = seen.iter().collect();
    ended.sort_by_key(|s| s.end);
    let mut ended = ended.into_iter().peekable();
    let mut last: Option<&Seen> = None;
    let mut live = None;
    for s in order {
        while let Some(done) = ended.next_if(|done| done.end < s.start) {
            if last.is_none_or(|l| l.version < done.version) {
                last = Some(done);
            }
            if done.value.is_some() {
                live = live.max(Some(done.version));
            }
        }
        if let Some(last) = last
            && (s.version < last.version || (s.write && s.version == last.version))
        {
            return Err(format!("{s:?} follows {last:?}"));
        }
        // A value does not vanish by itself.
        if s.value.is_none()
            && let Some(live) = live
            && !tried
                .iter()
                .any(|t| t.value.is_none() && t.start <= s.end && t.guard >= Some(live))
        {
            return Err(format!("{s:?} lost version {live}"));
        }
    }
    Ok(())
}

#[test]
fn the_checker_rejects_returning_values_and_repeated_versions() {
    let seen = |start, end, version, value: Option<&str>, write| Seen {
        start,
        end,
        version,
        value: value.map(str::to_owned),
        write,
    };
    let tried = [
        Tried {
            start: 0,
            guard: Some(0),
            value: Some("a".into()),
        },
        Tried {
            start: 4,
            guard: Some(1),
            value: None,
        },
    ];
    let first = seen(0, 1, 1, Some("a"), true);
    let gone = seen(6, 7, 2, None, false);
    assert!(check(&[first.clone(), gone.clone()], &tried).is_ok());
    assert!(check(&[first.clone(), seen(6, 7, 9, None, false)], &tried).is_ok());
    let early = seen(2, 3, 2, None, false);
    assert!(check(&[first.clone(), early], &tried).is_err());
    for (version, value) in [(1, Some("a")), (3, Some("a")), (0, None), (1, None)] {
        let late = seen(8, 9, version, value, false);
        assert!(check(&[first.clone(), gone.clone(), late], &tried).is_err());
    }
}

const KEYS: usize = 4;
/// Of what identifies a value. The rest of a large one is padding.
const TEXT: usize = 10;

fn text(value: &[u8]) -> String {
    String::from_utf8(value[..TEXT].to_vec()).unwrap()
}

struct Shared {
    pool: Pool,
    manager: Arc<Manager>,
    tick: AtomicUsize,
    stop: AtomicBool,
    routes: Mutex<Vec<ChainRoute>>,
    seen: Mutex<Vec<Vec<Seen>>>,
    tried: Mutex<Vec<Vec<Tried>>>,
}

impl Shared {
    fn tick(&self) -> usize {
        self.tick.fetch_add(1, Ordering::SeqCst)
    }

    fn route(&self, rng: &mut Rng) -> ChainRoute {
        let current = self.manager.current().chains[&CHAIN].clone();
        let mut routes = self.routes.lock().unwrap();
        if routes.last() != Some(&current) {
            routes.push(current.clone());
        }
        let recent = routes.len().min(3);
        match rng.below(4) {
            0 => routes[routes.len() - 1 - rng.below(recent)].clone(),
            _ => current,
        }
    }

    async fn read(&self, key: usize, rng: &mut Rng) -> Option<(u32, bool)> {
        let route = self.route(rng);
        let member = &route.members[rng.below(route.members.len())];
        let at = ChainEpoch {
            chain: CHAIN,
            version: route.version,
        };
        let start = self.tick();
        let request = read_request(at, &key.to_string());
        match self.pool.call(member.client, &request).await {
            Ok(reply) => {
                let (version, value) = open(reply.values);
                let value = value.map(|data| text(&data));
                let live = value.is_some();
                self.see(key, start, version, value, false);
                Some((version, live))
            }
            Err(error) => {
                assert!(expected(error.code()), "read failed: {error}");
                None
            }
        }
    }

    fn see(&self, key: usize, start: usize, version: u32, value: Option<String>, write: bool) {
        let end = self.tick();
        self.seen.lock().unwrap()[key].push(Seen {
            start,
            end,
            version,
            value,
            write,
        });
    }
}

fn expected(code: StatusCode) -> bool {
    matches!(
        code,
        StatusCode::Unavailable
            | StatusCode::NotAdmitted
            | StatusCode::VersionMismatch
            | StatusCode::TimedOut
    )
}

/// Reads a key, then replaces or removes exactly what it found. Receipts do not
/// last here, so only the guard keeps a repeated request from applying twice.
async fn client(shared: Arc<Shared>, client: u128, mut rng: Rng) {
    let mut sequence = 0;
    while !shared.stop.load(Ordering::SeqCst) {
        let key = rng.below(KEYS);
        let found = shared.read(key, &mut rng).await;
        tokio::task::yield_now().await;
        let Some((version, live)) = found else {
            continue;
        };
        if rng.below(3) == 0 {
            continue;
        }
        sequence += 1;
        let value = (!live || rng.below(3) == 0).then(|| format!("{client:03}-{sequence:06}"));
        // Without a guard it is only sent once.
        let blind = value.is_some() && rng.below(4) == 0;
        let change = match &value {
            None => ChunkChange::Remove,
            // Of a large value this is a patch.
            Some(value) if live && rng.below(4) > 0 => ChunkChange::Write(0, value.clone().into()),
            Some(value) if key % 2 == 1 => put(&(value.clone() + &" ".repeat(100_000))),
            Some(value) => put(value),
        };
        let flags = match rng.below(2) {
            0 => FeatureFlags::DEFAULT,
            _ => FeatureFlags::SKIP_DEDUPLICATION,
        };
        let start = shared.tick();
        shared.tried.lock().unwrap()[key].push(Tried {
            start,
            guard: (!blind).then_some(version),
            value: value.clone(),
        });
        for _ in 0..1 + 20 * usize::from(!blind) {
            let route = shared.route(&mut rng);
            let Some(head) = route.serving().next() else {
                continue;
            };
            let request = ReplaceChunk {
                at: ChainEpoch {
                    chain: CHAIN,
                    version: route.version,
                },
                chunk: ChunkId::new(key.to_string()),
                tag: tag(client, sequence),
                flags: flags.bits(),
                guard: match blind {
                    true => ChunkGuard::Any,
                    false => ChunkGuard::Version(ChunkVer(version)),
                },
                change: change.clone(),
            };
            match shared.pool.call(head.client, &request).await {
                Ok(reply) => {
                    let version = reply.version.get();
                    shared.see(key, start, version, value, true);
                    break;
                }
                // Too late, or an earlier attempt took effect.
                Err(error) if error.code() == StatusCode::PreconditionFailed => break,
                Err(error) => assert!(expected(error.code()), "update failed: {error}"),
            }
            tokio::task::yield_now().await;
        }
    }
}

async fn random(seed: u64) -> Result<()> {
    let layout = EngineConfig {
        max_chunk: 1 << 18,
        ..LAYOUT
    };
    let mut c = with_layout(&format!("forget-random{seed}"), layout).await?;
    // Only here, as tests that run beside this one may not fail on a slow disk.
    let hasty = |c: &Cluster, node| StorageConfig {
        peer_timeout: Duration::from_millis(100),
        ..forgetting(c, node)
    };
    for node in 1..=3 {
        c.kill(node);
        c.start_with(hasty(&c, node)).await?;
    }
    c.expire().await;
    c.settle().await;
    let mut rng = Rng(seed);
    let shared = Arc::new(Shared {
        pool: Pool::default(),
        manager: Arc::clone(&c.manager),
        tick: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        routes: Mutex::default(),
        seen: Mutex::new(vec![Vec::new(); KEYS]),
        tried: Mutex::new(vec![Vec::new(); KEYS]),
    });
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..5 {
        let rng = Rng(seed ^ ((n + 1) << 32));
        tasks.spawn(client(Arc::clone(&shared), u128::from(n) + 10, rng));
    }
    let mut versions = BTreeSet::new();
    let (mut forgotten, mut interrupted) = (0, 0);
    let count = |c: &Cluster| {
        let status = c.servers.values().flat_map(|server| server.status());
        status.map(|status| status.chunks.forgotten).sum::<u64>()
    };
    for _ in 0..60 {
        let node = 1 + rng.below(3) as u32;
        let up = c.servers.contains_key(&node);
        match rng.below(12) {
            0 | 1 if up => {
                forgotten += c.servers[&node].status()[0].chunks.forgotten;
                c.kill(node);
            }
            0..=3 if !up => {
                let _ = c.start_with(hasty(&c, node)).await;
            }
            4 => c.manager.isolate(node, true),
            5 | 6 => c.manager.isolate(node, false),
            7 => c.manager.apply(Command::Rotate(CHAIN))?,
            #[cfg(feature = "fault-injection")]
            n @ 8.. if up => {
                let peer = NodeId(1 + rng.below(3) as u32);
                c.servers[&node].cut_off(peer, n == 8);
            }
            _ => {}
        }
        c.clock.pass(rng.below(LEASE as usize / 3) as u64);
        for _ in 0..1 + rng.below(4) {
            for server in c.servers.values() {
                if rng.below(5) > 0 {
                    let _ = server.heartbeat().await;
                }
                if rng.below(4) > 0 {
                    let _ = server.advance().await;
                }
                interrupted += usize::from(server.forget_removed().await.is_err());
            }
            c.manager.expire();
        }
        versions.insert(c.route().version);
    }
    for node in 1..=3 {
        c.manager.isolate(node, false);
        if let Some(server) = c.servers.get(&node) {
            forgotten += server.status()[0].chunks.forgotten;
            c.kill(node);
        }
    }
    c.expire().await;
    // From here on nothing may fail, even if a disk is slow.
    for node in 1..=3 {
        c.start_with(forgetting(&c, node)).await?;
    }
    c.expire().await;
    c.settle().await;
    shared.stop.store(true, Ordering::SeqCst);
    while let Some(task) = tasks.join_next().await {
        task.expect("client failed");
    }
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    for key in 0..KEYS {
        for node in 1..=3 {
            let start = shared.tick();
            let (version, value) = version(&c, node, &key.to_string()).await?;
            let value = value.map(|data| text(&data));
            shared.see(key, start, version, value, false);
        }
    }
    forget(&c).await?;
    forgotten += count(&c);
    let left = rows(&c, 1).await?;
    assert!(left.len() <= KEYS);
    for node in 2..=3 {
        assert_eq!(rows(&c, node).await?, left, "seed {seed}");
    }
    let seen = std::mem::take(&mut *shared.seen.lock().unwrap());
    let tried = std::mem::take(&mut *shared.tried.lock().unwrap());
    println!(
        "seed {seed}: {} chain versions, {} states, {} updates, {forgotten} forgotten, {interrupted} interrupted",
        versions.len(),
        seen.iter().map(Vec::len).sum::<usize>(),
        tried.iter().map(Vec::len).sum::<usize>(),
    );
    for (key, (seen, tried)) in seen.iter().zip(&tried).enumerate() {
        if let Err(error) = check(seen, tried) {
            panic!("seed {seed}, key {key}: {error}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_values_never_return_across_failovers() -> Result<()> {
    let seeds = std::env::var("THREEFS_SEEDS").map_or(0..12, |range| {
        let (from, to) = range.split_once("..").expect("FROM..TO");
        from.parse().unwrap()..to.parse().unwrap()
    });
    for seed in seeds {
        random(seed).await?;
    }
    Ok(())
}

/// Prints what many removed chunks cost. The process keeps freed memory, so only
/// the first two reports tell what the index takes.
/// `THREEFS_KEYS=1000000 cargo test --release ... -- --ignored --nocapture`
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement"]
async fn the_cost_of_removed_chunks() -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let keys: usize = std::env::var("THREEFS_KEYS").map_or(20_000, |n| n.parse().unwrap());
    let mut c = Cluster::new("forget-cost", 1).await?;
    // Twice as many small slots as needed.
    c.servers.remove(&1).expect("running").shutdown().await?;
    let root = c.root.join("large");
    fs::create_dir(&root)?;
    let layout = EngineConfig {
        max_chunk: 4096,
        regions: (keys / 128 + 16) as u32,
    };
    format_target(&root.join("2"), CLUSTER, TargetId(2), layout)?;
    let mut settings = config(&root, 2, false);
    settings.forget_after = AGE;
    c.root = root;
    let other = ChainEpoch {
        chain: threefs_core::ChainId(2),
        version: threefs_core::ChainVersion(1),
    };
    c.start_with(settings).await?;
    c.manager.apply(Command::SetChain {
        id: other.chain,
        targets: vec![TargetId(2)],
    })?;
    let server = &c.servers[&2];
    while server.heartbeat().await.is_err() || server.advance().await != Ok(true) {}

    let report = |what: &str, seconds: f64| {
        let pages = fs::read_to_string("/proc/self/statm").unwrap();
        let resident: u64 = pages.split(' ').nth(1).unwrap().parse().unwrap();
        let blocks = |name| fs::metadata(c.path(2).join(name)).unwrap().blocks() * 512;
        println!(
            "{what}: {seconds:.1} s, data {} MiB, log {} MiB, resident {} MiB",
            blocks("extents.bin") >> 20,
            blocks("metadata.wal") >> 20,
            (resident * 4096) >> 20
        );
    };
    server.forget_removed().await?;
    report("empty", 0.0);
    let address = server.addresses().0;
    let next = Arc::new(AtomicUsize::new(0));
    // First forget them right away, then only at the end.
    for (phase, name) in ["removed and forgotten", "removed"].into_iter().enumerate() {
        let began = std::time::Instant::now();
        let end = keys * (phase + 1);
        let mut tasks = tokio::task::JoinSet::new();
        for client in 0..32 {
            let (next, at) = (Arc::clone(&next), other.clone());
            tasks.spawn(async move {
                let pool = Pool::default();
                loop {
                    let n = next.fetch_add(1, Ordering::SeqCst);
                    if n >= end {
                        return;
                    }
                    for (step, change) in
                        [put("value"), ChunkChange::Remove].into_iter().enumerate()
                    {
                        let request = ReplaceChunk {
                            at: at.clone(),
                            chunk: ChunkId::new(format!("chunk-{n:012}")),
                            tag: tag(client, (2 * n + step) as u64 + 1),
                            flags: FeatureFlags::DEFAULT.bits(),
                            guard: ChunkGuard::Any,
                            change,
                        };
                        pool.call(address, &request).await.unwrap();
                    }
                }
            });
        }
        while !tasks.is_empty() {
            server.check_space().await?;
            if phase == 0 {
                server.forget_removed().await?;
                c.clock.pass(AGE.as_micros() as u64);
                server.heartbeat().await?;
            }
            let pause = tokio::time::Instant::now() + Duration::from_millis(50);
            while let Ok(Some(done)) = tokio::time::timeout_at(pause, tasks.join_next()).await {
                done.expect("client failed");
            }
        }
        next.store(end, Ordering::SeqCst);
        report(name, began.elapsed().as_secs_f64());
    }
    let began = std::time::Instant::now();
    let mut passes = 0;
    while server.status()[0].chunks.forgotten < 2 * keys as u64 {
        server.forget_removed().await?;
        c.clock.pass(AGE.as_micros() as u64);
        server.heartbeat().await?;
        passes += 1;
    }
    let took = began.elapsed().as_secs_f64();
    for _ in 0..200 {
        server.check_disks().await?;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    report(&format!("forgotten in {passes} passes"), took);
    Ok(())
}
