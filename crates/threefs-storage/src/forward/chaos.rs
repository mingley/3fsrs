//! Random schedules of one chain within one chain version. Messages are lost
//! on the way there or back, repeated, and delivered again much later. Local
//! steps fail, and replicas crash and lose their deferred commits. After every
//! local step the durable state of all replicas is checked against the two
//! statements that recovery relies on. Everything runs on one thread, so a
//! seed always gives the same schedule.

use super::{Load, Successor, handle};
use crate::wire::{PatchStep, Request};
use crate::{Chain, Content, Mutation, Replica, RequestId, value};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use threefs_chunk::{Chunk, ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_net::{Clock, Transport};
use threefs_proto::MessagePacket;
use tokio::task::yield_now;

const CHAIN: ChainId = ChainId(1);
const EPOCH: ChainVersion = ChainVersion(9);
const KEYS: u8 = 2;
const CONFIG: EngineConfig = EngineConfig {
    max_chunk: 128 << 10,
    regions: 8,
};

type Reply = Pin<Box<dyn Future<Output = Result<MessagePacket>> + Send>>;

struct Member {
    replica: Arc<Replica>,
    disk: Arc<ChunkEngine>,
    /// Counts restarts. Work that began before one ends with an error.
    life: u64,
}

struct World {
    root: PathBuf,
    random: AtomicU64,
    faulty: AtomicBool,
    members: [Mutex<Member>; 3],
    load: Load,
    /// Every message between replicas, to be delivered again.
    sent: Mutex<Vec<(usize, MessagePacket)>>,
    /// What the tail ever made visible.
    published: Mutex<BTreeMap<(ChunkId, u32), Bytes>>,
    running: AtomicUsize,
    confirmed: AtomicUsize,
    refused: AtomicUsize,
    /// Patches that a replica staged or published, and that it could not use.
    patched: AtomicUsize,
    unpatched: AtomicUsize,
}

impl Drop for World {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn key(n: u8) -> ChunkId {
    ChunkId::new([n])
}

fn failure(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, reason)
}

fn open(root: &Path, node: usize, life: u64) -> Result<Member> {
    let path = |life| root.join(format!("{node}-{life}"));
    if life > 0 {
        // The old engine never gets to write its deferred commits here.
        fs::create_dir(path(life))?;
        for file in ["extents.bin", "metadata.wal"] {
            fs::copy(path(life - 1).join(file), path(life).join(file))?;
        }
    }
    let disk = Arc::new(ChunkEngine::open_with_config(&path(life), CONFIG)?);
    let replica = Arc::new(Replica::new(Arc::clone(&disk), CHAIN, EPOCH, node == 2));
    Ok(Member {
        replica,
        disk,
        life,
    })
}

fn contents(chunk: &Chunk) -> (u32, Bytes) {
    (chunk.meta().version.get(), chunk.read().unwrap().into())
}

impl World {
    fn new(seed: u64) -> Result<Arc<Self>> {
        let root = std::env::temp_dir().join(format!("chaos-{}-{seed}", std::process::id()));
        fs::create_dir(&root)?;
        let member = |node| Ok::<_, ThreeFsError>(Mutex::new(open(&root, node, 0)?));
        let members = [member(0)?, member(1)?, member(2)?];
        Ok(Arc::new(Self {
            root,
            random: AtomicU64::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            faulty: AtomicBool::new(true),
            members,
            load: Load::default(),
            sent: Mutex::default(),
            published: Mutex::default(),
            running: AtomicUsize::new(0),
            confirmed: AtomicUsize::new(0),
            refused: AtomicUsize::new(0),
            patched: AtomicUsize::new(0),
            unpatched: AtomicUsize::new(0),
        }))
    }

    fn below(&self, n: usize) -> usize {
        let mut x = self.random.load(SeqCst);
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.random.store(x, SeqCst);
        (x >> 33) as usize % n
    }

    fn fault(&self, one_in: usize) -> bool {
        self.faulty.load(SeqCst) && self.below(one_in) == 0
    }

    async fn pause(&self) {
        for _ in 0..self.below(5) {
            yield_now().await;
        }
    }

    fn disk(&self, node: usize) -> Arc<ChunkEngine> {
        Arc::clone(&self.members[node].lock().unwrap().disk)
    }

    /// Crash and start again. A replica other than the head resolves what it
    /// has staged, as it does before it joins a chain version.
    fn restart(&self, node: usize) {
        let mut member = self.members[node].lock().unwrap();
        *member = open(&self.root, node, member.life + 1).unwrap();
        for meta in member.disk.handle_uncommitted_chunks(&[]) {
            assert_ne!(node, 2, "a pending image at the tail");
            if node > 0
                && let Ok(theirs) = self.disk(0).get(&meta.id)
                && theirs.meta().version >= meta.version
            {
                assert_eq!(theirs.meta().version, meta.version);
                member.disk.commit(&meta.id, meta.version).unwrap();
            }
        }
        drop(member);
        self.check();
    }

    /// What is staged here is staged at each predecessor, what is published
    /// is staged everywhere, and a published version never changes.
    fn check(&self) {
        let disks = [0, 1, 2].map(|node| self.disk(node));
        for id in (0..KEYS).map(key) {
            let mut before: Option<[Option<(u32, Bytes)>; 2]> = None;
            for disk in &disks {
                let images = [
                    disk.get(&id).ok().map(|c| contents(&c)),
                    disk.pending(&id).map(|c| contents(&c)),
                ];
                if let Some(theirs) = &before {
                    for (version, bytes) in images.iter().flatten() {
                        let latest = theirs.iter().flatten().map(|i| i.0).max();
                        assert!(latest >= Some(*version), "ahead of its predecessor");
                        for (_, same) in theirs.iter().flatten().filter(|i| i.0 == *version) {
                            assert_eq!(same, bytes, "two images of version {version}");
                        }
                    }
                }
                before = Some(images);
            }
            let [committed, pending] = before.unwrap();
            assert!(pending.is_none(), "a pending image at the tail");
            if let Some((version, bytes)) = committed {
                let mut published = self.published.lock().unwrap();
                let first = published.entry((id, version)).or_insert(bytes.clone());
                assert_eq!(*first, bytes, "version {version} changed");
            }
        }
    }

    /// One local step of a handler that began in `life`.
    async fn local(&self, node: usize, life: u64, packet: MessagePacket) -> Result<MessagePacket> {
        self.pause().await;
        if self.fault(60) {
            self.restart(node);
        }
        let replica = {
            let member = self.members[node].lock().unwrap();
            if member.life != life {
                return Err(failure("crashed"));
            }
            Arc::clone(&member.replica)
        };
        if self.fault(20) {
            return Err(failure("local step failed"));
        }
        let early = Request::confirmed_commit(&packet)?.is_some();
        let stages = matches!(
            Request::decode(&packet)?.3,
            Request::Patch(PatchStep::Stage | PatchStep::Publish, _)
        );
        let result = replica.handle(packet);
        if let Ok(reply) = &result
            && stages
        {
            let count = match crate::wire::Reply::decode(reply)? {
                crate::wire::Reply::Ack => &self.patched,
                _ => &self.unpatched,
            };
            count.fetch_add(1, SeqCst);
        }
        self.check();
        if early {
            let count = match &result {
                Ok(_) => &self.confirmed,
                Err(_) => &self.refused,
            };
            count.fetch_add(1, SeqCst);
        }
        if self.fault(60) {
            self.restart(node);
            return Err(failure("crashed"));
        }
        result
    }

    fn deliver(self: &Arc<Self>, node: usize, packet: MessagePacket) -> Reply {
        let world = Arc::clone(self);
        Box::pin(async move {
            let life = world.members[node].lock().unwrap().life;
            let next = (node < 2).then(|| Successor {
                peer: NodeId(node as u32 + 1),
                tail: node == 1,
                early: (node == 0).then(|| world.load.clone()),
                transport: Link(Arc::clone(&world), NodeId(node as u32)),
            });
            handle(next.as_ref(), packet, |p| world.local(node, life, p)).await
        })
    }

    /// Run a handler that keeps going even if its caller gives up.
    fn spawn(
        self: &Arc<Self>,
        node: usize,
        packet: MessagePacket,
    ) -> tokio::task::JoinHandle<Result<MessagePacket>> {
        self.running.fetch_add(1, SeqCst);
        let (work, world) = (self.deliver(node, packet), Arc::clone(self));
        tokio::spawn(async move {
            let result = work.await;
            world.running.fetch_sub(1, SeqCst);
            result
        })
    }

    async fn drain(&self) {
        while self.running.load(SeqCst) > 0 {
            yield_now().await;
        }
    }
}

struct Link(Arc<World>, NodeId);

impl Clock for Link {
    fn now_micros(&self) -> u64 {
        1
    }
}

impl Transport for Link {
    fn local_node(&self) -> NodeId {
        self.1
    }

    async fn call(&self, dst: NodeId, packet: MessagePacket) -> Result<MessagePacket> {
        let (world, node) = (&self.0, dst.get() as usize);
        world.sent.lock().unwrap().push((node, packet.clone()));
        world.pause().await;
        if world.fault(12) {
            return Err(failure("request lost"));
        }
        if world.fault(12) {
            drop(world.spawn(node, packet.clone()));
        }
        let work = world.spawn(node, packet);
        if world.fault(12) {
            // The deadline passed. The other side does not know.
            return Err(failure("abandoned"));
        }
        let result = work.await.expect("handler panicked");
        world.pause().await;
        if world.fault(12) {
            return Err(failure("reply lost"));
        }
        result
    }
}

/// Returns how many images were confirmed and refused, and for how many
/// versions replicas received different images.
async fn run(seed: u64) -> Result<[usize; 3]> {
    let world = World::new(seed)?;
    let peers = (0..3).map(NodeId).collect();
    let coordinator = NodeId(9);
    let chain = Chain::new(CHAIN, EPOCH, peers, Link(Arc::clone(&world), coordinator))?;
    let chain = Arc::new(chain.with_forwarding());
    let mut tasks = tokio::task::JoinSet::new();
    let acknowledged = Arc::new(Mutex::new([0; KEYS as usize]));
    for writer in 0..3u16 {
        let (world, chain) = (Arc::clone(&world), Arc::clone(&chain));
        let acknowledged = Arc::clone(&acknowledged);
        tasks.spawn(async move {
            for sequence in 1..=12 {
                let lane = world.below(usize::from(KEYS));
                let id = key(lane as u8);
                let request = RequestId {
                    client: ClientId(u128::from(writer)),
                    channel: ChannelId(writer),
                    sequence: ChannelSeqNum(sequence),
                };
                let data = Bytes::from(format!("{writer}/{sequence}"));
                // Sometimes give up, so that another image takes the version.
                for _ in 0..world.below(4) + 1 {
                    let op = Mutation::Put(data.clone());
                    let flags = FeatureFlags::DEFAULT;
                    let Ok(version) = chain.update(&id, request, op, flags).await else {
                        continue;
                    };
                    let bytes =
                        world.published.lock().unwrap()[&(id.clone(), version.get())].clone();
                    let image = crate::wire::Image { version, bytes };
                    assert_eq!(value::open(&image)?.content, Content::Data(data));
                    let mut acknowledged = acknowledged.lock().unwrap();
                    acknowledged[lane] = acknowledged[lane].max(version.get());
                    break;
                }
                let (floor, at) = (acknowledged.lock().unwrap()[lane], world.below(3) as u32);
                if let Ok(seen) = chain.read_versioned(NodeId(at), &id).await {
                    assert!(seen.version.get() >= floor, "lost an acknowledged write");
                }
            }
            Ok::<_, ThreeFsError>(())
        });
    }
    let late = Arc::clone(&world);
    tasks.spawn(async move {
        for _ in 0..60 {
            for _ in 0..late.below(40) {
                yield_now().await;
            }
            let again = {
                let sent = late.sent.lock().unwrap();
                (!sent.is_empty()).then(|| sent[late.below(sent.len())].clone())
            };
            if let Some((node, packet)) = again {
                drop(late.spawn(node, packet));
            }
        }
        Ok(())
    });
    while let Some(task) = tasks.join_next().await {
        task.expect("task panicked")?;
    }
    world.faulty.store(false, SeqCst);
    world.drain().await;
    for lane in 0..KEYS {
        chain.recover(&key(lane)).await?;
        let seen = chain.read_versioned(NodeId(2), &key(lane)).await?;
        let floor = acknowledged.lock().unwrap()[usize::from(lane)];
        assert!(seen.version.get() >= floor);
    }
    world.drain().await;
    // The middle may have lost a commit that no later write brought back.
    // Reads go to the tail then, but a scrub wants it resolved.
    world.restart(1);
    chain.verify().await?;

    let mut images: BTreeMap<(ChunkId, ChunkVer), BTreeSet<Bytes>> = BTreeMap::new();
    for (_, packet) in world.sent.lock().unwrap().iter() {
        if let (.., id, Request::Prepare { image, .. }) = Request::decode(packet)? {
            let bytes = images.entry((id, image.version)).or_default();
            bytes.insert(image.bytes);
        }
    }
    Ok([
        world.confirmed.load(SeqCst),
        world.refused.load(SeqCst),
        images.values().filter(|bytes| bytes.len() > 1).count(),
    ])
}

const LARGE: usize = 100_000;

/// The value in a published image.
fn data(version: u32, bytes: &Bytes) -> Result<Vec<u8>> {
    let image = crate::wire::Image {
        version: ChunkVer(version),
        bytes: bytes.clone(),
    };
    match value::open(&image)?.content {
        Content::Data(data) => Ok(data.into()),
        other => panic!("unexpected content {other:?}"),
    }
}

fn overwrite(old: &[u8], (offset, new): &(usize, Bytes)) -> Vec<u8> {
    let mut data = old.to_vec();
    data.resize(data.len().max(offset + new.len()), 0);
    data[*offset..offset + new.len()].copy_from_slice(new);
    data
}

/// Small writes of large values under the same faults. Returns how many
/// patches were used and refused.
async fn run_patches(seed: u64) -> Result<[usize; 2]> {
    let world = World::new(1000 + seed)?;
    let peers = (0..3).map(NodeId).collect();
    let chain = Chain::new(CHAIN, EPOCH, peers, Link(Arc::clone(&world), NodeId(9)))?;
    let chain = Arc::new(chain.with_forwarding());
    world.faulty.store(false, SeqCst);
    let request = |writer: u16, sequence| RequestId {
        client: ClientId(u128::from(writer)),
        channel: ChannelId(writer),
        sequence: ChannelSeqNum(sequence),
    };
    let first = Mutation::Put(vec![b'.'; LARGE].into());
    for key in (0..KEYS).map(key) {
        let flags = FeatureFlags::DEFAULT;
        let write = chain.update(&key, request(9, 1), first.clone(), flags);
        write.await?;
    }
    world.faulty.store(true, SeqCst);
    let writes = Arc::new(Mutex::new(vec![Vec::new(); usize::from(KEYS)]));
    let mut tasks = tokio::task::JoinSet::new();
    for writer in 0..3u16 {
        let (world, chain) = (Arc::clone(&world), Arc::clone(&chain));
        let writes = Arc::clone(&writes);
        tasks.spawn(async move {
            for sequence in 1..=10 {
                let lane = world.below(usize::from(KEYS));
                let id = key(lane as u8);
                // Often in the same block, and sometimes at the end.
                let offset = match world.below(4) {
                    0 => LARGE,
                    1 => world.below(LARGE),
                    _ => 20_000 + world.below(100),
                };
                let text = format!("<{writer}/{sequence}>").repeat(1 + world.below(300));
                let write = (offset, Bytes::from(text));
                writes.lock().unwrap()[lane].push(write.clone());
                for _ in 0..world.below(4) + 1 {
                    let op = Mutation::Write {
                        offset: offset as u32,
                        data: write.1.clone(),
                    };
                    let flags = FeatureFlags::DEFAULT;
                    let result = chain.update(&id, request(writer, sequence), op, flags);
                    let Ok(version) = result.await else {
                        continue;
                    };
                    let version = version.get();
                    let bytes = world.published.lock().unwrap()[&(id.clone(), version)].clone();
                    let now = data(version, &bytes)?;
                    assert_eq!(now[offset..offset + write.1.len()], write.1);
                    break;
                }
            }
            Ok::<_, ThreeFsError>(())
        });
    }
    let late = Arc::clone(&world);
    tasks.spawn(async move {
        for _ in 0..60 {
            for _ in 0..late.below(40) {
                yield_now().await;
            }
            let again = {
                let sent = late.sent.lock().unwrap();
                (!sent.is_empty()).then(|| sent[late.below(sent.len())].clone())
            };
            if let Some((node, packet)) = again {
                drop(late.spawn(node, packet));
            }
        }
        Ok(())
    });
    while let Some(task) = tasks.join_next().await {
        task.expect("task panicked")?;
    }
    world.faulty.store(false, SeqCst);
    world.drain().await;
    for key in (0..KEYS).map(key) {
        chain.recover(&key).await?;
    }
    world.drain().await;
    world.restart(1);
    chain.verify().await?;
    // Each version is the one before with exactly one of the writes.
    let published = world.published.lock().unwrap();
    for (lane, writes) in writes.lock().unwrap().iter().enumerate() {
        let images = published
            .iter()
            .filter(|((id, _), _)| *id == key(lane as u8));
        let images: Vec<_> = images.map(|((_, v), bytes)| (*v, bytes)).collect();
        let mut used = BTreeSet::new();
        for pair in images.windows(2) {
            assert_eq!(pair[0].0 + 1, pair[1].0, "a version is missing");
            let (old, new) = (data(pair[0].0, pair[0].1)?, data(pair[1].0, pair[1].1)?);
            let mut fits = (0..writes.len()).filter(|n| !used.contains(n));
            let write = fits.find(|&n| overwrite(&old, &writes[n]) == new);
            used.insert(write.expect("no write explains this version"));
        }
    }
    Ok([world.patched.load(SeqCst), world.unpatched.load(SeqCst)])
}

#[tokio::test]
async fn no_schedule_makes_a_patch_change_anything_but_its_base() -> Result<()> {
    let seeds: u64 = std::env::var("THREEFS_CHAOS_RUNS").map_or(15, |n| n.parse().unwrap());
    let mut total = [0; 2];
    for seed in 0..seeds {
        println!("seed {seed}");
        for (sum, n) in total.iter_mut().zip(run_patches(seed).await?) {
            *sum += n;
        }
    }
    println!("patched, unpatched: {total:?}");
    assert!(total[0] as u64 > 5 * seeds && total[1] > 0, "{total:?}");
    Ok(())
}

/// Falling back hides any mistake on the fast path, so look at the messages.
#[tokio::test]
async fn an_idle_head_sends_each_image_once_and_a_busy_one_in_turn() -> Result<()> {
    let world = World::new(u64::MAX)?;
    world.faulty.store(false, SeqCst);
    let peers = (0..3).map(NodeId).collect();
    let chain = Chain::new(CHAIN, EPOCH, peers, Link(Arc::clone(&world), NodeId(9)))?;
    let chain = chain.with_forwarding();
    for (busy, forwarded) in [(0, 0), (super::MAX_AHEAD - 1, 0), (super::MAX_AHEAD, 1)] {
        let _others: Vec<_> = (0..busy).map(|_| world.load.enter()).collect();
        world.sent.lock().unwrap().clear();
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(busy as u64 + 1),
        };
        let write = Mutation::Put("data".into());
        let flags = FeatureFlags::DEFAULT;
        chain.update(&key(0), request, write, flags).await?;
        let (mut early, mut whole) = (0, 0);
        for (node, packet) in world.sent.lock().unwrap().iter() {
            match Request::decode(packet)?.3 {
                Request::Prepare { .. } | Request::Confirm { .. } => early += 1,
                Request::Forward(_) | Request::Publish(_) if *node > 0 => whole += 1,
                _ => {}
            }
        }
        assert_eq!((early, whole), (4 * (1 - forwarded), 2 * forwarded));
    }
    assert_eq!(world.refused.load(SeqCst), 0);
    assert_eq!(chain.verify().await?, 1);
    Ok(())
}

#[tokio::test]
async fn no_schedule_of_lost_late_and_repeated_messages_breaks_the_order_of_stages() -> Result<()> {
    let seeds: u64 = std::env::var("THREEFS_CHAOS_RUNS").map_or(40, |n| n.parse().unwrap());
    let mut total = [0; 3];
    for seed in 0..seeds {
        // Shown if an assertion fails.
        println!("seed {seed}");
        for (sum, n) in total.iter_mut().zip(run(seed).await?) {
            *sum += n;
        }
    }
    println!("confirmed, refused, replaced: {total:?}");
    // The schedules cover what they are meant to cover.
    assert!(total.iter().all(|&n| 4 * n as u64 >= seeds), "{total:?}");
    Ok(())
}
