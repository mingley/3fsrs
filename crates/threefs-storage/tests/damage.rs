//! Extents that rot on one replica or several, at rest or during a write.

mod cluster;

use std::fs;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use cluster::{Cluster, call, update};
use threefs_chunk::{CHUNKS_PER_GROUP, Chunk, ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_net::{SimNetwork, SimTransport};
use threefs_proto::services::{ChunkChange, ChunkGuard, ChunkSummary, ListChunks};
use threefs_storage::{
    Chain, Content, EntryState, Guard, ListEntry, ListQuery, Mutation, Replica, RequestId,
};

const HEAD: NodeId = NodeId(1);
const MIDDLE: NodeId = NodeId(2);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [HEAD, MIDDLE, TAIL];
const CLIENT: NodeId = NodeId(9);
const CONFIG: EngineConfig = EngineConfig {
    slot_size: 4096,
    groups: 8,
};

/// Flip one stored byte beneath the engine.
fn rot(root: &Path, chunk: &Chunk) {
    let at = chunk.meta().position;
    let slot = u64::from(at.group) * CHUNKS_PER_GROUP as u64 + u64::from(at.slot);
    let offset = slot * u64::from(CONFIG.slot_size) + u64::from(chunk.meta().len) - 1;
    let file = fs::File::options()
        .read(true)
        .write(true)
        .open(root.join("extents.bin"))
        .unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, offset).unwrap();
    byte[0] ^= 0x40;
    file.write_all_at(&byte, offset).unwrap();
}

struct Disks {
    root: PathBuf,
    net: SimNetwork,
    chain: Chain<SimTransport>,
    members: Vec<(Arc<ChunkEngine>, Arc<Replica>)>,
}

impl Drop for Disks {
    fn drop(&mut self) {
        for node in PEERS {
            let _ = self.net.crash(node);
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn key() -> ChunkId {
    ChunkId::new(b"key".as_slice())
}

fn at(version: u32) -> Guard {
    Guard::Version(ChunkVer(version))
}

fn write(data: &'static str) -> Mutation {
    Mutation::Write {
        offset: 0,
        data: data.into(),
    }
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> StatusCode {
    result.unwrap_err().code()
}

impl Disks {
    fn new(name: &str) -> Result<Self> {
        let root = cluster::scratch(&format!("damage-{name}"));
        let net = SimNetwork::new(5, Default::default())?;
        let mut members = Vec::new();
        for node in PEERS {
            let path = root.join(node.get().to_string());
            let engine = Arc::new(ChunkEngine::open_with_config(&path, CONFIG)?);
            let replica = Replica::new(engine.clone(), ChainId(1), ChainVersion(1), node == TAIL);
            let replica = Arc::new(replica);
            members.push((engine, replica.clone()));
            net.bind(node, move |msg| replica.handle(msg))?;
        }
        let client = net.bind(CLIENT, |_| Err(ThreeFsError::unimplemented("client")))?;
        let chain = Chain::new(ChainId(1), ChainVersion(1), PEERS.to_vec(), client)?;
        Ok(Self {
            root,
            net,
            chain,
            members,
        })
    }

    fn restart(&mut self) -> Result<()> {
        for node in PEERS {
            self.net.crash(node)?;
        }
        self.members.clear();
        for node in PEERS {
            let path = self.root.join(node.get().to_string());
            let engine = Arc::new(ChunkEngine::open_with_config(&path, CONFIG)?);
            let replica = Replica::new(engine.clone(), ChainId(1), ChainVersion(1), node == TAIL);
            let replica = Arc::new(replica);
            self.members.push((engine, replica.clone()));
            self.net.restart(node, move |msg| replica.handle(msg))?;
        }
        Ok(())
    }

    /// Damage the image that is committed, or else the staged one.
    fn damage(&self, node: NodeId, committed: bool) {
        let (engine, replica) = &self.members[node.get() as usize - 1];
        let chunk = if committed {
            engine.get(&key()).unwrap()
        } else {
            engine.pending(&key()).unwrap()
        };
        rot(&self.root.join(node.get().to_string()), &chunk);
        replica.clear_cache();
    }

    async fn update(&self, sequence: u64, guard: Guard, op: Mutation) -> Result<ChunkVer> {
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(sequence),
        };
        self.chain
            .update_if(&key(), request, guard, op, FeatureFlags::DEFAULT)
            .await
    }

    /// Lose the message that `op` sends to `node`, or the reply to it.
    async fn interrupt(&self, node: NodeId, reply: bool, sequence: u64, op: Mutation) {
        let (from, to) = if reply {
            (node, CLIENT)
        } else {
            (CLIENT, node)
        };
        self.net.partition(from, to);
        let lost = self.update(sequence, Guard::Any, op).await;
        assert_eq!(code(lost), StatusCode::TimedOut);
        self.net.heal(from, to);
    }

    async fn state(&self, node: NodeId) -> Result<ListEntry> {
        let query = ListQuery {
            prefix: Bytes::new(),
            after: None,
            limit: 9,
            tombstones: true,
            reverse: false,
            peek: None,
        };
        let mut page = self.chain.list(node, &query).await?;
        assert_eq!(page.entries.len(), 1);
        Ok(page.entries.remove(0))
    }

    async fn expect(&self, node: NodeId, version: u32, data: Option<&str>) -> Result<()> {
        let row = self.state(node).await?;
        assert_eq!(row.version, ChunkVer(version), "{node}");
        let read = self.chain.read(node, &key()).await;
        if let Some(data) = data {
            assert_eq!(row.state, EntryState::Live(data.len() as u32), "{node}");
            assert_eq!(read?.unwrap(), data.as_bytes());
        } else {
            assert_eq!(row.state, EntryState::Damaged, "{node}");
            assert_eq!(code(read), StatusCode::ChecksumMismatch);
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_damaged_head_is_replaced_only_under_its_exact_version() -> Result<()> {
    for (n, (op, content)) in [
        (Mutation::Put("new".into()), Content::Data("new".into())),
        (
            Mutation::Seal("stub".into()),
            Content::Sealed("stub".into()),
        ),
        (Mutation::Remove, Content::Absent),
    ]
    .into_iter()
    .enumerate()
    {
        let d = Disks::new(&format!("head{n}"))?;
        assert_eq!(d.update(1, Guard::Any, write("old")).await?, ChunkVer(1));
        let applied = Mutation::Put("current".into());
        d.update(2, at(1), applied.clone()).await?;
        // The copies downstream do not help the head.
        d.damage(HEAD, true);
        for _ in 0..2 {
            d.expect(HEAD, 2, None).await?;
            d.expect(MIDDLE, 2, Some("current")).await?;
            d.expect(TAIL, 2, Some("current")).await?;
        }
        for (guard, op) in [
            (Guard::Any, op.clone()),
            (Guard::Absent, op.clone()),
            (at(1), op.clone()),
            (at(3), op.clone()),
            (at(2), write("covers everything")),
            (at(2), Mutation::Truncate(1)),
            (at(2), Mutation::Extend(1)),
            (at(2), Mutation::Resize(1)),
            // Applied before, but the proof is gone.
            (at(1), applied.clone()),
        ] {
            let sequence = if op == applied { 2 } else { 3 };
            let refused = d.update(sequence, guard, op.clone()).await;
            assert_eq!(
                code(refused),
                StatusCode::ChecksumMismatch,
                "{guard:?} {op:?}"
            );
        }
        assert_eq!(
            code(d.chain.recover(&key()).await),
            StatusCode::ChecksumMismatch
        );
        assert_eq!(code(d.chain.verify().await), StatusCode::ChecksumMismatch);
        d.expect(HEAD, 2, None).await?;

        for _ in 0..2 {
            assert_eq!(d.update(3, at(2), op.clone()).await?, ChunkVer(3));
        }
        // An old guarded request cannot come back, even without its receipt.
        let late = RequestId {
            client: ClientId(2),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(1),
        };
        let late = d
            .chain
            .update_if(&key(), late, at(1), applied, FeatureFlags::DEFAULT)
            .await;
        assert_eq!(code(late), StatusCode::PreconditionFailed);
        for node in PEERS {
            let seen = d.chain.read_versioned(node, &key()).await?;
            assert_eq!((seen.version, seen.content), (ChunkVer(3), content.clone()));
        }
        assert_eq!(d.chain.verify().await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn any_write_replaces_a_damaged_successor_and_keeps_receipts() -> Result<()> {
    for node in [MIDDLE, TAIL] {
        let d = Disks::new(&format!("successor{node}"))?;
        d.update(1, Guard::Any, write("old")).await?;
        d.damage(node, true);
        d.expect(node, 1, None).await?;
        d.expect(HEAD, 1, Some("old")).await?;
        // The head still knows the receipt, so this is no new write.
        assert_eq!(d.update(1, Guard::Any, write("old")).await?, ChunkVer(1));
        d.expect(node, 1, None).await?;
        let extend = Mutation::Write {
            offset: 3,
            data: "er".into(),
        };
        assert_eq!(d.update(2, Guard::Any, extend).await?, ChunkVer(2));
        for node in PEERS {
            d.expect(node, 2, Some("older")).await?;
        }
        assert_eq!(d.chain.verify().await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn an_intact_intent_survives_damage_to_everything_beneath_it() -> Result<()> {
    for recover in [true, false] {
        let d = Disks::new(&format!("dirty{recover}"))?;
        d.update(1, Guard::Any, write("old")).await?;
        d.interrupt(TAIL, false, 2, write("newer")).await;
        for node in PEERS {
            d.damage(node, true);
        }
        // Only the committed version counts, and nobody has its bytes.
        for node in PEERS {
            d.expect(node, 1, None).await?;
        }
        if recover {
            d.chain.recover(&key()).await?;
            for node in PEERS {
                d.expect(node, 2, Some("newer")).await?;
            }
        }
        // Even a partial write applies, because it follows the intent.
        let version = d.update(3, Guard::Any, Mutation::Truncate(3)).await?;
        assert_eq!(version, ChunkVer(3));
        for node in PEERS {
            d.expect(node, 3, Some("new")).await?;
        }
        assert_eq!(d.chain.verify().await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn a_damaged_intent_that_nobody_else_has_blocks_the_key() -> Result<()> {
    let d = Disks::new("intent")?;
    d.update(1, Guard::Any, write("old")).await?;
    d.interrupt(TAIL, false, 2, write("new")).await;
    for node in [HEAD, MIDDLE] {
        d.damage(node, false);
    }
    // Its successors may have the write, so not even a guard can replace it.
    for guard in [Guard::Any, at(1), at(2)] {
        let refused = d.update(3, guard, Mutation::Put("bad".into())).await;
        assert_eq!(code(refused), StatusCode::ChecksumMismatch);
    }
    assert_eq!(
        code(d.chain.recover(&key()).await),
        StatusCode::ChecksumMismatch
    );
    for node in PEERS {
        d.expect(node, 1, Some("old")).await?;
    }
    Ok(())
}

/// After a restart, when the engine has to read the staged bytes back.
#[tokio::test]
async fn a_damaged_intent_is_finished_with_the_bytes_of_another_member() -> Result<()> {
    // Published at the tail, or staged at the middle only.
    for published in [true, false] {
        for also_committed in [true, false] {
            let name = format!("elsewhere{published}{also_committed}");
            let mut d = Disks::new(&name)?;
            d.update(1, Guard::Any, write("old")).await?;
            d.interrupt(TAIL, published, 2, write("new")).await;
            d.damage(HEAD, false);
            if published {
                d.damage(MIDDLE, false);
            }
            if also_committed {
                d.damage(HEAD, true);
            }
            d.restart()?;
            d.chain.recover(&key()).await?;
            for node in PEERS {
                d.expect(node, 2, Some("new")).await?;
            }
            assert_eq!(d.chain.verify().await?, 1);
            assert_eq!(d.update(2, Guard::Any, write("new")).await?, ChunkVer(2));
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_replay_passes_successors_that_lost_their_copy() -> Result<()> {
    // The middle staged the write, or the tail even published it.
    for (cut, reply) in [(TAIL, false), (TAIL, true)] {
        let d = Disks::new(&format!("replay{reply}"))?;
        d.update(1, Guard::Any, write("old")).await?;
        d.interrupt(cut, reply, 2, write("new")).await;
        d.damage(MIDDLE, false);
        if reply {
            d.damage(TAIL, true);
        }
        assert_eq!(d.update(2, Guard::Any, write("new")).await?, ChunkVer(2));
        d.expect(HEAD, 2, Some("new")).await?;
        d.expect(MIDDLE, 2, None).await?;
        d.expect(TAIL, 2, (!reply).then_some("new")).await?;
        // The next write makes every copy good again.
        assert_eq!(d.update(3, Guard::Any, write("end")).await?, ChunkVer(3));
        for node in PEERS {
            d.expect(node, 3, Some("end")).await?;
        }
        assert_eq!(d.chain.verify().await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn bytes_that_are_no_image_count_as_damage() -> Result<()> {
    let d = Disks::new("invalid")?;
    for (engine, _) in &d.members {
        engine.put(key(), ChunkVer(4), b"valid checksum, but no image")?;
    }
    for node in PEERS {
        d.expect(node, 4, None).await?;
    }
    assert_eq!(
        d.update(1, at(4), Mutation::Put("ok".into())).await?,
        ChunkVer(5)
    );
    for node in PEERS {
        d.expect(node, 5, Some("ok")).await?;
    }
    Ok(())
}

/// Stop a server and damage its committed image. Whether it had an intent.
async fn rot_offline(c: &mut Cluster, node: u32) -> Result<bool> {
    c.kill(node);
    // Running I/O may hold the disk for another moment.
    let engine = loop {
        match ChunkEngine::open_with_config(&c.path(node), CONFIG) {
            Err(e) if e.message() == "engine already open" => tokio::task::yield_now().await,
            engine => break engine?,
        }
    };
    rot(&c.path(node), &*engine.get(&key())?);
    Ok(engine.pending(&key()).is_some())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_finds_and_replaces_a_damaged_chunk() -> Result<()> {
    let mut c = Cluster::new("damage-client", 3).await?;
    c.write(1, "key", 1, "old").await?;
    // Makes the commit of the first one durable. A head that finds damage in
    // a write it still has to finish cannot serve.
    c.write(1, "other", 1, "old").await?;
    assert!(!rot_offline(&mut c, 1).await?);
    c.start(1).await?;
    c.settle().await;
    let address = |c: &Cluster, node| c.servers[&node].addresses().0;
    let list = ListChunks {
        at: c.at(),
        prefix: Bytes::new(),
        after: None,
        limit: 9,
        tombstones: false,
        reverse: false,
        peek: None,
    };
    assert_eq!(code(c.read(1, "key").await), StatusCode::ChecksumMismatch);
    assert_eq!(c.read(2, "key").await?.as_deref(), Some("old"));
    let found = call(address(&c, 1), &list).await?.rows.remove(0);
    assert_eq!(found.summary, ChunkSummary::Damaged);
    let intact = call(address(&c, 2), &list).await?.rows.remove(0);
    assert_eq!(intact.summary, ChunkSummary::Data(3));
    let put = || ChunkChange::Put("new".into());
    let version = found.version;
    let guard = ChunkGuard::Version(version);
    let new = update(address(&c, 1), c.at(), "key", 2, guard, put()).await;
    assert_eq!(new?, 2);
    c.check("key", Some("new")).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_scrub_restores_a_damaged_chunk_on_any_replica() -> Result<()> {
    for node in 1..=3 {
        let mut c = Cluster::new(&format!("damage-scrub{node}"), 3).await?;
        for key in ["a", "key", "z"] {
            c.write(1, key, 1, "old").await?;
        }
        rot_offline(&mut c, node).await?;
        c.start(node).await?;
        c.settle().await;
        let server = &c.servers[&node];
        let mut steps = 1;
        while !server.scrub(1).await? {
            steps += 1;
        }
        assert_eq!(steps, 3);
        assert_eq!(
            code(c.read(node, "key").await),
            StatusCode::ChecksumMismatch
        );
        server.check_chunks().await?;
        c.check("key", Some("old")).await;
        let chunks = server.status()[0].chunks;
        assert_eq!((chunks.damaged, chunks.repaired, chunks.open), (1, 1, 0));
        assert_eq!((chunks.scrubbed, chunks.passes), (3, 1));

        // It survives a restart, and nothing is left to repair.
        c.kill(node);
        c.start(node).await?;
        c.settle().await;
        assert!(c.servers[&node].scrub(u64::MAX).await?);
        c.servers[&node].check_chunks().await?;
        assert_eq!(c.servers[&node].status()[0].chunks.damaged, 0);
        c.write(1, "key", 2, "new").await?;
        c.check("key", Some("new")).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_server_scrubs_and_repairs_by_itself() -> Result<()> {
    let mut c = Cluster::new("damage-loop", 3).await?;
    c.write(1, "key", 1, "old").await?;
    c.write(1, "z", 1, "old").await?;
    rot_offline(&mut c, 2).await?;
    let mut config = cluster::config(&c.root, 2, true);
    config.scrub = 1 << 30;
    c.start_with(config).await?;
    let repaired = |c: &Cluster| c.servers[&2].status()[0].chunks.repaired;
    for _ in 0..1000 {
        if repaired(&c) == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(repaired(&c), 1);
    c.settle().await;
    c.check("key", Some("old")).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_read_is_enough_for_a_repair() -> Result<()> {
    let mut c = Cluster::new("damage-read", 3).await?;
    c.write(1, "key", 1, "old").await?;
    c.write(1, "z", 1, "old").await?;
    rot_offline(&mut c, 2).await?;
    c.start(2).await?;
    c.settle().await;
    assert_eq!(code(c.read(2, "key").await), StatusCode::ChecksumMismatch);
    c.servers[&2].check_chunks().await?;
    c.check("key", Some("old")).await;

    // A write that needs the old bytes repairs the head first.
    rot_offline(&mut c, 1).await?;
    c.start(1).await?;
    c.settle().await;
    let head = c.servers[&1].addresses().0;
    let partial = ChunkChange::Write(1, "X".into());
    let version = update(head, c.at(), "key", 2, ChunkGuard::Any, partial).await?;
    assert_eq!(version, 2);
    c.check("key", Some("oXd")).await;
    assert_eq!(c.servers[&1].status()[0].chunks.repaired, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damage_on_either_side_does_not_keep_a_replica_from_catching_up() -> Result<()> {
    for serving in [false, true] {
        let mut c = Cluster::new(&format!("damage-sync{serving}"), 2).await?;
        c.write(1, "key", 1, "old").await?;
        c.write(1, "z", 1, "old").await?;
        rot_offline(&mut c, 2 - u32::from(serving)).await?;
        if serving {
            // The other copy is intact but outdated as a whole.
            c.start(1).await?;
            c.settle().await;
            c.kill(2);
        }
        c.expire().await;
        c.settle().await;
        assert_eq!(c.serving(), [1]);
        c.write(1, "z", 2, "new").await?;
        c.start(2).await?;
        c.settle().await;
        assert_eq!(c.serving(), [1, 2]);
        c.check("key", Some("old")).await;
        c.check("z", Some("new")).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damage_without_another_copy_stays_visible() -> Result<()> {
    let mut c = Cluster::new("damage-lost", 1).await?;
    c.write(1, "key", 1, "old").await?;
    c.write(1, "z", 1, "old").await?;
    rot_offline(&mut c, 1).await?;
    c.start(1).await?;
    c.settle().await;
    for _ in 0..2 {
        assert_eq!(code(c.read(1, "key").await), StatusCode::ChecksumMismatch);
        let failed = c.servers[&1].check_chunks().await;
        assert_eq!(code(failed), StatusCode::ChecksumMismatch);
        let chunks = c.servers[&1].status()[0].chunks;
        assert_eq!((chunks.damaged, chunks.repaired, chunks.open), (1, 0, 1));
    }
    c.check("z", Some("old")).await;
    Ok(())
}

/// The same with networked servers, where a new head has to finish the intent
/// before the chain accepts any write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failover_finishes_writes_on_top_of_damaged_images() -> Result<()> {
    let mut c = Cluster::new("damage-failover", 3).await?;
    c.write(1, "key", 1, "old").await?;
    c.kill(3);
    assert!(c.write(1, "key", 2, "new").await.is_err());
    for node in [1, 2] {
        assert!(rot_offline(&mut c, node).await?, "an intent remains");
    }
    for node in [1, 2] {
        c.start(node).await?;
    }
    c.expire().await;
    c.settle().await;
    assert_eq!(c.serving().len(), 2);
    c.check("key", Some("new")).await;
    c.start(3).await?;
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    c.check("key", Some("new")).await;
    Ok(())
}

/// Every server crashes after a write was acknowledged, so the head and the
/// middle find it pending again. By then it has rotted on some of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acknowledged_writes_come_back_from_the_members_that_kept_them() -> Result<()> {
    for damaged in 1..4 {
        let mut c = Cluster::new(&format!("damage-crash{damaged}"), 3).await?;
        c.write(1, "key", 1, "old").await?;
        c.write(1, "key", 2, "new").await?;
        for node in 1..=3 {
            c.kill(node);
        }
        for node in 1..=2 {
            c.close(node).await;
            let engine = ChunkEngine::open_with_config(&c.path(node), CONFIG)?;
            let staged = engine.pending(&key()).expect("lost commit");
            if damaged & node != 0 {
                rot(&c.path(node), &staged);
            }
        }
        for node in 1..=3 {
            c.start(node).await?;
        }
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("key", Some("new")).await;
        assert_eq!(c.write(1, "key", 2, "new").await?, 2);
        assert_eq!(c.write(1, "key", 3, "end").await?, 3);
        c.check("key", Some("end")).await;
    }
    Ok(())
}

/// The middle lost its commit, and the head's committed copy is damaged. The
/// tail proves which bytes the middle has to commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_revived_write_is_checked_against_any_member_that_published_it() -> Result<()> {
    for keep_middle in [true, false] {
        let mut c = Cluster::new(&format!("damage-published{keep_middle}"), 3).await?;
        c.write(1, "key", 1, "old").await?;
        c.kill(2);
        c.close(2).await;
        let engine = ChunkEngine::open_with_config(&c.path(2), CONFIG)?;
        let staged = engine.pending(&key()).expect("lost commit");
        if !keep_middle {
            rot(&c.path(2), &staged);
        }
        drop((staged, engine));
        // This also makes the head's commit durable.
        assert!(c.write(1, "other", 1, "old").await.is_err());
        rot_offline(&mut c, 1).await?;
        c.start(1).await?;
        c.start(2).await?;
        c.settle().await;
        assert_eq!(code(c.read(1, "key").await), StatusCode::ChecksumMismatch);
        for node in [2, 3] {
            assert_eq!(c.read(node, "key").await?.as_deref(), Some("old"));
        }
    }
    Ok(())
}

/// A disk that lost everything it had staged leaves the chain, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_intent_without_another_copy_keeps_the_head_out() -> Result<()> {
    let mut c = Cluster::new("damage-alone", 3).await?;
    c.write(1, "key", 1, "old").await?;
    c.kill(2);
    c.kill(3);
    assert!(c.write(1, "key", 2, "new").await.is_err());
    c.kill(1);
    c.close(1).await;
    let engine = ChunkEngine::open_with_config(&c.path(1), CONFIG)?;
    rot(&c.path(1), &engine.pending(&key()).expect("an intent"));
    drop(engine);
    for node in 1..=3 {
        c.start(node).await?;
    }
    for _ in 0..20 {
        let _ = c.round().await;
    }
    assert!(!c.servers[&1].status()[0].writes);
    assert_eq!(
        code(c.write(1, "key", 3, "bad").await),
        StatusCode::NotAdmitted
    );
    // Without it, the others go on from what they have.
    c.kill(1);
    c.expire().await;
    c.settle().await;
    c.check("key", Some("old")).await;
    let head = c.serving()[0];
    assert_eq!(c.write(head, "key", 3, "end").await?, 2);
    Ok(())
}

/// Only the middle can read a write that never reached the tail. It must not
/// drop it because the head cannot show the same bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_keeps_the_only_readable_copy_of_the_heads_intent() -> Result<()> {
    let mut c = Cluster::new("damage-middle", 3).await?;
    c.write(1, "key", 1, "old").await?;
    c.kill(3);
    assert!(c.write(1, "key", 2, "new").await.is_err());
    c.kill(1);
    c.kill(2);
    c.close(1).await;
    let engine = ChunkEngine::open_with_config(&c.path(1), CONFIG)?;
    rot(&c.path(1), &engine.pending(&key()).expect("an intent"));
    drop(engine);
    for node in 1..=3 {
        c.start(node).await?;
    }
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    c.check("key", Some("new")).await;
    Ok(())
}
