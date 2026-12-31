//! Small complete histories on one fixed chain. Every unknown mutation
//! outcome is resolved by retry with the original durable request identity.
//! Its interval spans the first invocation through the successful retry.
//! Failed reads return no value. Their transport errors are checked separately.

use std::cell::{Cell, RefCell};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_net::{SimConfig, SimNetwork, SimTransport};
use threefs_storage::{Chain, Mutation, Replica, RequestId};

const HEAD: NodeId = NodeId(1);
const MIDDLE: NodeId = NodeId(2);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [HEAD, MIDDLE, TAIL];
const WRITER: NodeId = NodeId(4);
const READER: NodeId = NodeId(5);
const CHAIN: ChainId = ChainId(1);
const EPOCH: ChainVersion = ChainVersion(1);

#[derive(Debug)]
enum Outcome {
    Read(Option<Bytes>),
    Applied(Mutation, ChunkVer),
    NotFound(Mutation),
}

#[derive(Debug)]
struct Operation {
    start: usize,
    end: usize,
    outcome: Outcome,
}

// The model has no concept of staging, routing, locks, replicas or recovery.
#[derive(Clone, Default)]
struct Model {
    bytes: Option<Vec<u8>>,
    version: u32,
}

impl Model {
    fn apply(&mut self, op: &Mutation) -> bool {
        if self.bytes.is_none()
            && !matches!(
                op,
                Mutation::Write { .. } | Mutation::Put(_) | Mutation::Resize(_)
            )
        {
            return false;
        }
        match op {
            Mutation::Write { offset, data } => {
                let bytes = self.bytes.get_or_insert_default();
                for (i, byte) in data.iter().enumerate() {
                    let pos = *offset as usize + i;
                    if pos >= bytes.len() {
                        bytes.resize(pos + 1, 0);
                    }
                    bytes[pos] = *byte;
                }
            }
            Mutation::Truncate(len) => self.bytes.as_mut().unwrap().resize(*len as usize, 0),
            Mutation::Extend(len) => {
                let bytes = self.bytes.as_mut().unwrap();
                bytes.resize(bytes.len().max(*len as usize), 0);
            }
            Mutation::Remove => self.bytes = None,
            Mutation::Resize(len) => {
                self.bytes.get_or_insert_default().resize(*len as usize, 0);
            }
            Mutation::Put(data) => self.bytes = Some(data.to_vec()),
            Mutation::Seal(_) => unreachable!("these histories read plain data"),
        }
        self.version += 1;
        true
    }
}

// Enumerate legal sequential explanations. A candidate starting after the
// earliest remaining completion has a real-time predecessor and must wait.
fn linearizable(operations: &[Operation]) -> bool {
    fn visit(ops: &[Operation], remaining: u128, state: &Model) -> bool {
        if remaining == 0 {
            return true;
        }
        let cutoff = ops
            .iter()
            .enumerate()
            .filter(|(i, _)| remaining & (1 << i) != 0)
            .map(|(_, op)| op.end)
            .min()
            .unwrap();
        for (i, op) in ops.iter().enumerate() {
            let bit = 1 << i;
            if remaining & bit == 0 || op.start > cutoff {
                continue;
            }
            let mut next = state.clone();
            match &op.outcome {
                Outcome::Read(observed) if observed.as_deref() == state.bytes.as_deref() => {}
                Outcome::Applied(change, version)
                    if version.get() == state.version + 1 && next.apply(change) => {}
                Outcome::NotFound(change) if !next.apply(change) => {}
                _ => continue,
            }
            if visit(ops, remaining ^ bit, &next) {
                return true;
            }
        }
        false
    }
    assert!(operations.len() < 128);
    visit(
        operations,
        (1u128 << operations.len()) - 1,
        &Model::default(),
    )
}

#[test]
fn checker_rejects_committed_then_stale_even_while_the_write_is_pending() {
    let mut ops = [
        Operation {
            start: 0,
            end: 5,
            outcome: Outcome::Applied(
                Mutation::Write {
                    offset: 0,
                    data: Bytes::from_static(b"x"),
                },
                ChunkVer(1),
            ),
        },
        Operation {
            start: 1,
            end: 2,
            outcome: Outcome::Read(Some(Bytes::from_static(b"x"))),
        },
        Operation {
            start: 3,
            end: 4,
            outcome: Outcome::Read(None),
        },
    ];
    assert!(!linearizable(&ops));
    ops[0].end = 6;
    ops[1].end = 5;
    assert!(
        linearizable(&ops),
        "overlapping reads can linearize in reverse order"
    );
}

// Invocation and completion ordinals break ties even within one virtual tick.
#[derive(Default)]
struct History {
    clock: Cell<usize>,
    operations: RefCell<Vec<Operation>>,
}

impl History {
    fn tick(&self) -> usize {
        self.clock.replace(self.clock.get() + 1)
    }

    fn complete(&self, start: usize, outcome: Outcome) {
        self.operations.borrow_mut().push(Operation {
            start,
            end: self.tick(),
            outcome,
        });
    }

    async fn read(&self, cluster: &Cluster, at: NodeId) -> Result<Option<Bytes>> {
        let start = self.tick();
        let observed = cluster.reader.read(at, &cluster.id).await?;
        self.complete(start, Outcome::Read(observed.clone()));
        Ok(observed)
    }
}

#[derive(Debug, Clone, Copy)]
struct Cut {
    node: NodeId,
    version: ChunkVer,
    crash: bool,
}

struct Cluster {
    root: PathBuf,
    network: SimNetwork,
    writer: Chain<SimTransport>,
    reader: Chain<SimTransport>,
    id: ChunkId,
    armed: Arc<Mutex<Option<Cut>>>,
}

impl Cluster {
    fn new(seed: u64) -> Result<Self> {
        let network = SimNetwork::new(
            seed,
            SimConfig {
                latency_micros: 10,
                jitter_micros: 12,
                reorder_ppm: 300_000,
                timeout_micros: 200,
                ..SimConfig::default()
            },
        )?;
        let client = |node| {
            let transport = network.bind(node, |_| Err(ThreeFsError::unimplemented("client")))?;
            Chain::new(CHAIN, EPOCH, PEERS.to_vec(), transport)
        };
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("history-{}-{seed}", std::process::id()));
        fs::create_dir(&root)?;
        let cluster = Self {
            root,
            writer: client(WRITER)?,
            reader: client(READER)?,
            network,
            id: ChunkId::new(b"shared".as_slice()),
            armed: Arc::default(),
        };
        for node in PEERS {
            cluster.open(node, false)?;
        }
        Ok(cluster)
    }

    fn open(&self, node: NodeId, restart: bool) -> Result<()> {
        let disk = Arc::new(ChunkEngine::open_with_config(
            &self.root.join(node.get().to_string()),
            EngineConfig {
                max_chunk: 1 << 20,
                regions: 17,
            },
        )?);
        let replica = Replica::new(disk.clone(), CHAIN, EPOCH, node == TAIL);
        let armed = self.armed.clone();
        let network = self.network.clone();
        let handler = move |msg| {
            let reply = replica.handle(msg)?;
            // Cut after local durable publication but before the transport can
            // acknowledge it. The test uses exactly one key on each disk.
            let mut trigger = armed.lock().unwrap();
            if let Some(cut) = *trigger
                && node == cut.node
                && let Some(entry) = disk.sync_page(&[], None, 1, 1024)?.entries.first()
                && entry.meta.version == cut.version
            {
                assert_eq!(entry.pending, node != TAIL);
                *trigger = None;
                if cut.crash {
                    network.crash(node)?;
                } else {
                    network.partition(node, WRITER);
                }
            }
            Ok(reply)
        };
        if restart {
            self.network.restart(node, handler)?;
        } else {
            self.network.bind(node, handler)?;
        }
        Ok(())
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        // Release network references captured by handlers as well as file locks.
        for node in PEERS {
            let _ = self.network.crash(node);
        }
        fs::remove_dir_all(&self.root).unwrap();
    }
}

fn identity(sequence: u64, channel: u16) -> RequestId {
    RequestId {
        client: ClientId(7),
        channel: ChannelId(channel),
        sequence: ChannelSeqNum(sequence),
    }
}

async fn faulted(
    c: &Cluster,
    h: &History,
    change: Mutation,
    cut: Cut,
    before: &Model,
    after: &Model,
) -> Result<()> {
    let start = h.tick();
    let request = identity(u64::from(cut.version.get()), 1);
    *c.armed.lock().unwrap() = Some(cut);
    let (attempt, concurrent_read) = tokio::join!(biased;
        c.writer.update(&c.id, request, change.clone(), FeatureFlags::DEFAULT),
        h.read(c, TAIL),
    );
    if let Err(error) = concurrent_read {
        assert!(cut.crash && cut.node == TAIL);
        assert_eq!(error.code(), StatusCode::TimedOut);
    }
    assert!(c.armed.lock().unwrap().is_none(), "missed cut {cut:?}");
    assert_eq!(attempt.unwrap_err().code(), StatusCode::TimedOut);
    if cut.crash {
        c.open(cut.node, true)?;
    } else {
        c.network.heal(cut.node, WRITER);
    }

    // No recovery yet. If the tail published, every read must see its new
    // version, even a deletion. A dirty head may never guess on a split link.
    let visible = if cut.node == TAIL { after } else { before };
    assert_eq!(h.read(c, TAIL).await?.as_deref(), visible.bytes.as_deref());
    c.network.partition(READER, TAIL);
    let unreachable = c.reader.read(HEAD, &c.id).await.unwrap_err();
    assert_eq!(unreachable.code(), StatusCode::TimedOut);
    c.network.heal(READER, TAIL);
    for node in [HEAD, MIDDLE] {
        assert_eq!(h.read(c, node).await?.as_deref(), visible.bytes.as_deref());
    }

    // Repairing the head first could publish the new value there and
    // strand a pending middle. Admission also requires a clean head when
    // a timed-out tail write could still be in flight.
    for target in [HEAD, MIDDLE] {
        assert_eq!(
            c.writer.resync(target).await.unwrap_err().code(),
            StatusCode::TransactionConflict
        );
    }
    c.writer.recover(&c.id).await?;
    let ack = c
        .writer
        .update(&c.id, request, change.clone(), FeatureFlags::DEFAULT)
        .await?;
    assert_eq!(ack, cut.version, "retry applied twice");
    h.complete(start, Outcome::Applied(change, ack));
    Ok(())
}

async fn write(c: &Cluster, h: &History, req: RequestId, mutation: Mutation) -> Result<()> {
    let start = h.tick();
    let result = c
        .writer
        .update(&c.id, req, mutation.clone(), FeatureFlags::DEFAULT)
        .await;
    let outcome = match result {
        Ok(ack) => Outcome::Applied(mutation, ack),
        Err(e) if e.code() == StatusCode::NotFound => Outcome::NotFound(mutation),
        Err(e) => return Err(e),
    };
    h.complete(start, outcome);
    Ok(())
}

async fn run(seed: u64) -> Result<()> {
    let c = Cluster::new(seed)?;
    let h = History::default();
    let mut model = Model::default();
    // Randomize the order of crash cuts, while requiring all three in each run.
    let mut victims = PEERS;
    for i in (1..3).rev() {
        victims.swap(i, c.network.draw() as usize % (i + 1));
    }
    for step in 0..10 {
        let change = match step % 5 {
            2 => Mutation::Truncate((c.network.draw() % 12) as u32),
            3 => Mutation::Extend(16 + (c.network.draw() % 8) as u32),
            4 => Mutation::Remove,
            _ => Mutation::Write {
                offset: (c.network.draw() % 8) as u32,
                data: c.network.draw().to_be_bytes().to_vec().into(),
            },
        };
        let before = model.clone();
        assert!(model.apply(&change));
        match step % 5 {
            0 => {
                let at = PEERS[c.network.draw() as usize % 3];
                let req = identity(u64::from(model.version), 1);
                let (update, read) =
                    tokio::join!(biased; write(&c, &h, req, change), h.read(&c, at));
                update?;
                read?;
            }
            n => {
                let node = if n == 4 { TAIL } else { victims[n - 1] };
                let cut = Cut {
                    node,
                    crash: n != 4,
                    version: ChunkVer(model.version),
                };
                faulted(&c, &h, change, cut, &before, &model).await?;
            }
        }
        // All acknowledgements are now durable and clean. Both non-tail
        // replicas must serve locally with the tail unreachable.
        c.network.partition(READER, TAIL);
        for node in [HEAD, MIDDLE] {
            assert_eq!(h.read(&c, node).await?.as_deref(), model.bytes.as_deref());
        }
        c.network.heal(READER, TAIL);
    }

    for (sequence, change) in [(11, Mutation::Truncate(7)), (12, Mutation::Remove)] {
        let start = h.tick();
        let result = c
            .writer
            .update(
                &c.id,
                identity(sequence, 1),
                change.clone(),
                FeatureFlags::DEFAULT,
            )
            .await;
        assert_eq!(result.unwrap_err().code(), StatusCode::NotFound);
        h.complete(start, Outcome::NotFound(change));
    }

    // Two independent channels contend for the same key. The checker derives
    // their serialization from the returned versions and the read observations.
    for sequence in 1..=8 {
        let put = Mutation::Write {
            offset: (c.network.draw() % 8) as u32,
            data: c.network.draw().to_be_bytes().to_vec().into(),
        };
        let competing = match c.network.draw() % 5 {
            0 => Mutation::Remove,
            1 => Mutation::Truncate((c.network.draw() % 16) as u32),
            3 => Mutation::Resize((c.network.draw() % 16) as u32),
            2 => Mutation::Put(vec![sequence as u8; 3].into()),
            _ => Mutation::Write {
                offset: 16,
                data: vec![sequence as u8].into(),
            },
        };
        let (left, right) = if c.network.draw() & 1 == 0 {
            (put, competing)
        } else {
            (competing, put)
        };
        let at = PEERS[c.network.draw() as usize % 3];
        let (a, b, read) = tokio::join!(biased;
            write(&c, &h, identity(sequence, 2), left),
            write(&c, &h, identity(sequence, 3), right),
            h.read(&c, at),
        );
        a?;
        b?;
        read?;
    }
    for node in PEERS {
        h.read(&c, node).await?;
    }
    let ops = h.operations.into_inner();
    assert!(linearizable(&ops), "seed={seed}, history={ops:?}");
    Ok(())
}

#[tokio::test]
async fn three_replica_histories_with_durable_crash_cuts() {
    for seed in [0, 17, 0x3f5, u64::MAX] {
        run(seed)
            .await
            .unwrap_or_else(|error| panic!("seed={seed} {error}"));
    }
}
