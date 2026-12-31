//! Batch reads through real replica handlers, checked at the transport boundary.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_net::{Clock, SimConfig, SimNetwork, SimTransport, Transport};
use threefs_proto::MessagePacket;
use threefs_storage::{
    Chain, MAX_BATCH_READS, MAX_KEY, MAX_VALUE, Mutation, ReadRange, Replica, RequestId,
};

const HEAD: NodeId = NodeId(1);
const MIDDLE: NodeId = NodeId(2);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [HEAD, MIDDLE, TAIL];
const CLIENT: NodeId = NodeId(4);

type Traffic = Arc<Mutex<Vec<(NodeId, usize, usize)>>>;

struct Meter {
    inner: SimTransport,
    traffic: Traffic,
}

impl Clock for Meter {
    fn now_micros(&self) -> u64 {
        self.inner.now_micros()
    }
}

impl Transport for Meter {
    fn local_node(&self) -> NodeId {
        self.inner.local_node()
    }

    async fn call(&self, dst: NodeId, packet: MessagePacket) -> Result<MessagePacket> {
        let sent = packet.payload.as_bytes().len();
        let result = self.inner.call(dst, packet).await;
        let received = result.as_ref().map_or(0, |p| p.payload.as_bytes().len());
        self.traffic.lock().unwrap().push((dst, sent, received));
        result
    }
}

struct Root(PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Cluster {
    net: SimNetwork,
    chain: Chain<Meter>,
    traffic: Traffic,
    disks: BTreeMap<NodeId, Arc<ChunkEngine>>,
    _root: Root,
}

impl Cluster {
    fn new(seed: u64) -> Result<Self> {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("batch-{}-{seed}", std::process::id()));
        fs::create_dir(&path)?;
        let root = Root(path);
        let net = SimNetwork::new(
            seed,
            SimConfig {
                jitter_micros: 37,
                reorder_ppm: 300_000,
                ..SimConfig::default()
            },
        )?;
        let mut disks = BTreeMap::new();
        let id = ChainId(9);
        let epoch = ChainVersion(2);
        for node in PEERS {
            let disk = Arc::new(ChunkEngine::open_with_config(
                &root.0.join(node.get().to_string()),
                EngineConfig {
                    max_chunk: 1 << 20,
                    regions: 17,
                },
            )?);
            let replica = Replica::new(Arc::clone(&disk), id, epoch, node == TAIL);
            net.bind(node, move |packet| replica.handle(packet))?;
            disks.insert(node, disk);
        }
        let traffic = Traffic::default();
        let meter = Meter {
            inner: net.bind(CLIENT, |_| Err(ThreeFsError::unimplemented("client")))?,
            traffic: Arc::clone(&traffic),
        };
        let chain = Chain::new(id, epoch, PEERS.to_vec(), meter)?;
        Ok(Self {
            net,
            chain,
            traffic,
            disks,
            _root: root,
        })
    }

    async fn update(&self, key: &[u8], seq: u64, op: Mutation) -> Result<ChunkVer> {
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(seq),
        };
        self.chain
            .update(&ChunkId::new(key), request, op, FeatureFlags::DEFAULT)
            .await
    }

    async fn read(
        &self,
        at: NodeId,
        ranges: &[ReadRange],
        calls: &[NodeId],
    ) -> Result<Vec<Option<Bytes>>> {
        self.traffic.lock().unwrap().clear();
        let result = self.chain.read_batch(at, ranges).await;
        let trace = self.traffic.lock().unwrap();
        let observed: Vec<_> = trace.iter().map(|entry| entry.0).collect();
        assert_eq!(observed, calls, "unexpected RPCs: {trace:?}");
        result
    }
}

fn range(key: &[u8], offset: u32, len: u32) -> ReadRange {
    ReadRange {
        id: ChunkId::new(key),
        offset,
        len,
    }
}

fn write(data: &'static [u8]) -> Mutation {
    Mutation::Write {
        offset: 0,
        data: Bytes::from_static(data),
    }
}

async fn mixed(seed: u64) -> Result<()> {
    let c = Cluster::new(seed)?;
    c.update(b"clean", 1, write(b"ready")).await?;
    c.update(b"overwrite", 1, write(b"old")).await?;
    c.update(b"delete", 1, write(b"alive")).await?;
    c.update(b"before", 1, write(b"prior")).await?;

    // Drop replies only. The tail published all three writes.
    c.net.partition(TAIL, CLIENT);
    for (key, seq, op) in [
        (b"\0\xff".as_slice(), 1, write(b"abcdef")),
        (b"overwrite", 2, write(b"new")),
        (b"delete", 2, Mutation::Remove),
    ] {
        assert_eq!(
            c.update(key, seq, op).await.unwrap_err().code(),
            StatusCode::TimedOut
        );
    }
    c.net.heal(TAIL, CLIENT);

    // Drop requests instead. Both predecessors staged, the tail saw neither.
    c.net.partition(CLIENT, TAIL);
    for (key, seq) in [(b"fresh".as_slice(), 1), (b"before", 2)] {
        assert_eq!(
            c.update(key, seq, write(b"later"))
                .await
                .unwrap_err()
                .code(),
            StatusCode::TimedOut
        );
    }
    let some = |bytes| Some(Bytes::from_static(bytes));
    let mut cases = [
        (range(b"\0\xff", 3, 5), some(b"def")),
        (range(b"clean", 2, 1), some(b"a")),
        (range(b"before", 0, 5), some(b"prior")),
        (range(b"fresh", 0, 1), None),
        (range(b"\0\xff", 0, 4), some(b"abcd")),
        (range(b"overwrite", 2, 1), some(b"w")),
        (range(b"delete", 0, 1), None),
        (range(b"missing", 0, 1), None),
        (range(b"\0\xff", 3, 5), some(b"def")),
        (range(b"\0\xff", 7, 2), some(b"")),
        (range(b"overwrite", 0, 1), some(b"n")),
        (range(b"clean", 5, 1), some(b"")),
    ];
    let n = cases.len();
    cases.rotate_left(c.net.draw() as usize % n);
    let (ranges, expected): (Vec<_>, Vec<_>) = cases.into_iter().unzip();
    let clean = [range(b"clean", 0, 8), range(b"missing", 0, 1)];
    assert_eq!(c.read(HEAD, &clean, &[HEAD]).await?, [some(b"ready"), None]);
    assert_eq!(
        c.read(HEAD, &ranges, &[HEAD, TAIL])
            .await
            .unwrap_err()
            .code(),
        StatusCode::TimedOut
    );
    c.net.heal(CLIENT, TAIL);
    // Compare both frame lengths against a direct read of only dirty keys.
    let dirty: Vec<_> = ranges
        .iter()
        .filter(|r| !clean.iter().any(|local| local.id == r.id))
        .cloned()
        .collect();
    c.read(TAIL, &dirty, &[TAIL]).await?;
    let redirected = c.traffic.lock().unwrap()[0];
    for at in [HEAD, MIDDLE] {
        assert_eq!(
            c.read(at, &ranges, &[at, TAIL]).await?,
            expected,
            "seed={seed}"
        );
        assert_eq!(c.traffic.lock().unwrap()[1], redirected, "seed={seed}");
    }
    assert_eq!(c.read(TAIL, &ranges, &[TAIL]).await?, expected);

    // Reads must leave the pending decisions intact. Recover only the already
    // published writes and check they are now local, even the tombstone.
    let published = [
        range(b"\0\xff", 1, 2),
        range(b"delete", 0, 2),
        range(b"overwrite", 0, 3),
    ];
    for r in &published {
        for at in [HEAD, MIDDLE] {
            assert!(c.disks[&at].pending(&r.id).is_some());
        }
        c.chain.recover(&r.id).await?;
    }
    assert_eq!(
        c.read(MIDDLE, &published, &[MIDDLE]).await?,
        [some(b"bc"), None, some(b"new")]
    );
    Ok(())
}

#[tokio::test]
async fn both_sides_of_publication_share_a_single_tail_lookup() {
    for seed in [0, 17, 0x3f5, u64::MAX] {
        mixed(seed)
            .await
            .unwrap_or_else(|e| panic!("seed={seed} {e}"));
    }
}

#[tokio::test]
async fn admission_precedes_traffic_and_counts_duplicates_before_merging() -> Result<()> {
    let c = Cluster::new(40)?;
    let max = MAX_VALUE as u32;
    let one = range(b"k", 0, 1);
    for bad in [
        vec![],
        vec![one.clone(); MAX_BATCH_READS + 1],
        vec![one.clone(), range(b"", 0, 1)],
        vec![range(&[0; MAX_KEY + 1], 0, 1)],
        vec![one.clone(), range(b"k", 0, 0)],
        vec![range(b"k", max + 1, 1)],
        vec![range(b"k", 1, u32::MAX)],
        vec![range(b"k", 0, max), one.clone()],
    ] {
        assert_eq!(
            c.read(HEAD, &bad, &[]).await.unwrap_err().code(),
            StatusCode::InvalidArgument
        );
    }
    assert_eq!(
        c.read(CLIENT, &[one], &[]).await.unwrap_err().code(),
        StatusCode::InvalidArgument
    );
    let boundary = [range(&[0; MAX_KEY], max, max)];
    assert_eq!(c.read(TAIL, &boundary, &[TAIL]).await?, [None]);

    // A large value should cost only the union of the requested bytes, even
    // for many duplicates. Compare frames without coupling to the wire format.
    c.update(b"k", 1, write(b"abcd")).await?;
    c.update(b"k", 2, Mutation::Extend(max)).await?;
    let union = [range(b"k", 0, 4), range(b"k", max, 1)];
    assert_eq!(
        c.read(HEAD, &union, &[HEAD]).await?,
        [Some(Bytes::from_static(b"abcd")), Some(Bytes::new())]
    );
    let baseline = c.traffic.lock().unwrap().clone();
    assert!(baseline[0].2 < 1024, "unexpected reply size: {baseline:?}");
    let mut ranges = vec![range(b"k", 1, 2); MAX_BATCH_READS];
    ranges[0] = range(b"k", 0, 2);
    ranges[1] = range(b"k", 3, 1);
    ranges[2] = range(b"k", max, 1);
    let mut expected = vec![Some(Bytes::from_static(b"bc")); MAX_BATCH_READS];
    expected[0] = Some(Bytes::from_static(b"ab"));
    expected[1] = Some(Bytes::from_static(b"d"));
    expected[2] = Some(Bytes::new());
    assert_eq!(c.read(HEAD, &ranges, &[HEAD]).await?, expected);
    assert_eq!(*c.traffic.lock().unwrap(), baseline);
    Ok(())
}

#[tokio::test]
async fn stale_tail_cannot_erase_or_resurrect_a_committed_value() -> Result<()> {
    let c = Cluster::new(41)?;
    let tail = &c.disks[&TAIL];
    let ranges = [range(b"k", 0, 1), range(b"other", 0, 1), range(b"k", 3, 1)];
    let id = &ranges[0].id;
    c.update(b"k", 1, write(b"live")).await?;
    let live = tail.get(id)?.read()?;
    c.update(b"k", 2, Mutation::Remove).await?;
    let tombstone = tail.get(id)?.read()?;

    for (seq, stale) in [(3, live), (4, tombstone)] {
        c.net.partition(CLIENT, TAIL);
        assert_eq!(
            c.update(b"k", seq, write(b"next"))
                .await
                .unwrap_err()
                .code(),
            StatusCode::TimedOut
        );
        c.net.heal(CLIENT, TAIL);
        let expected = if seq == 3 {
            vec![None, None, None]
        } else {
            vec![
                Some(Bytes::from_static(b"n")),
                None,
                Some(Bytes::from_static(b"t")),
            ]
        };
        assert_eq!(c.read(MIDDLE, &ranges, &[MIDDLE, TAIL]).await?, expected);

        // Roll the tail back first to absence and then to a valid but older
        // image. Even a tombstone establishes a committed version floor.
        let current = tail.get(id)?.read()?;
        tail.remove(id)?;
        for missing in [true, false] {
            if !missing {
                tail.put(id.clone(), ChunkVer((seq - 2) as u32), &stale)?;
            }
            assert_eq!(
                c.read(MIDDLE, &ranges, &[MIDDLE, TAIL])
                    .await
                    .unwrap_err()
                    .code(),
                StatusCode::ChecksumMismatch
            );
        }
        tail.remove(id)?;
        tail.put(id.clone(), ChunkVer((seq - 1) as u32), &current)?;
        c.chain.recover(id).await?;
    }
    Ok(())
}

#[tokio::test]
async fn disjoint_ranges_observe_one_version_while_the_tail_publishes() -> Result<()> {
    let c = Cluster::new(42)?;
    let ranges = [range(b"k", 6, 2), range(b"k", 0, 2), range(b"k", 3, 2)];
    c.update(b"k", 1, write(b"aaaaaaaa")).await?;
    let original = c.read(HEAD, &ranges, &[HEAD]).await?;
    let mut old = b'a';
    let mut saw_old = false;
    let mut saw_new = false;
    for (seq, new) in (2..).zip(b'b'..=b'q') {
        let op = Mutation::Write {
            offset: 0,
            data: vec![new; 8].into(),
        };
        let mut writer = std::pin::pin!(c.update(b"k", seq, op));
        // Stop on a real staging event, then race publication with a read.
        // The seeded simulator advances one event per poll.
        let at = if c.net.draw() % 2 == 0 { HEAD } else { MIDDLE };
        std::future::poll_fn(|cx| {
            assert!(writer.as_mut().poll(cx).is_pending());
            if c.disks[&at].pending(&ranges[0].id).is_some() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
        let (read, written) = tokio::join!(biased; c.chain.read_batch(HEAD, &ranges), writer);
        assert_eq!(written?, ChunkVer(seq as u32));
        let parts = read?;
        let uniform = |byte| vec![Some(Bytes::from(vec![byte; 2])); ranges.len()];
        if parts == uniform(old) {
            saw_old = true;
        } else {
            assert_eq!(parts, uniform(new), "seq={seq}");
            saw_new = true;
        }
        old = new;
    }
    assert!(
        saw_old && saw_new,
        "seed 42 should exercise both sides of publication"
    );
    assert_eq!(
        original,
        vec![Some(Bytes::from_static(b"aa")); ranges.len()]
    );
    Ok(())
}
