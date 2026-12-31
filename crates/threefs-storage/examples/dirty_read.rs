//! Run with cargo run --release --locked -p threefs-storage --example dirty_read
//! Single-client wall time includes framing, simulation and replica work.
//! Payload counts exclude headers, requests, setup, warmup and recovery.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_net::{SimConfig, SimNetwork, SimTransport};
use threefs_storage::{Chain, Mutation, Replica, RequestId};

const CLIENT: NodeId = NodeId(4);
const HEAD: NodeId = NodeId(1);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [HEAD, NodeId(2), TAIL];
const CHAIN: ChainId = ChainId(1);
const EPOCH: ChainVersion = ChainVersion(1);

#[derive(Default)]
struct Replies {
    count: AtomicUsize,
    payload: AtomicUsize,
}

impl Replies {
    fn take(&self) -> (usize, usize) {
        (
            self.count.swap(0, Ordering::Relaxed),
            self.payload.swap(0, Ordering::Relaxed),
        )
    }
}

async fn measure(
    chain: &Chain<SimTransport>,
    replies: &[Replies; 3],
    id: &ChunkId,
    expected: &Bytes,
    dirty: bool,
    reads: usize,
) -> Result<()> {
    for _ in 0..16 {
        assert_eq!(chain.read(HEAD, id).await?.as_ref(), Some(expected));
    }
    for counter in replies {
        counter.take();
    }
    let mut elapsed = Duration::ZERO;
    for _ in 0..reads {
        let start = Instant::now();
        let actual = chain.read(HEAD, id).await?;
        elapsed += start.elapsed();
        // Validate every byte outside the timed interval.
        assert_eq!(actual.as_ref(), Some(expected));
    }
    let [(head, head_bytes), middle, (tail, tail_bytes)] = replies.each_ref().map(Replies::take);
    assert_eq!(head, reads);
    assert_eq!(middle, (0, 0));
    assert_eq!(tail, if dirty { reads } else { 0 });
    let state = if dirty { "dirty" } else { "clean" };
    println!(
        "{},{state},{reads},{},{},{},{},{}",
        expected.len(),
        (head + tail) / reads,
        head_bytes / reads,
        tail_bytes / reads,
        (head_bytes + tail_bytes) / reads,
        elapsed.as_nanos() / reads as u128
    );
    Ok(())
}

async fn run(root: &Path, size: usize, reads: usize) -> Result<()> {
    let network = SimNetwork::new(
        42,
        SimConfig {
            trace_capacity: 0,
            ..SimConfig::default()
        },
    )?;
    let client = network.bind(CLIENT, |_| Err(ThreeFsError::unimplemented("client")))?;
    let chain = Chain::new(CHAIN, EPOCH, PEERS.to_vec(), client)?;
    let counters = Arc::<[Replies; 3]>::default();
    let mut disks = Vec::new();
    for (index, node) in PEERS.into_iter().enumerate() {
        let engine = Arc::new(ChunkEngine::open_with_config(
            &root.join(node.get().to_string()),
            EngineConfig {
                max_chunk: 1 << 20,
                regions: 17,
            },
        )?);
        let replica = Replica::new(engine.clone(), CHAIN, EPOCH, node == TAIL);
        disks.push(engine);
        let counters = counters.clone();
        network.bind(node, move |request| {
            let reply = replica.handle(request)?;
            counters[index].count.fetch_add(1, Ordering::Relaxed);
            counters[index]
                .payload
                .fetch_add(reply.payload.bytes().len(), Ordering::Relaxed);
            Ok(reply)
        })?;
    }

    let id = ChunkId::new(b"subject");
    let old = Bytes::from(vec![0x35; size]);
    let new = Bytes::from(vec![0xb7; size]);
    let write = |sequence, data| {
        let request = RequestId {
            client: ClientId(7),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(sequence),
        };
        chain.update(
            &id,
            request,
            Mutation::Write { offset: 0, data },
            FeatureFlags::DEFAULT,
        )
    };
    assert_eq!(write(1, old.clone()).await?, ChunkVer(1));
    measure(&chain, &counters, &id, &old, false, reads).await?;

    // A request-side partition strands v2 before the tail can publish it.
    network.partition(CLIENT, TAIL);
    assert_eq!(
        write(2, new.clone()).await.unwrap_err().code(),
        StatusCode::TimedOut
    );
    network.heal(CLIENT, TAIL);
    for (node, disk) in PEERS.into_iter().zip(&disks) {
        assert_eq!(disk.get(&id)?.meta().version, ChunkVer(1));
        let pending = disk.pending(&id).map(|chunk| chunk.meta().version);
        assert_eq!(pending, (node != TAIL).then_some(ChunkVer(2)));
    }
    measure(&chain, &counters, &id, &old, true, reads).await?;
    chain.recover(&id).await?;
    assert_eq!(chain.verify().await?, 1);
    assert_eq!(chain.read(HEAD, &id).await?, Some(new));
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts");
    fs::create_dir_all(&artifacts)?;
    println!(
        "size,state,reads,rpcs_per_read,head_payload_B_per_read,tail_payload_B_per_read,response_payload_B_per_read,wall_ns_per_read"
    );
    for (size, reads) in [(4096, 2048), (524288, 128)] {
        let root = artifacts.join(format!("dirty-read-{}-{size}", std::process::id()));
        fs::create_dir(&root)?;
        let result = run(&root, size, reads).await;
        fs::remove_dir_all(&root)?;
        result?;
    }
    Ok(())
}
