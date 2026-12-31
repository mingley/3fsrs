//! Replay the same closed-loop checkpoint and inference workload with shared
//! and separate UIDs. One grant makes completion order equal admission order.
//! A wait counts operations ahead at submission, including the active one.
//! Disk handlers execute synchronously. Virtual time models packet delays
//! only, so these are dispatch bounds for this workload, not latency bounds.

use std::collections::VecDeque;
use std::fs;
use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError, Uid,
};
use threefs_net::{Clock, SimConfig, SimNetwork};
use threefs_storage::{Chain, Dispatcher, Mutation, ReadRange, Replica, RequestId};

const CHECKPOINT: Uid = Uid(1);
const DEPTH: usize = 4;
const BATCHES: usize = 16;
// Even FIFO has four writes outstanding when the last inference batch finishes.
const WRITES: usize = DEPTH * (BATCHES / 2 + 1);
const PAGE: usize = 4096;
const SIZE: usize = 16 * PAGE;
const PEERS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

struct Root(PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// The first poll either takes the slot and delivers one simulated packet,
// or registers a waiter before the next operation is submitted.
fn submit<F: Future>(future: F) -> Pin<Box<F>> {
    let mut job = Box::pin(future);
    assert!(
        job.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    job
}

fn image(version: usize) -> Bytes {
    let mut bytes = vec![version as u8; SIZE];
    bytes[SIZE - PAGE..].fill(!(version as u8));
    bytes.into()
}

async fn replay(inference: Uid) -> Result<()> {
    let path =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("fairness-{}", std::process::id()));
    fs::create_dir(&path)?;
    let root = Root(path);
    let net = SimNetwork::new(
        73,
        SimConfig {
            jitter_micros: 37,
            ..Default::default()
        },
    )?;
    let id = ChainId(1);
    let epoch = ChainVersion(1);
    for node in PEERS {
        let disk = ChunkEngine::open_with_config(
            &root.0.join(node.get().to_string()),
            EngineConfig {
                max_chunk: 1 << 20,
                regions: 17,
            },
        )?;
        let replica = Replica::new(Arc::new(disk), id, epoch, node == PEERS[2]);
        net.bind(node, move |packet| replica.handle(packet))?;
    }
    let client = net.bind(NodeId(4), |_| Err(ThreeFsError::unimplemented("client")))?;
    let chain = Chain::new(id, epoch, PEERS.to_vec(), client)?;
    // One batch costs one quantum. One checkpoint costs eight.
    let queue = Dispatcher::new(&chain, 1, (2 * PAGE) as u32, DEPTH + 1, DEPTH + 1)?;
    let key = ChunkId::new(b"checkpoint");
    let write = |version: usize| {
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(version as u64),
        };
        let op = Mutation::Write {
            offset: 0,
            data: image(version),
        };
        queue.update(CHECKPOINT, &key, request, op, FeatureFlags::DEFAULT)
    };
    let ranges = [SIZE - PAGE, 0].map(|offset| ReadRange {
        id: key.clone(),
        offset: offset as u32,
        len: PAGE as u32,
    });
    let read = || queue.read_batch(inference, PEERS[1], &ranges);
    let mut writes: VecDeque<_> = (1..=DEPTH).map(|v| submit(write(v))).collect();
    let mut reads = VecDeque::from([(0, submit(read())), (0, submit(read()))]);
    let now = net.now_micros();
    let mut extra = pin!(write(WRITES + 1));
    assert!(
        matches!(extra.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(Err(err)) if err.code() == StatusCode::Unavailable)
    );
    assert_eq!(net.now_micros(), now);

    let mut committed = 0;
    let mut waits = Vec::new();
    let mut mixed_writes = 0;
    // Refill each class before polling the next grant. Only the oldest
    // operation in each class can run because each UID preserves FIFO.
    while !writes.is_empty() {
        tokio::select! {
            biased;
            version = &mut writes[0] => {
                drop(writes.pop_front());
                committed += 1;
                assert_eq!(version?, ChunkVer(committed as u32));
                if committed + DEPTH <= WRITES {
                    writes.push_back(submit(write(committed + DEPTH)));
                }
            }
            result = async { (&mut reads[0].1).await }, if !reads.is_empty() => {
                let (submitted, _) = reads.pop_front().unwrap();
                assert_eq!(writes.len(), DEPTH);
                let current = image(committed);
                assert_eq!(result?, [
                    Some(current.slice(SIZE - PAGE..)),
                    Some(current.slice(..PAGE)),
                ]);
                mixed_writes = committed;
                waits.push(committed - submitted);
                if waits.len() + reads.len() < BATCHES {
                    reads.push_back((committed, submit(read())));
                }
            }
        }
    }
    assert_eq!((committed, waits.len()), (WRITES, BATCHES));
    for node in PEERS {
        assert_eq!(chain.read(node, &key).await?, Some(image(WRITES)));
    }
    assert_eq!(chain.verify().await?, 1);

    // Every batch except the first also has exactly one older batch ahead.
    let max_writes = *waits.iter().max().unwrap();
    let max_ops = waits
        .iter()
        .enumerate()
        .map(|(i, n)| n + usize::from(i > 0))
        .max()
        .unwrap();
    let fifo = inference == CHECKPOINT;
    eprintln!(
        "fifo={fifo} writes={committed} batches={BATCHES} writes_by_last_batch={mixed_writes} max_ops_ahead={max_ops} writes_ahead={waits:?}"
    );
    if fifo {
        assert_eq!(waits, [DEPTH; BATCHES]);
        assert_eq!((mixed_writes, max_ops), (32, 5));
    } else {
        // The initially active writer plus one grant per eight reader turns.
        assert_eq!((mixed_writes, max_writes, max_ops), (3, 1, 2));
    }
    Ok(())
}

#[test]
fn inference_batches_wait_behind_at_most_one_checkpoint() -> Result<()> {
    for user in [CHECKPOINT, Uid(2)] {
        let mut replay = pin!(replay(user));
        let mut cx = Context::from_waker(Waker::noop());
        // SimCall advances a delivery per poll. Bound the replay even if
        // a regression strands a grant with no more packets in flight.
        let result = (0..2048).find_map(|_| match replay.as_mut().poll(&mut cx) {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        });
        result.expect("dispatch stalled within the simulation poll budget")?;
    }
    Ok(())
}
