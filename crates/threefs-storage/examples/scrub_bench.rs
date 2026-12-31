//! cargo run --release --locked -p threefs-storage --example scrub_bench
//! One caller, three disk-backed replicas, deterministic loss-free transport.
//! Report traffic per complete operation, excluding headers. Wall time includes
//! simulation, framing and disk work. Virtual time models network delays only.

use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, ThreeFsError,
};
use threefs_net::{Clock, SimConfig, SimNetwork};
use threefs_proto::MessagePacket;
use threefs_storage::{Chain, Mutation, Replica, RequestId};

const CHAIN: ChainId = ChainId(1);
const EPOCH: ChainVersion = ChainVersion(1);
const MIDDLE: NodeId = NodeId(2);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [NodeId(1), MIDDLE, TAIL];
const WARMUPS: usize = 2;
const SWEEPS: usize = 5;

#[derive(Debug, Default, Copy, Clone, PartialEq, Eq)]
struct Traffic {
    requests: usize,
    replies: usize,
    request_bytes: usize,
    reply_bytes: usize,
}

impl Traffic {
    fn record(&mut self, packet: &MessagePacket) -> Result<()> {
        let bytes = if packet.payload.is_compressed() {
            packet.encode_parts()?.1.len()
        } else {
            packet.payload.as_bytes().len()
        };
        if packet.header.is_response {
            self.replies += 1;
            self.reply_bytes += bytes;
        } else {
            self.requests += 1;
            self.request_bytes += bytes;
        }
        Ok(())
    }
}

// Each key has distinct reproducible content, including keys on later pages.
fn value(index: usize, size: usize) -> Bytes {
    let mut state = index as u64 + 1;
    let mut bytes = vec![0; size];
    for word in bytes.as_chunks_mut::<8>().0 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *word = state.to_be_bytes();
    }
    bytes.into()
}

async fn run(root: &Path, keys: usize, size: usize) -> Result<()> {
    let net = SimNetwork::new(
        42,
        SimConfig {
            trace_capacity: 0,
            ..SimConfig::default()
        },
    )?;
    let client = net.bind(NodeId(4), |_| Err(ThreeFsError::unimplemented("client")))?;
    let chain = Chain::new(CHAIN, EPOCH, PEERS.to_vec(), client)?;
    let counter = Arc::new(Mutex::new(Traffic::default()));
    let mut disks = Vec::new();
    for node in PEERS {
        let disk = Arc::new(ChunkEngine::open_with_config(
            &root.join(node.get().to_string()),
            EngineConfig {
                max_chunk: 1 << 20,
                regions: 33,
            },
        )?);
        let replica = Replica::new(Arc::clone(&disk), CHAIN, EPOCH, node == TAIL);
        disks.push(disk);
        let counter = Arc::clone(&counter);
        net.bind(node, move |request| {
            counter.lock().unwrap().record(&request)?;
            let reply = replica.handle(request)?;
            counter.lock().unwrap().record(&reply)?;
            Ok(reply)
        })?;
    }

    let key = |index: usize| ChunkId::new((index as u32).to_be_bytes());
    for index in 0..keys {
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(index as u64 + 1),
        };
        let write = Mutation::Write {
            offset: 0,
            data: value(index, size),
        };
        assert_eq!(
            chain
                .update(&key(index), request, write, FeatureFlags::DEFAULT)
                .await?,
            ChunkVer(1)
        );
    }

    let middle = &disks[1];
    let missing = key(keys - 1);
    let canonical = disks[2].get(&missing)?.read()?;
    for (operation, expected) in [("verify", keys), ("resync_clean", 0), ("resync_missing", 1)] {
        let mut elapsed = Duration::ZERO;
        let mut observed = None;
        for iteration in 0..WARMUPS + SWEEPS {
            // Delete the last key from the idle middle before each repair.
            if operation == "resync_missing" {
                middle.remove(&missing)?;
            }
            *counter.lock().unwrap() = Traffic::default();
            let virtual_start = net.now_micros();
            let start = Instant::now();
            let count = if operation == "verify" {
                chain.verify().await?
            } else {
                chain.resync(MIDDLE).await?
            };
            let duration = start.elapsed();
            let virtual_us = net.now_micros() - virtual_start;
            let traffic = *counter.lock().unwrap();
            assert_eq!(count, expected);
            assert!(traffic.requests > 0);
            assert_eq!(traffic.requests, traffic.replies);
            if operation == "resync_missing" {
                // Physical image includes retry metadata and must match exactly.
                let repaired = middle.get(&missing)?;
                assert_eq!(repaired.meta().version, ChunkVer(1));
                assert_eq!(repaired.read()?, canonical);
            }
            if iteration >= WARMUPS {
                elapsed += duration;
                let sample = (traffic, virtual_us);
                assert_eq!(*observed.get_or_insert(sample), sample);
            }
        }
        let (traffic, virtual_us) = observed.unwrap();
        println!(
            "{keys},{size},{operation},{SWEEPS},{},{},{},{},{},{virtual_us},{}",
            traffic.requests,
            traffic.replies,
            traffic.request_bytes,
            traffic.reply_bytes,
            traffic.request_bytes + traffic.reply_bytes,
            elapsed.as_nanos() / SWEEPS as u128
        );
    }

    assert_eq!(chain.verify().await?, keys);
    for index in 0..keys {
        let expected = value(index, size);
        for node in PEERS {
            assert_eq!(
                chain.read(node, &key(index)).await?.as_ref(),
                Some(&expected)
            );
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts");
    fs::create_dir_all(&artifacts)?;
    println!(
        "keys,value_B,operation,sweeps,requests,replies,request_B,reply_B,payload_B,virtual_us,mean_wall_ns"
    );
    for (keys, size) in [(300, 4096), (16, 524288)] {
        let root = artifacts.join(format!("scrub-{}-{size}", std::process::id()));
        fs::create_dir(&root)?;
        let result = run(&root, keys, size).await;
        fs::remove_dir_all(root)?;
        result?;
    }
    Ok(())
}
