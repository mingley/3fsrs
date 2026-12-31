//! The simulator delivers to synchronous handlers. Re-enter its event
//! loop to complete each successor call, exactly as a nested RPC. No
//! threads or wall clocks participate in scheduling the failure cuts.

use super::{Load, Successor, handle};
use crate::{Chain, Content, Guard, Mutation, Replica, RequestId, wire::Request};
use std::fs;
use std::future::ready;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Waker};
use threefs_chunk::ChunkEngine;
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode,
};
use threefs_net::{SimConfig, SimNetwork, SimTransport};

const CHAIN: ChainId = ChainId(1);
const EPOCH: ChainVersion = ChainVersion(9);
const A: NodeId = NodeId(1);
const B: NodeId = NodeId(2);
const C: NodeId = NodeId(3);
const WRITER: NodeId = NodeId(4);
const READER: NodeId = NodeId(5);

// Each SimCall poll advances the network one event. A hop needs two
// deliveries or one expiry plus any earlier outstanding timeouts. Bound
// the loop so an unexpected dependency on an async executor fails loudly.
fn drive<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..32 {
        if let std::task::Poll::Ready(answer) = future.as_mut().poll(&mut context) {
            return answer;
        }
    }
    panic!("successor did not complete within the simulated event budget");
}

struct Cluster {
    path: PathBuf,
    net: SimNetwork,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        // The successor transports point back to the same virtual network.
        for peer in [A, B, C] {
            let _ = self.net.crash(peer);
        }
        let _ = fs::remove_dir_all(&self.path);
    }
}

async fn run(seed: u64, ahead: bool, replace: fn(&'static str) -> Mutation) -> Result<()> {
    let net = SimNetwork::new(
        seed,
        SimConfig {
            latency_micros: 10,
            jitter_micros: 12,
            reorder_ppm: 300_000,
            timeout_micros: 1_000,
            ..Default::default()
        },
    )?;
    let path = std::env::temp_dir().join(format!("forward-{}-{seed}", std::process::id()));
    fs::create_dir(&path)?;
    let cluster = Cluster {
        path,
        net: net.clone(),
    };
    let mut disks = Vec::new();
    let armed = Arc::new(Mutex::new(None));
    for (node, successor) in [(A, Some(B)), (B, Some(C)), (C, None)] {
        let disk = Arc::new(ChunkEngine::open(
            &cluster.path.join(node.get().to_string()),
        )?);
        let replica = Replica::new(disk.clone(), CHAIN, EPOCH, node == C);
        disks.push(disk);
        let link = Arc::new(OnceLock::<Successor<SimTransport>>::new());
        let next = link.clone();
        let network = net.clone();
        let trigger = armed.clone();
        let transport = net.bind(node, move |msg| {
            let forward = Request::is_forward(&msg);
            let response = drive(handle(next.get(), msg, |p| ready(replica.handle(p))))?;
            if node == A {
                // Drop the writer's outgoing frame after the initial query,
                // or its final reply after the entire reverse commit.
                let mut cut = trigger.lock().unwrap();
                if let Some((from, to)) = *cut
                    && forward == (from == A)
                {
                    network.partition(from, to);
                    *cut = None;
                }
            }
            Ok(response)
        })?;
        if let Some(peer) = successor {
            assert!(
                link.set(Successor {
                    peer,
                    tail: peer == C,
                    early: (ahead && node == A).then(Load::default),
                    transport
                })
                .is_ok()
            );
        }
    }
    let connect = |client| {
        Chain::new(
            CHAIN,
            EPOCH,
            vec![A, B, C],
            net.bind(client, |_| unreachable!())?,
        )
    };
    let writer = connect(WRITER)?.with_forwarding();
    let reader = connect(READER)?;
    // Each edge separates two consecutive transitions of one write.
    // Check the physical intent and publication frontier before any retry.
    let cuts = [
        (WRITER, A, [1, 1, 1], [false, false, false]),
        (A, B, [1, 1, 1], [true, false, false]),
        (B, C, [1, 1, 1], [true, true, false]),
        (C, B, [1, 1, 2], [true, true, false]),
        (B, A, [1, 2, 2], [true, false, false]),
        (A, WRITER, [2, 2, 2], [false, false, false]),
    ];
    for (index, (from, to, committed, pending)) in cuts.into_iter().enumerate() {
        let key = ChunkId::new([index as u8]);
        let write = |sequence, value: &'static str| {
            writer.update_if(
                &key,
                RequestId {
                    client: ClientId(1),
                    channel: ChannelId(1),
                    sequence: ChannelSeqNum(sequence),
                },
                Guard::Version(ChunkVer(sequence as u32 - 1)),
                replace(value),
                FeatureFlags::DEFAULT,
            )
        };
        let content = |value: &'static str| match replace(value) {
            Mutation::Seal(descriptor) => Content::Sealed(descriptor),
            _ => Content::Data(value.into()),
        };
        assert_eq!(write(1, "old").await?, ChunkVer(1));
        if from == WRITER || to == WRITER {
            *armed.lock().unwrap() = Some((from, to));
        } else {
            net.partition(from, to);
        }
        let lost = write(2, "new").await.unwrap_err();
        assert_eq!(lost.code(), StatusCode::TimedOut);
        assert!(armed.lock().unwrap().is_none());
        for (i, peer) in [A, B, C].into_iter().enumerate() {
            let actual = disks[i].get(&key)?.meta().version;
            assert_eq!(actual, ChunkVer(committed[i]));
            assert_eq!(
                disks[i].pending(&key).map(|c| c.meta().version),
                pending[i].then_some(ChunkVer(2))
            );
            let visible = if committed[2] == 2 { "new" } else { "old" };
            let seen = reader.read_versioned(peer, &key).await?;
            assert_eq!(seen.version, ChunkVer(committed[2]));
            assert_eq!(seen.content, content(visible));
        }
        net.heal(from, to);
        assert_eq!(write(2, "new").await?, ChunkVer(2));
        assert_eq!(write(2, "new").await?, ChunkVer(2));
        for peer in [A, B, C] {
            let seen = reader.read_versioned(peer, &key).await?;
            assert_eq!(seen.content, content("new"));
        }
        assert_eq!(write(3, "next").await?, ChunkVer(3));
    }
    assert_eq!(writer.verify().await?, cuts.len());
    Ok(())
}

#[tokio::test]
async fn all_six_directed_cuts_preserve_tail_visibility_and_retry() -> Result<()> {
    for seed in [0, 17, 1013, u64::MAX] {
        for replace in [
            |data: &'static str| Mutation::Write {
                offset: 0,
                data: data.into(),
            },
            |data: &'static str| Mutation::Put(data.into()),
            |data: &'static str| Mutation::Seal(data.into()),
        ] {
            for ahead in [false, true] {
                run(seed, ahead, replace).await?;
            }
        }
    }
    Ok(())
}
