//! cargo run --release --locked -p threefs-storage --example access_log
//! What it costs a storage server to remember when chunks were last read.
//! Versioned reads over TCP from one server, with and without the flag that
//! keeps them out of the record. Rounds alternate, and each one starts with
//! the other kind than the round before. Prints one row per round.

#[path = "../tests/cluster/mod.rs"]
mod cluster;

use std::time::Instant;

use cluster::{Cluster, call, tag};
use threefs_core::{ChunkId, NodeId, Result};
use threefs_net::{TcpTransport, Transport};
use threefs_proto::services::{ChunkRange, ReadVersions, RpcRequest, WriteChunk};

const KEYS: usize = 64;
const ROUNDS: usize = 40;
const CALLS: usize = 4000;

#[tokio::main]
async fn main() -> Result<()> {
    let c = Cluster::new("access-log-bench", 1).await?;
    let address = c.servers[&1].addresses().0;
    for key in 0..KEYS {
        let request = WriteChunk {
            at: c.at(),
            chunk: ChunkId::new((key as u32).to_be_bytes()),
            tag: tag(1, key as u64 + 1),
            flags: 0,
            offset: 0,
            data: vec![key as u8; 2048].into(),
        };
        call(address, &request).await?;
    }
    println!("clients,ranges,keys,round,recorded,ns_per_call");
    // One hot chunk, then batches over all chunks.
    for (clients, ranges, keys) in [(1, 1, 1), (16, 1, 1), (16, 1, KEYS), (16, 32, KEYS)] {
        for round in 0..=ROUNDS {
            for turn in 0..2 {
                let recorded = (round + turn) % 2 == 0;
                let flags = if recorded {
                    0
                } else {
                    ReadVersions::BACKGROUND
                };
                let mut tasks = tokio::task::JoinSet::new();
                let mut links = Vec::new();
                for _ in 0..clients {
                    links.push(TcpTransport::connect(NodeId(99), NodeId(0), address).await?);
                }
                let calls = CALLS / ranges.min(8);
                let start = Instant::now();
                for (client, link) in links.into_iter().enumerate() {
                    let at = c.at();
                    tasks.spawn(async move {
                        for n in 0..calls / clients {
                            let range = |i: usize| ChunkRange {
                                chunk: ChunkId::new(
                                    (((client + n + i) % keys) as u32).to_be_bytes(),
                                ),
                                offset: 0,
                                len: 2048,
                            };
                            let request = ReadVersions {
                                at: at.clone(),
                                flags,
                                ranges: (0..ranges).map(range).collect(),
                            };
                            let reply = link.call(NodeId(0), request.encode_request(5)?).await?;
                            let reply = ReadVersions::decode_response(5, &reply)?;
                            assert_eq!(reply.values.len(), ranges);
                        }
                        Ok::<_, threefs_core::ThreeFsError>(())
                    });
                }
                while let Some(done) = tasks.join_next().await {
                    done.expect("client task")?;
                }
                let ns = start.elapsed().as_nanos() as usize / (calls / clients * clients);
                if round > 0 {
                    println!("{clients},{ranges},{keys},{round},{recorded},{ns}");
                }
            }
        }
    }
    Ok(())
}
