//! Real chunk stores behind real TCP endpoints: one three-replica chain and one
//! single-target chain per fragment, all in this process.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{ChainId, ChainVersion, NodeId, Result, StatusCode, ThreeFsError};
use threefs_ec::{ChainSet, EncodingArgs, Layout};
use threefs_net::{TcpMesh, TcpServer};
use threefs_storage::{Chain, LocalChain, Replica};

pub const SOURCE: ChainId = ChainId(1);
const CLIENT: NodeId = NodeId(1000);

pub struct Disks {
    pub replicated: LocalChain,
    fragments: Vec<(ChainId, Chain<TcpMesh>)>,
    _servers: Vec<TcpServer>,
}

pub fn layout(encoding: EncodingArgs) -> Layout {
    let total = encoding.data_fragments + encoding.parity_fragments;
    Layout::new(encoding, (100..100 + total).map(ChainId).collect()).unwrap()
}

pub fn store_dir(root: &Path, chain: ChainId) -> PathBuf {
    root.join(chain.get().to_string())
}

/// The servers of a dropped cluster let go of their stores a moment later.
async fn open_engine(dir: &Path, config: EngineConfig) -> Result<ChunkEngine> {
    for _ in 0..500 {
        match ChunkEngine::open_with_config(dir, config) {
            Err(error) if error.code() == StatusCode::Unavailable => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            result => return result,
        }
    }
    ChunkEngine::open_with_config(dir, config)
}

impl Disks {
    /// Open or create every store. `max_chunk` is for the fragment chains.
    pub async fn open(root: &Path, layout: &Layout, max_chunk: u32) -> Result<Self> {
        let config = EngineConfig {
            max_chunk,
            regions: 65,
        };
        let (mut fragments, mut servers) = (Vec::new(), Vec::new());
        for &id in &layout.chains {
            let engine = open_engine(&store_dir(root, id), config).await?;
            let (node, epoch) = (NodeId(id.get()), ChainVersion(1));
            let replica = Arc::new(Replica::new(Arc::new(engine), id, epoch, true));
            let (transport, server) = TcpServer::pair(CLIENT, node, move |packet| {
                let replica = replica.clone();
                async move {
                    tokio::task::spawn_blocking(move || replica.handle(packet))
                        .await
                        .map_err(|_| ThreeFsError::new(StatusCode::Internal, "handler panicked"))?
                }
            })
            .await?;
            let mesh = TcpMesh::from_connections([transport])?;
            fragments.push((id, Chain::new(id, epoch, vec![node], mesh)?));
            servers.push(server);
        }
        Ok(Self {
            replicated: LocalChain::open(&root.join("replicated")).await?,
            fragments,
            _servers: servers,
        })
    }

    pub fn chains(&self) -> Result<ChainSet<&Chain<TcpMesh>>> {
        let mut set = ChainSet::default();
        let replicas = [1, 2, 3].map(NodeId).to_vec();
        set.insert(SOURCE, self.replicated.chain(), replicas)?;
        for (id, chain) in &self.fragments {
            set.insert(*id, chain, vec![NodeId(id.get())])?;
        }
        Ok(set)
    }
}
