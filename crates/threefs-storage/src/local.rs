//! Three durable stores and three TCP endpoints in one process. For a
//! trusted development machine only. Each private socket pair accepts
//! exactly one verified connection before discarding the listener.

use std::fs::{self, File, TryLockError};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{ChainId, ChainVersion, NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{TcpMesh, TcpServer};

use crate::{Chain, Replica};

const PEERS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const CHAIN: ChainId = ChainId(1);
const EPOCH: ChainVersion = ChainVersion(1);
const FORMAT: &[u8] = b"3fsrs-local-chain-v1\n";
const GEOMETRY: EngineConfig = EngineConfig {
    slot_size: 1 << 20,
    groups: 16,
};

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

fn regular(path: &Path) -> Result<u64> {
    let meta = path.symlink_metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err(invalid("expected an unshared regular file"));
    }
    Ok(meta.len())
}

struct Guard(File);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

fn acquire(root: &Path, repair: Option<NodeId>) -> Result<(Guard, bool)> {
    if root.as_os_str().is_empty() || root.is_symlink() {
        return Err(invalid("expected a private local chain directory"));
    }
    if repair.is_none() {
        fs::create_dir_all(root)?;
    }
    let fresh = fs::read_dir(root)?.next().is_none();
    let path = root.join("chain.lock");
    let mut lock = if fresh && repair.is_none() {
        File::create_new(&path)?
    } else {
        if !path.try_exists()? || regular(&path)? != FORMAT.len() as u64 {
            return Err(invalid("unrecognized local chain directory"));
        }
        File::options().read(true).write(true).open(&path)?
    };
    lock.try_lock().map_err(|err| match err {
        TryLockError::WouldBlock => {
            ThreeFsError::new(StatusCode::Unavailable, "local chain in use")
        }
        TryLockError::Error(e) => e.into(),
    })?;
    if fresh {
        lock.write_all(FORMAT)?;
        lock.sync_all()?;
    } else if fs::read(&path)? != FORMAT {
        return Err(invalid("unknown local chain format"));
    }
    for node in &PEERS[..2] {
        let marker = root.join(format!("repair-{}", node.get()));
        if marker.try_exists()? && (regular(&marker)? != 0 || Some(*node) != repair) {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                format!("finish resync of replica {}", node.get()),
            ));
        }
    }
    Ok((Guard(lock), fresh))
}

fn check_disk(dir: &Path, create: bool) -> Result<()> {
    if dir.is_symlink() {
        return Err(invalid("replica must be a private directory"));
    }
    if !dir.try_exists()? || fs::read_dir(dir)?.next().is_none() {
        return if create {
            Ok(())
        } else {
            Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "missing replica, restore before serving",
            ))
        };
    }
    if regular(&dir.join("metadata.wal"))? == 0 {
        return Err(invalid("missing replica metadata"));
    }
    regular(&dir.join("extents.bin"))?;
    Ok(())
}

/// A loopback cluster with a single writer coordinator. Do not modify the
/// replica directories outside this API or share them across machines.
pub struct LocalChain {
    chain: Chain<TcpMesh>,
    _servers: Vec<TcpServer>,
    _guard: Guard,
}

impl LocalChain {
    /// Open a cluster and finish durable pending writes before serving, or
    /// initialize an empty directory. A missing disk requires maintenance.
    pub async fn open(root: &Path) -> Result<Self> {
        Self::start(root, None).await
    }

    pub fn chain(&self) -> &Chain<TcpMesh> {
        &self.chain
    }

    /// Rebuild one non-tail member. Persist the admission barrier until a
    /// full scrub succeeds. The caller cannot issue reads during this step.
    pub async fn resync(root: &Path, node: NodeId) -> Result<usize> {
        if !PEERS[..2].contains(&node) {
            return Err(invalid("expected a non-tail replica"));
        }
        let local = Self::start(root, Some(node)).await?;
        let count = local.chain.resync(node).await?;
        local.chain.verify().await?;
        fs::remove_file(root.join(format!("repair-{}", node.get())))?;
        File::open(root)?.sync_all()?;
        Ok(count)
    }

    async fn start(root: &Path, repair: Option<NodeId>) -> Result<Self> {
        let (guard, fresh) = acquire(root, repair)?;
        for node in PEERS {
            check_disk(
                &root.join(node.get().to_string()),
                fresh || repair == Some(node),
            )?;
        }
        // Open surviving members first. Check for outstanding intents before
        // creating a replacement or marking a complete cluster as offline.
        let mut disks = Vec::new();
        for node in PEERS.into_iter().filter(|node| repair != Some(*node)) {
            let disk = ChunkEngine::open_with_config(&root.join(node.get().to_string()), GEOMETRY)?;
            if repair.is_some() && !disk.handle_uncommitted_chunks(&[]).is_empty() {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "recover pending updates before resync",
                ));
            }
            disks.push((node, disk));
        }
        if let Some(node) = repair {
            let dir = root.join(node.get().to_string());
            let marker = root.join(format!("repair-{}", node.get()));
            let missing = !dir.try_exists()? || fs::read_dir(&dir)?.next().is_none();
            if missing && !marker.try_exists()? {
                File::create_new(&marker)?.sync_all()?;
                File::open(root)?.sync_all()?;
            }
            let disk = ChunkEngine::open_with_config(&dir, GEOMETRY)?;
            if !disk.handle_uncommitted_chunks(&[]).is_empty() {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "recover pending updates before resync",
                ));
            }
            if !marker.try_exists()? {
                File::create_new(&marker)?.sync_all()?;
            }
            disks.push((node, disk));
        }
        if fresh || repair.is_some() {
            File::open(root)?.sync_all()?;
        }

        // All three files are locked before discovery. Scan the pending
        // indexes only. At most 4,096 slots exist per local store. A reverse
        // commit may have cleaned the middle already, never the head first.
        let mut intents = std::collections::BTreeMap::new();
        if repair.is_none() {
            for (node, disk) in &disks {
                for entry in disk.handle_uncommitted_chunks(&[]) {
                    let signature = (entry.version, entry.len, entry.checksum);
                    if *node == PEERS[0] {
                        intents.insert(entry.id, signature);
                    } else if *node == PEERS[2] || intents.get(&entry.id) != Some(&signature) {
                        return Err(ThreeFsError::new(
                            StatusCode::TransactionConflict,
                            "pending record outside a valid replication prefix",
                        ));
                    }
                }
            }
        }

        let mut servers = Vec::new();
        let mut endpoints = Vec::new();
        for (node, disk) in disks {
            let replica = Arc::new(Replica::new(Arc::new(disk), CHAIN, EPOCH, node == PEERS[2]));
            let (endpoint, server) = TcpServer::pair(NodeId(4), node, move |packet| {
                let replica = Arc::clone(&replica);
                async move {
                    tokio::task::spawn_blocking(move || replica.handle(packet))
                        .await
                        .map_err(|_| {
                            ThreeFsError::new(StatusCode::Internal, "replica task aborted")
                        })?
                }
            })
            .await?;
            endpoints.push(endpoint);
            servers.push(server);
        }
        let mesh = TcpMesh::from_connections(endpoints)?;
        let chain = Chain::new(CHAIN, EPOCH, PEERS.to_vec(), mesh)?;
        for id in intents.keys() {
            chain.recover(id).await?;
        }
        Ok(Self {
            chain,
            _servers: servers,
            _guard: guard,
        })
    }
}
