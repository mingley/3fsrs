//! Three durable stores and three TCP endpoints in one process. For a
//! trusted development machine only. Each private socket pair accepts
//! exactly one verified connection before discarding the listener.

use std::fs::{self, File, TryLockError};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{ChainVersion, NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::TcpMesh;
use threefs_proto::services::ChainSpace;

use crate::session::{Disks, Session};
use crate::space::space;
use crate::wire::Stamp;
use crate::{Chain, LocalRoute};

const PEERS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const FORMAT: &[u8] = b"3fsrs-local-chain-v1\n";
const ROUTED_FORMAT: &[u8] = b"3fsrs-local-chain-v2\n";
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
    } else if !matches!(fs::read(&path)?.as_slice(), FORMAT | ROUTED_FORMAT) {
        return Err(invalid("unknown local chain format"));
    }
    for node in &PEERS {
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
    session: Session,
    disks: Disks,
    root: PathBuf,
    route: LocalRoute,
    _guard: Guard,
}

impl LocalChain {
    /// Open a cluster and finish durable pending writes before serving, or
    /// initialize an empty directory. A missing disk requires maintenance.
    pub async fn open(root: &Path) -> Result<Self> {
        Self::start(root, None).await
    }

    pub fn chain(&self) -> &Chain<TcpMesh> {
        &self.session.chain
    }

    /// Room of the fullest replica. All three share one file system, and other
    /// chains there are not taken into account.
    pub fn space(&self) -> Result<ChainSpace> {
        let mut least: Option<ChainSpace> = None;
        for (node, disk) in &self.disks {
            let dir = self.root.join(node.get().to_string());
            let space = space(disk, &dir, self.disks.len())?;
            let free = |space: &ChainSpace| space.slots.saturating_sub(space.used);
            if least
                .as_ref()
                .is_none_or(|least| free(&space) < free(least))
            {
                least = Some(space);
            }
        }
        Ok(least.expect("three replicas"))
    }

    /// Last installed routing order on this local handle.
    pub fn route(&self) -> LocalRoute {
        self.route
    }

    /// Rotate the head to the tail using an expected-epoch compare and swap.
    /// All three disks must be present. Once draining begins, an interrupted
    /// or failed transition requires reopening the chain before serving.
    pub async fn rotate(&mut self, expected: ChainVersion) -> Result<LocalRoute> {
        if self.route.epoch != expected || expected.get() == u32::MAX {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "stale or exhausted rotation epoch",
            ));
        }
        // An exclusive borrow alone cannot drain detached blocking tasks.
        // Permanently retire the old gate, then recover using new, private
        // endpoints in the old order. No client can issue calls through them.
        self.session.retire().await?;
        let recovery = Session::start(&self.disks, self.route).await?;
        replay(&self.disks, self.route, &recovery.chain).await?;
        recovery.chain.verify().await?;
        recovery.retire().await?;
        // The new tail must not find anything pending after a crash.
        for disk in self.disks.values() {
            disk.flush()?;
        }
        // Keep the root lock and all extent locks through the durable
        // decision. If binding the new session fails, reopen from that record.
        self.route = self.route.rotate(&self.root, expected)?;
        self.session = Session::start(&self.disks, self.route).await?;
        Ok(self.route)
    }

    /// Rebuild one non-tail member. Persist the admission barrier until a
    /// full scrub succeeds. The caller cannot issue reads during this step.
    pub async fn resync(root: &Path, node: NodeId) -> Result<usize> {
        if !PEERS.contains(&node) {
            return Err(invalid("expected a non-tail replica"));
        }
        let local = Self::start(root, Some(node)).await?;
        let count = local.chain().resync(node).await?;
        local.chain().verify().await?;
        fs::remove_file(root.join(format!("repair-{}", node.get())))?;
        File::open(root)?.sync_all()?;
        Ok(count)
    }

    async fn start(root: &Path, repair: Option<NodeId>) -> Result<Self> {
        let (guard, fresh) = acquire(root, repair)?;
        if let Some(target) = repair
            && target == LocalRoute::tail(root)?
        {
            return Err(invalid("cannot replace the current tail"));
        }
        for node in PEERS {
            check_disk(
                &root.join(node.get().to_string()),
                fresh || repair == Some(node),
            )?;
        }
        // Open surviving members first. Check for outstanding intents before
        // creating a replacement or marking a complete cluster as offline.
        let mut disks = Disks::new();
        for node in PEERS.into_iter().filter(|node| repair != Some(*node)) {
            let disk = ChunkEngine::open_with_config(&root.join(node.get().to_string()), GEOMETRY)?;
            disks.insert(node, Arc::new(disk));
        }
        if let Some(node) = repair {
            let tail = &disks[&LocalRoute::tail(root)?];
            for disk in disks.values() {
                finish_published(disk, tail)?;
                require_clean(disk)?;
            }
            let dir = root.join(node.get().to_string());
            let marker = root.join(format!("repair-{}", node.get()));
            let missing = !dir.try_exists()? || fs::read_dir(&dir)?.next().is_none();
            if missing && !marker.try_exists()? {
                File::create_new(&marker)?.sync_all()?;
                File::open(root)?.sync_all()?;
            }
            let disk = ChunkEngine::open_with_config(&dir, GEOMETRY)?;
            finish_published(&disk, tail)?;
            require_clean(&disk)?;
            if !marker.try_exists()? {
                File::create_new(&marker)?.sync_all()?;
            }
            disks.insert(node, Arc::new(disk));
        }
        if fresh || repair.is_some() {
            File::open(root)?.sync_all()?;
        }

        let route = LocalRoute::load(root, repair)?;
        for node in &route.peers[..2] {
            finish_published(&disks[node], &disks[&route.peers[2]])?;
        }
        let session = Session::start(&disks, route).await?;
        if repair.is_none() {
            replay(&disks, route, &session.chain).await?;
        }
        Ok(Self {
            session,
            route,
            disks,
            root: root.canonicalize()?,
            _guard: guard,
        })
    }
}

/// Commit pending records that the tail has published. An acknowledged write
/// can be pending after a crash, because its commit was not durable yet. The
/// replicas in front of this one may have moved on since. If the bytes here
/// are damaged, take those of the tail.
fn finish_published(disk: &ChunkEngine, tail: &ChunkEngine) -> Result<()> {
    for entry in disk.handle_uncommitted_chunks(&[]) {
        let Ok(published) = tail.get(&entry.id) else {
            continue;
        };
        if Stamp::of(published.meta()) != Stamp::of(&entry) {
            continue;
        }
        match disk.commit(&entry.id, entry.version) {
            Err(error) if error.code() == StatusCode::ChecksumMismatch => {
                disk.commit_from(&entry.id, entry.version, &published.read()?)?;
            }
            result => drop(result?),
        }
    }
    Ok(())
}

fn require_clean(disk: &ChunkEngine) -> Result<()> {
    if disk.handle_uncommitted_chunks(&[]).is_empty() {
        return Ok(());
    }
    Err(ThreeFsError::new(
        StatusCode::TransactionConflict,
        "recover pending updates before resync",
    ))
}

/// Check the prefix before changing anything. A dirty middle can only be
/// explained by a matching head intent, regardless of numeric node order.
/// At most 4,096 slots exist per store. Only metadata is materialized here.
async fn replay(disks: &Disks, route: LocalRoute, chain: &Chain<TcpMesh>) -> Result<()> {
    let mut intents = std::collections::BTreeMap::new();
    for node in route.peers {
        for entry in disks[&node].handle_uncommitted_chunks(&[]) {
            let signature = Stamp::of(&entry);
            if node == route.peers[0] {
                intents.insert(entry.id, signature);
            } else if node == route.peers[2] || intents.get(&entry.id) != Some(&signature) {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "pending record outside a valid replication prefix",
                ));
            }
        }
    }
    for id in intents.keys() {
        chain.recover(id).await?;
    }
    Ok(())
}
