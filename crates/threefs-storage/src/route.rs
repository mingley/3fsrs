//! Local membership journal. The caller holds the root lock throughout and
//! quiesces all three data stores before changing a role. The root record is
//! the decision. A transitional record permits exactly one predecessor on
//! disk. A stable record permits none. Replaying never guesses from a vote.

use std::fs::{self, File};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};

use threefs_core::{ChainVersion, NodeId, Result, StatusCode, ThreeFsError, crc32c};

const ROOT: &str = "chain.route";
const MEMBER: &str = "member.route";
const LOCK_V1: &[u8] = b"3fsrs-local-chain-v1\n";
const LOCK_V2: &[u8] = b"3fsrs-local-chain-v2\n";
const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const MAGIC: &[u8; 8] = b"3FSRTE\0\x01";
const SIZE: usize = 52;
const STABLE: u8 = 0;
const INITIAL: u8 = 1;
const ROTATE: u8 = 2;
// States 3, 4, 5 admit one blank replacement for nodes 1, 2, 3.
const REPLACE: u8 = 3;

/// The durable ordering of the three local disks. The tail is last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalRoute {
    pub epoch: ChainVersion,
    pub peers: [NodeId; 3],
    cluster: [u8; 16],
    // Indexed by physical node number, independent of the serving order.
    generations: [u32; 3],
}

fn mismatch() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::VersionMismatch,
        "wrong cluster, replica, or routing epoch",
    )
}

fn corrupt() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::ChecksumMismatch,
        "invalid local membership record",
    )
}

fn member(root: &Path, node: NodeId) -> PathBuf {
    root.join(node.get().to_string()).join(MEMBER)
}

pub(crate) fn regular(path: &Path) -> Result<Option<u64>> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_file() && meta.nlink() == 1 => Ok(Some(meta.len())),
        Ok(_) => Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "expected an unshared regular membership file",
        )),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn read(path: &Path) -> Result<Option<[u8; SIZE]>> {
    let Some(len) = regular(path)? else {
        return Ok(None);
    };
    if len != SIZE as u64 {
        return Err(corrupt());
    }
    let mut bytes = [0; SIZE];
    File::open(path)?.read_exact(&mut bytes)?;
    if bytes[..8] != *MAGIC || bytes[48..] != crc32c(&bytes[..48]).to_be_bytes() {
        return Err(corrupt());
    }
    Ok(Some(bytes))
}

pub(crate) fn nonce() -> Result<[u8; 16]> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes)
}

// A crash can leave a prefix of the temporary file. Only its rename decides
// the record. The directory sync must finish before touching the next file.
// Use a fresh name so replay never unlinks an unrelated or damaged file.
pub(crate) fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    let token = u128::from_be_bytes(nonce()?);
    let scratch = path.with_extension(format!("route.pending-{token:032x}"));
    let mut temp = File::create_new(&scratch)?;
    temp.write_all(bytes)?;
    temp.sync_all()?;
    #[cfg(test)]
    tests::cut()?;
    fs::rename(&scratch, path)?;
    #[cfg(test)]
    tests::cut()?;
    File::open(path.parent().unwrap())?.sync_all()?;
    #[cfg(test)]
    tests::cut()?;
    Ok(())
}

impl LocalRoute {
    fn initial() -> Result<Self> {
        Ok(Self {
            epoch: ChainVersion(1),
            peers: NODES,
            cluster: nonce()?,
            generations: [1; 3],
        })
    }

    // Root and member records have the same fixed length. Only root (owner
    // zero) may contain a transition. All integers are in network byte order.
    fn record(&self, owner: u8, state: u8) -> [u8; SIZE] {
        let mut out = [0; SIZE];
        out[..8].copy_from_slice(MAGIC);
        out[8..24].copy_from_slice(&self.cluster);
        out[24..28].copy_from_slice(&self.epoch.get().to_be_bytes());
        for (index, generation) in self.generations.iter().enumerate() {
            out[28 + index * 4..32 + index * 4].copy_from_slice(&generation.to_be_bytes());
        }
        out[40..43].copy_from_slice(&self.peers.map(|id| id.get() as u8));
        out[43] = owner;
        out[44] = state;
        let crc = crc32c(&out[..48]);
        out[48..].copy_from_slice(&crc.to_be_bytes());
        out
    }

    fn decode(bytes: [u8; SIZE]) -> Result<(Self, u8)> {
        let word =
            |offset: usize| u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
        let epoch = word(24);
        let generations = [word(28), word(32), word(36)];
        if epoch == 0 || generations.contains(&0) {
            return Err(corrupt());
        }
        let mut peers = NODES;
        peers.rotate_left(((epoch - 1) % 3) as usize);
        let route = Self {
            epoch: ChainVersion(epoch),
            peers,
            cluster: bytes[8..24].try_into().unwrap(),
            generations,
        };
        let state = bytes[44];
        if route.record(0, state) != bytes {
            return Err(corrupt());
        }
        match state {
            STABLE => {}
            INITIAL if epoch == 1 && generations == [1; 3] => {}
            ROTATE if epoch > 1 => {}
            REPLACE..=5
                if generations[usize::from(state - REPLACE)] > 1
                    && u32::from(state - REPLACE) + 1 != peers[2].get() => {}
            _ => return Err(corrupt()),
        }
        Ok((route, state))
    }

    fn decision(root: &Path) -> Result<Option<(Self, u8)>> {
        let lock = root.join("chain.lock");
        if regular(&lock)? != Some(LOCK_V1.len() as u64) {
            return Err(corrupt());
        }
        let format = fs::read(lock)?;
        let decision = read(&root.join(ROOT))?.map(Self::decode).transpose()?;
        match (format.as_slice(), decision) {
            (LOCK_V2, Some(_)) | (LOCK_V1, Some((_, INITIAL))) => Ok(decision),
            (LOCK_V1, None) => {
                // Only an entirely unlabelled v1 cluster may be adopted.
                for node in NODES {
                    if regular(&member(root, node))?.is_some() {
                        return Err(mismatch());
                    }
                }
                Ok(None)
            }
            _ => Err(corrupt()),
        }
    }

    /// Only for validation before initializing any missing repair target.
    pub(crate) fn tail(root: &Path) -> Result<NodeId> {
        Ok(Self::decision(root)?.map_or(NODES[2], |(r, _)| r.peers[2]))
    }

    /// Run under chain.lock and all three engine locks before serving traffic.
    pub(crate) fn load(root: &Path, repair: Option<NodeId>) -> Result<Self> {
        let decision = Self::decision(root)?;
        let (mut route, state) = match decision {
            Some(decision) => decision,
            None => (Self::initial()?, INITIAL),
        };
        if let Some(node) = repair {
            if !route.peers[..2].contains(&node) {
                return Err(ThreeFsError::new(
                    StatusCode::InvalidArgument,
                    "cannot replace the tail",
                ));
            }
            if regular(&root.join(format!("repair-{}", node.get())))? != Some(0) {
                return Err(mismatch());
            }
            if state == STABLE && regular(&member(root, node))?.is_none() {
                let index = node.get() as usize - 1;
                route.generations[index] = route.generations[index]
                    .checked_add(1)
                    .ok_or_else(mismatch)?;
                return route.apply(root, REPLACE + index as u8, true);
            }
        }
        if state >= REPLACE && repair != Some(NodeId(1 + u32::from(state - REPLACE))) {
            return Err(mismatch());
        }
        route.apply(root, state, decision.is_none())
    }

    /// Rotate only after resolving pending writes and verifying all stores.
    /// A failed publication requires reopen before any further operation.
    pub(crate) fn rotate(&self, root: &Path, expected: ChainVersion) -> Result<Self> {
        if self.epoch != expected || Self::decision(root)? != Some((*self, STABLE)) {
            return Err(mismatch());
        }
        let mut next = *self;
        next.epoch = ChainVersion(expected.get().checked_add(1).ok_or_else(mismatch)?);
        next.peers.rotate_left(1);
        next.apply(root, ROTATE, true)
    }

    // Validate the complete predecessor set before the first durable change.
    // A decision left by a crash may have updated an arbitrary prefix of disks.
    fn apply(self, root: &Path, state: u8, begin: bool) -> Result<Self> {
        let mut old = self;
        if state == ROTATE {
            old.epoch = ChainVersion(self.epoch.get() - 1);
            old.peers.rotate_right(1);
        } else if state >= REPLACE {
            old.generations[usize::from(state - REPLACE)] -= 1;
        }
        let mut updates = Vec::new();
        for (index, node) in NODES.into_iter().enumerate() {
            let path = member(root, node);
            let owner = node.get() as u8;
            let desired = self.record(owner, STABLE);
            let actual = read(&path)?;
            if !begin && actual == Some(desired) {
                if state != STABLE {
                    // A previous writer may have died between renaming a
                    // member and syncing its directory. Seal that rename
                    // before publishing a stable decision at the root.
                    File::open(path.parent().unwrap())?.sync_all()?;
                }
                continue;
            }
            if state == STABLE {
                return Err(mismatch());
            }
            let blank = state == REPLACE + index as u8;
            if blank && regular(&path.with_file_name("extents.bin"))? != Some(0) {
                return Err(mismatch());
            }
            let before = (state != INITIAL && !blank).then(|| old.record(owner, STABLE));
            if actual != before {
                return Err(mismatch());
            }
            updates.push((path, desired));
        }
        if state == STABLE {
            return Ok(self);
        }
        let authority = root.join(ROOT);
        if begin {
            publish(&authority, &self.record(0, state))?;
        } else {
            // The decision could have been renamed immediately before death.
            // Seal it before replay depends on it.
            File::open(root)?.sync_all()?;
        }
        if state == INITIAL {
            // A v1 binary ignores role metadata. Fence it in place on the
            // already-locked inode, before any roles can change.
            let lock = File::options().write(true).open(root.join("chain.lock"))?;
            lock.write_all_at(b"2", (LOCK_V2.len() - 2) as u64)?;
            lock.sync_all()?;
            #[cfg(test)]
            tests::cut()?;
        }
        for (path, desired) in updates {
            publish(&path, &desired)?;
        }
        publish(&authority, &self.record(0, STABLE))?;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::os::unix::fs::symlink;
    use std::sync::atomic::{AtomicUsize, Ordering};

    thread_local! {
        static CUT: Cell<u8> = const { Cell::new(0) };
    }

    pub(super) fn cut() -> Result<()> {
        let remaining = CUT.get();
        CUT.set(remaining.saturating_sub(1));
        if remaining == 1 {
            return Err(ThreeFsError::new(
                StatusCode::Internal,
                "interrupted publication",
            ));
        }
        Ok(())
    }

    struct Store(PathBuf);

    impl Store {
        fn new() -> Result<Self> {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let serial = NEXT.fetch_add(1, Ordering::Relaxed);
            let root = std::env::temp_dir().join(format!("route-{}-{serial}", std::process::id()));
            fs::create_dir(&root)?;
            fs::write(root.join("chain.lock"), LOCK_V1)?;
            for node in NODES {
                let dir = root.join(node.get().to_string());
                fs::create_dir(&dir)?;
                File::create_new(dir.join("extents.bin"))?;
            }
            Ok(Self(root))
        }
        fn load(&self) -> Result<LocalRoute> {
            LocalRoute::load(&self.0, None)
        }
    }

    impl Drop for Store {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn interrupted_initialization_and_rotation_replay_exactly_one_decision() -> Result<()> {
        // 5 atomic publications x (temp sync, rename, directory sync),
        // plus one format upgrade for initialization.
        for step in 1..=16 {
            let store = Store::new()?;
            assert_eq!(LocalRoute::tail(&store.0)?, NodeId(3));
            CUT.set(step);
            assert_eq!(store.load().unwrap_err().code(), StatusCode::Internal);
            let initial = store.load()?;
            assert_eq!(initial.epoch, ChainVersion(1));
            assert_eq!(store.load()?, initial);
            assert_eq!(fs::read(store.0.join("chain.lock"))?, LOCK_V2);
        }
        for step in 1..=15 {
            let store = Store::new()?;
            let initial = store.load()?;
            CUT.set(step);
            assert_eq!(
                initial.rotate(&store.0, initial.epoch).unwrap_err().code(),
                StatusCode::Internal
            );
            // A cut after the very first temp sync leaves the old decision.
            let committed = step != 1;
            let current = store.load()?;
            assert_eq!(current.epoch.get(), if committed { 2 } else { 1 });
            assert_eq!(current.peers[2].get(), if committed { 1 } else { 3 });
            assert_eq!(LocalRoute::tail(&store.0)?, current.peers[2]);
            assert_eq!(store.load()?, current);
            if committed {
                assert_eq!(
                    current.rotate(&store.0, initial.epoch).unwrap_err().code(),
                    StatusCode::VersionMismatch
                );
            }
            assert_eq!(
                current.rotate(&store.0, current.epoch)?.epoch.get(),
                current.epoch.get() + 1
            );
        }
        Ok(())
    }

    #[test]
    fn interrupted_replacement_fences_the_original_generation() -> Result<()> {
        for step in 1..=15 {
            let store = Store::new()?;
            let base = store.load()?;
            let rotated = base.rotate(&store.0, base.epoch)?;
            let path = member(&store.0, NodeId(3));
            let old = fs::read(&path)?;
            fs::remove_file(&path)?;
            let repair = || LocalRoute::load(&store.0, Some(NodeId(3)));
            assert!(repair().is_err());
            File::create_new(store.0.join("repair-3"))?;
            CUT.set(step);
            assert_eq!(repair().unwrap_err().code(), StatusCode::Internal);
            let current = repair()?;
            assert_eq!(current.epoch, rotated.epoch);
            assert_eq!(current.generations, [1, 1, 2]);
            assert_eq!(repair()?, current);
            fs::remove_file(store.0.join("repair-3"))?;
            fs::write(&path, &old)?;
            assert_eq!(
                store.load().unwrap_err().code(),
                StatusCode::VersionMismatch
            );
        }
        Ok(())
    }

    #[test]
    fn rejects_truncation_corruption_and_malformed_checksummed_metadata() -> Result<()> {
        let store = Store::new()?;
        let initial = store.load()?;
        let path = store.0.join(ROOT);
        let valid = initial.record(0, STABLE);
        for index in 0..SIZE {
            fs::write(&path, &valid[..index])?;
            assert_eq!(
                store.load().unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
            let mut corrupt = valid;
            corrupt[index] ^= 1;
            fs::write(&path, corrupt)?;
            assert_eq!(
                store.load().unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        for (index, value) in [
            (27, 0),
            (31, 0),
            (40, 3),
            (43, 1),
            (44, ROTATE),
            (44, 255),
            (47, 1),
        ] {
            let mut bad = valid;
            bad[index] = value;
            let crc = crc32c(&bad[..48]);
            bad[48..].copy_from_slice(&crc.to_be_bytes());
            fs::write(&path, bad)?;
            assert_eq!(
                store.load().unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        fs::remove_file(&path)?;
        assert!(store.load().is_err());
        fs::write(store.0.join("chain.lock"), LOCK_V1)?;
        assert!(store.load().is_err());
        Ok(())
    }

    #[test]
    fn rejects_shared_files_and_keeps_failed_preconditions_read_only() -> Result<()> {
        let store = Store::new()?;
        let unrelated = store.0.join("chain.route.pending");
        fs::write(&unrelated, b"keep")?;
        let initial = store.load()?;
        assert_eq!(fs::read(unrelated)?, b"keep");
        let first = member(&store.0, NodeId(1));
        let second = member(&store.0, NodeId(2));
        fs::remove_file(&first)?;
        symlink(&second, &first)?;
        assert!(store.load().is_err());
        fs::remove_file(&first)?;
        fs::hard_link(&second, &first)?;
        assert!(store.load().is_err());
        fs::remove_file(&first)?;
        fs::copy(&second, &first)?;
        assert_eq!(
            initial.rotate(&store.0, initial.epoch).unwrap_err().code(),
            StatusCode::VersionMismatch
        );
        assert_eq!(read(&store.0.join(ROOT))?, Some(initial.record(0, STABLE)));
        Ok(())
    }

    #[test]
    fn epoch_exhaustion_cannot_wrap() -> Result<()> {
        let store = Store::new()?;
        let mut route = store.load()?;
        route.epoch = ChainVersion(u32::MAX);
        route.peers.rotate_right(1);
        fs::write(store.0.join(ROOT), route.record(0, STABLE))?;
        for node in NODES {
            fs::write(
                member(&store.0, node),
                route.record(node.get() as u8, STABLE),
            )?;
        }
        assert_eq!(store.load()?, route);
        assert_eq!(
            route.rotate(&store.0, route.epoch).unwrap_err().code(),
            StatusCode::VersionMismatch
        );
        assert_eq!(store.load()?, route);
        Ok(())
    }
}
