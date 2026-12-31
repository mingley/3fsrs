//! One authority serializes updates to the election epoch and routing graph.
//! FileStore is a local, single-writer snapshot store. The lease deadline is
//! deliberately absent from the snapshot so restart cannot revive a lease.

use std::fs::{self, File, TryLockError};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use bytes::BufMut;
use threefs_core::{Result, StatusCode, ThreeFsError, crc32c, crc32c_extend};

use crate::DurableState;

/// Bound the serialized authority state and leave room for RPC framing.
pub const MAX_STATE_BYTES: usize = threefs_proto::MAX_PAYLOAD_LEN - 256;
const MAGIC: &[u8; 8] = b"3FSMGT\0\x01";
const HEADER: usize = 16; // magic/version, little-endian JSON length, CRC32C
const SNAPSHOT: &str = "mgmtd.snapshot";
const PENDING: &str = ".mgmtd.pending";
const LOCK: &str = "mgmtd.lock";

/// Exclusive ownership spans load, election, and all subsequent mutations.
/// Implementations must commit both epoch and routing atomically. After a
/// failed save the authority must be reopened before making further changes.
pub trait Store: Send {
    fn load(&self) -> Result<DurableState>;
    fn save(&mut self, state: &DurableState) -> Result<()>;
}

fn corrupt() -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, "invalid management snapshot")
}

fn validate_transition(old: &DurableState, new: &DurableState) -> Result<()> {
    new.validate()?;
    if new.epoch < old.epoch
        || new.routing.version < old.routing.version
        || (new.routing.version == old.routing.version && new.routing != old.routing)
    {
        return Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            "stale or conflicting management revision",
        ));
    }
    Ok(())
}

/// Limit JSON production before allocating the rest of a very large graph.
fn encode(state: &impl serde::Serialize) -> Result<Vec<u8>> {
    let mut bytes = vec![0; HEADER];
    serde_json::to_writer((&mut bytes).limit(MAX_STATE_BYTES).writer(), state)
        .map_err(|error| ThreeFsError::new(StatusCode::InvalidArgument, error.to_string()))?;
    let len = (bytes.len() - HEADER) as u32;
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..12].copy_from_slice(&len.to_le_bytes());
    let crc = crc32c_extend(crc32c(&bytes[..12]), &bytes[HEADER..]);
    bytes[12..16].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

fn read_snapshot(path: &Path) -> Result<DurableState> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    if !(HEADER as u64..=(HEADER + MAX_STATE_BYTES) as u64).contains(&len) {
        return Err(corrupt());
    }
    let mut bytes = vec![0; len as usize];
    file.read_exact(&mut bytes)?;
    let json = &bytes[HEADER..];
    let crc = crc32c_extend(crc32c(&bytes[..12]), json);
    if bytes[8..12] != (json.len() as u32).to_le_bytes() || bytes[12..16] != crc.to_le_bytes() {
        return Err(corrupt());
    }
    if bytes[..8] != MAGIC[..] {
        return Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            "unsupported management snapshot version",
        ));
    }
    let state: DurableState = serde_json::from_slice(json).map_err(|_| corrupt())?;
    state.validate().map_err(|_| corrupt())?;
    Ok(state)
}

/// In-process simulation enforces the same state and size limits as disk.
#[derive(Default, Debug)]
pub struct MemoryStore {
    state: DurableState,
}

impl Store for MemoryStore {
    fn load(&self) -> Result<DurableState> {
        Ok(self.state.clone())
    }

    fn save(&mut self, state: &DurableState) -> Result<()> {
        validate_transition(&self.state, state)?;
        encode(state)?;
        self.state.clone_from(state);
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct Exclusive(File);

impl Exclusive {
    pub(crate) fn acquire(path: &Path) -> Result<Self> {
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => {
                ThreeFsError::new(StatusCode::Unavailable, "authority already open")
            }
            TryLockError::Error(error) => error.into(),
        })?;
        Ok(Self(lock))
    }
}

impl Drop for Exclusive {
    fn drop(&mut self) {
        // A child between fork and exec may hold another reference to this
        // open file description. Release the lock before dropping our fd.
        let _ = self.0.unlock();
    }
}

/// Reserve a private local directory for one authority. The lock lives on a
/// stable inode separate from the snapshot, which is replaced on each commit.
#[derive(Debug)]
pub struct FileStore {
    _lock: Exclusive,
    directory: File,
    root: PathBuf,
    state: DurableState,
    poisoned: bool,
    #[cfg(test)]
    fail_dir_sync: bool,
}

impl FileStore {
    pub fn open(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)?;
        let root = root.canonicalize()?;
        let directory = File::open(&root)?;
        let mut lock = Exclusive::acquire(&root.join(LOCK))?;
        if let Some(parent) = root.parent() {
            File::open(parent)?.sync_all()?;
        }

        let path = root.join(SNAPSHOT);
        // Once the first snapshot is durable, mark the stable inode. A
        // missing snapshot must never silently reset an issued epoch to zero.
        let initialized = lock.0.metadata()?.len() != 0;
        let state = if path.try_exists()? {
            read_snapshot(&path)?
        } else if initialized {
            return Err(corrupt());
        } else {
            let first = DurableState::default();
            first.validate()?;
            replace(&root, &encode(&first)?)?;
            first
        };
        // An interrupted save may leave a fully valid, newer scratch file.
        // Only rename publishes a state. Never elect from the scratch file.
        remove_pending(&root)?;
        directory.sync_all()?;
        if !initialized {
            lock.0.write_all(b"1")?;
            lock.0.sync_all()?;
        }
        Ok(Self {
            _lock: lock,
            directory,
            root,
            state,
            poisoned: false,
            #[cfg(test)]
            fail_dir_sync: false,
        })
    }

    fn check_open(&self) -> Result<()> {
        if self.poisoned {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "management snapshot requires recovery",
            ));
        }
        Ok(())
    }
}

fn remove_pending(root: &Path) -> Result<()> {
    match fs::remove_file(root.join(PENDING)) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

fn replace(root: &Path, bytes: &[u8]) -> Result<()> {
    let pending = root.join(PENDING);
    remove_pending(root)?;
    let mut file = File::create_new(&pending)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(pending, root.join(SNAPSHOT))?;
    Ok(())
}

impl Store for FileStore {
    fn load(&self) -> Result<DurableState> {
        self.check_open()?;
        Ok(self.state.clone())
    }

    fn save(&mut self, state: &DurableState) -> Result<()> {
        self.check_open()?;
        validate_transition(&self.state, state)?;
        replace(&self.root, &encode(state)?)?;
        // A sync failure here is ambiguous. The new epoch may survive the
        // crash, so no further reads or writes may use our previous cache.
        self.poisoned = true;
        #[cfg(test)]
        if self.fail_dir_sync {
            return Err(ThreeFsError::new(
                StatusCode::Internal,
                "injected directory sync failure",
            ));
        }
        self.directory.sync_all()?;
        self.state.clone_from(state);
        self.poisoned = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{self, Command};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use threefs_core::NodeId;

    struct StoreDir(PathBuf);

    impl StoreDir {
        fn new() -> Self {
            static SERIAL: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "threefs-mgmtd-store-{}-{}",
                process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for StoreDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn revision(epoch: u64, version: u32) -> DurableState {
        let mut state = DurableState {
            epoch,
            ..DurableState::default()
        };
        for node in 1..=version {
            state
                .routing
                .apply(crate::Command::Register(NodeId(node)))
                .unwrap();
        }
        state
    }

    fn exercise(store: &mut dyn Store) {
        assert_eq!(store.load().unwrap(), DurableState::default());
        for state in [revision(1, 1), revision(1, 2), revision(2, 2)] {
            store.save(&state).unwrap();
            assert_eq!(store.load().unwrap(), state);
        }
        let mut conflict = revision(3, 1);
        conflict
            .routing
            .apply(crate::Command::Register(NodeId(99)))
            .unwrap();
        for stale in [revision(1, 3), revision(3, 1), conflict] {
            assert_eq!(
                store.save(&stale).unwrap_err().code(),
                StatusCode::VersionMismatch
            );
            assert_eq!(store.load().unwrap(), revision(2, 2));
        }
    }

    #[test]
    fn stores_reject_rollback_and_lock_survives_replacement() {
        exercise(&mut MemoryStore::default());
        let dir = StoreDir::new();
        let mut store = FileStore::open(&dir.0).unwrap();
        exercise(&mut store);
        assert_eq!(
            FileStore::open(&dir.0).unwrap_err().code(),
            StatusCode::Unavailable
        );
        drop(store);
        let reopened = FileStore::open(&dir.0).unwrap();
        assert_eq!(reopened.load().unwrap(), revision(2, 2));
    }

    #[test]
    fn no_fallback_from_corrupt_or_missing_committed_state() {
        let dir = StoreDir::new();
        let path = dir.0.join(SNAPSHOT);
        FileStore::open(&dir.0)
            .unwrap()
            .save(&revision(9, 7))
            .unwrap();
        let valid = fs::read(&path).unwrap();
        // A valid CRC is insufficient. A populated routing map with epoch
        // zero is inconsistent with election-before-mutation.
        fs::write(&path, encode(&revision(0, 1)).unwrap()).unwrap();
        assert_eq!(
            read_snapshot(&path).unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        for i in 0..valid.len() {
            fs::write(&path, &valid[..i]).unwrap();
            assert_eq!(
                read_snapshot(&path).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
            let mut changed = valid.clone();
            changed[i] ^= 1;
            fs::write(&path, changed).unwrap();
            assert_eq!(
                read_snapshot(&path).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        // Even a valid pending file is never a recovery candidate.
        fs::write(dir.0.join(PENDING), valid).unwrap();
        assert_eq!(
            FileStore::open(&dir.0).unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        fs::remove_file(&path).unwrap();
        assert_eq!(
            FileStore::open(&dir.0).unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        assert!(!path.exists());
    }

    #[test]
    fn oversized_images_rejected_on_both_paths() {
        let dir = StoreDir::new();
        let path = dir.0.join(SNAPSHOT);
        File::create_new(&path)
            .unwrap()
            .set_len((HEADER + MAX_STATE_BYTES + 1) as u64)
            .unwrap();
        assert_eq!(
            read_snapshot(&path).unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        // The JSON string's surrounding quotes count toward the cap.
        let mut text = "a".repeat(MAX_STATE_BYTES - 2);
        assert_eq!(encode(&text).unwrap().len(), HEADER + MAX_STATE_BYTES);
        text.push('a');
        assert_eq!(
            encode(&text).unwrap_err().code(),
            StatusCode::InvalidArgument
        );
    }

    #[test]
    fn interrupted_publication_never_reuses_an_observed_epoch() {
        const CHILD: &str = "THREEFS_MGMTD_STORE_CRASH_TEST";
        if let Some(root) = std::env::var_os(CHILD) {
            let mut store = FileStore::open(Path::new(&root)).unwrap();
            let next = revision(4, 5);
            if std::env::var_os("THREEFS_MGMTD_PRE_RENAME").is_some() {
                let mut scratch = File::create_new(store.root.join(PENDING)).unwrap();
                scratch.write_all(&encode(&next).unwrap()).unwrap();
                scratch.sync_all().unwrap();
            } else {
                store.fail_dir_sync = true;
                assert_eq!(store.save(&next).unwrap_err().code(), StatusCode::Internal);
                assert_eq!(store.load().unwrap_err().code(), StatusCode::Unavailable);
                assert_eq!(
                    store.save(&next).unwrap_err().code(),
                    StatusCode::Unavailable
                );
            }
            // Exit without dropping the lock or closing files in user space.
            process::exit(73);
        }
        let dir = StoreDir::new();
        FileStore::open(&dir.0)
            .unwrap()
            .save(&revision(3, 4))
            .unwrap();
        for before in [true, false] {
            let mut child = Command::new(std::env::current_exe().unwrap());
            child
                .arg("--exact")
                .arg("store::tests::interrupted_publication_never_reuses_an_observed_epoch")
                .env(CHILD, &dir.0)
                .env_remove("THREEFS_MGMTD_PRE_RENAME");
            if before {
                child.env("THREEFS_MGMTD_PRE_RENAME", "1");
            }
            let output = child.output().unwrap();
            assert_eq!(output.status.code(), Some(73), "{output:?}");
            let store = FileStore::open(&dir.0).unwrap();
            // Process death retains the kernel's page cache, so a completed
            // rename is visible even before the directory sync returns.
            let expected = if before {
                revision(3, 4)
            } else {
                revision(4, 5)
            };
            assert_eq!(store.load().unwrap(), expected);
            assert!(!dir.0.join(PENDING).exists());
        }
    }
}
