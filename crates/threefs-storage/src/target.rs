//! A disk's identity and the last chain version it adopted. The record is
//! written before the replica takes part in that version. On startup and on
//! every change of routing it decides whether these bytes may serve at all.
//!
//! It detects a disk in the wrong place, from another cluster, or one that
//! missed writes. A disk whose record and data were rolled back together
//! looks consistent from here. The authority has to refuse it, because it
//! remembers the version this disk reported earlier.

use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_chunk::{CHUNKS_PER_GROUP, ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, PublicTargetState, Result, StatusCode, TargetId, ThreeFsError, crc32c,
};

use threefs_proto::services::ChainSpace;

use crate::access::AccessLog;
use crate::health::Health;
use crate::membership::Claim;
use crate::route::{nonce, publish, regular};

const FILE: &str = "target.identity";
const MAGIC: &[u8; 8] = b"3FSTGT\0\x02";
const SIZE: usize = 56;

/// What the data on this disk is good for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Contents {
    /// Formatted, and never part of a chain.
    Blank = 0,
    /// Holds every acknowledged write up to the recorded version.
    Complete = 1,
    /// May have missed acknowledged writes.
    Behind = 2,
    /// Caught up under the recorded version, waiting to be admitted.
    CaughtUp = 3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Record {
    cluster: u64,
    disk: [u8; 16],
    target: TargetId,
    chain: ChainId,
    version: ChainVersion,
    contents: Contents,
}

fn refuse(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, reason)
}

fn corrupt() -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, "invalid target identity")
}

impl Record {
    // Network byte order: magic 8, cluster 8, disk 16, target 8, chain 4,
    // version 4, contents 1, zero 3, CRC32C 4.
    fn encode(&self) -> [u8; SIZE] {
        let mut out = [0; SIZE];
        out[..8].copy_from_slice(MAGIC);
        out[8..16].copy_from_slice(&self.cluster.to_be_bytes());
        out[16..32].copy_from_slice(&self.disk);
        out[32..40].copy_from_slice(&self.target.get().to_be_bytes());
        out[40..44].copy_from_slice(&self.chain.get().to_be_bytes());
        out[44..48].copy_from_slice(&self.version.get().to_be_bytes());
        out[48] = self.contents as u8;
        let crc = crc32c(&out[..52]);
        out[52..].copy_from_slice(&crc.to_be_bytes());
        out
    }

    fn decode(bytes: &[u8; SIZE]) -> Result<Self> {
        let long = |at: usize| u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap());
        let word = |at: usize| u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap());
        let record = Self {
            cluster: long(8),
            disk: bytes[16..32].try_into().unwrap(),
            target: TargetId(long(32)),
            chain: ChainId(word(40)),
            version: ChainVersion(word(44)),
            contents: match bytes[48] {
                0 => Contents::Blank,
                1 => Contents::Complete,
                2 => Contents::Behind,
                3 => Contents::CaughtUp,
                _ => return Err(corrupt()),
            },
        };
        // Also checks the magic, the reserved bytes and the checksum.
        if record.encode() != *bytes
            || (record.version.get() == 0) != (record.contents == Contents::Blank)
        {
            return Err(corrupt());
        }
        Ok(record)
    }
}

/// Prepare an empty directory as a new disk for `target`. A server refuses a
/// directory without this step, so an unmounted or wiped disk cannot pass for
/// a replica that holds no chunks.
pub fn format_target(dir: &Path, cluster: u64, target: TargetId) -> Result<()> {
    fs::create_dir_all(dir)?;
    if dir.is_symlink() || fs::read_dir(dir)?.next().is_some() {
        return Err(ThreeFsError::new(
            StatusCode::AlreadyExists,
            "expected an empty target directory",
        ));
    }
    let record = Record {
        cluster,
        disk: nonce()?,
        target,
        chain: ChainId(0),
        version: ChainVersion(0),
        contents: Contents::Blank,
    };
    publish(&dir.join(FILE), &record.encode())
}

pub(crate) struct Target {
    pub id: TargetId,
    pub engine: Arc<ChunkEngine>,
    pub health: Arc<Health>,
    /// Kept across chain versions, because a target never changes its chain.
    pub accesses: AccessLog,
    path: PathBuf,
    /// Held while the disk is written, which may take forever.
    changing: Mutex<()>,
    /// What the disk holds. Never locked during disk access.
    record: Mutex<Record>,
}

pub(crate) fn space(engine: &ChunkEngine) -> ChainSpace {
    let config = engine.config();
    ChainSpace {
        slot_bytes: config.slot_size,
        slots: u64::from(config.groups) * CHUNKS_PER_GROUP as u64,
        used: engine.used_slots() as u64,
    }
}

impl Target {
    pub fn open(
        dir: &Path,
        cluster: u64,
        id: TargetId,
        config: EngineConfig,
        disk_timeout: Duration,
    ) -> Result<Self> {
        let path = dir.join(FILE);
        match regular(&path)? {
            Some(len) if len == SIZE as u64 => {}
            Some(_) => return Err(corrupt()),
            None => return Err(refuse(format!("{id} has no formatted disk"))),
        }
        let mut bytes = [0; SIZE];
        File::open(&path)?.read_exact(&mut bytes)?;
        let record = Record::decode(&bytes)?;
        if record.cluster != cluster || record.target != id {
            return Err(refuse(format!(
                "found the disk of {} instead of {id}, or of another cluster",
                record.target
            )));
        }
        let blank = record.contents == Contents::Blank;
        if !blank && !matches!(regular(&dir.join("metadata.wal"))?, Some(1..)) {
            return Err(refuse(format!("{id} lost its chunk metadata")));
        }
        let engine = ChunkEngine::open_with_config(dir, config)?;
        if blank && engine.used_slots() != 0 {
            return Err(refuse(format!("{id} holds chunks of an unknown chain")));
        }
        Ok(Self {
            id,
            engine: Arc::new(engine),
            health: Arc::new(Health::new(disk_timeout)),
            accesses: AccessLog::new(),
            path,
            changing: Mutex::default(),
            record: Mutex::new(record),
        })
    }

    pub fn claim(&self) -> Claim {
        let record = self.record.lock().unwrap();
        Claim {
            target: self.id,
            disk: record.disk,
            adopted: (record.contents != Contents::Blank).then_some((record.chain, record.version)),
        }
    }

    /// Record a chain version before taking part in it. Returns whether the
    /// disk already caught up under exactly this version.
    pub fn adopt(
        &self,
        chain: ChainId,
        version: ChainVersion,
        role: PublicTargetState,
    ) -> Result<bool> {
        let _one = self.changing.lock().unwrap();
        let record = *self.record.lock().unwrap();
        let blank = record.contents == Contents::Blank;
        if !blank && record.chain != chain {
            return Err(refuse(format!("{} belongs to {}", self.id, record.chain)));
        }
        if version < record.version {
            return Err(refuse(format!(
                "{} already adopted {}, newer than {version}",
                self.id, record.version
            )));
        }
        let contents = match (role, record.contents) {
            // The authority retains the last complete replica of a chain. It
            // stays complete while nobody else can accept a write.
            (PublicTargetState::Serving | PublicTargetState::LastSrv, Contents::Behind) => {
                return Err(refuse(format!(
                    "{} missed writes and cannot serve before catching up",
                    self.id
                )));
            }
            (PublicTargetState::Serving | PublicTargetState::LastSrv, _) => Contents::Complete,
            (PublicTargetState::Syncing, Contents::CaughtUp) if version == record.version => {
                Contents::CaughtUp
            }
            _ => Contents::Behind,
        };
        let next = Record {
            chain,
            version,
            contents,
            ..record
        };
        self.store(record, next)?;
        Ok(contents == Contents::CaughtUp)
    }

    /// Record that the predecessor copied everything under this version.
    pub fn caught_up(&self, version: ChainVersion) -> Result<()> {
        let _one = self.changing.lock().unwrap();
        let record = *self.record.lock().unwrap();
        if record.version != version
            || !matches!(record.contents, Contents::Behind | Contents::CaughtUp)
        {
            return Err(refuse("not catching up under this chain version"));
        }
        let next = Record {
            contents: Contents::CaughtUp,
            ..record
        };
        self.store(record, next)
    }

    /// The caller holds `changing`.
    fn store(&self, record: Record, next: Record) -> Result<()> {
        if record != next {
            publish(&self.path, &next.encode())?;
            *self.record.lock().unwrap() = next;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use PublicTargetState::{LastSrv, Offline, Serving, Syncing};

    const CLUSTER: u64 = 7;
    const SMALL: EngineConfig = EngineConfig {
        slot_size: 4096,
        groups: 1,
    };

    struct Dir(PathBuf);

    impl Dir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("target-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            Self(dir)
        }
        fn open(&self, id: u64) -> Result<Target> {
            Target::open(&self.0, CLUSTER, TargetId(id), SMALL, Duration::MAX)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn code<T>(result: Result<T>) -> Option<StatusCode> {
        result.err().map(|e| e.code())
    }

    #[test]
    fn only_a_complete_disk_may_serve_and_versions_never_go_back() -> Result<()> {
        let refused = Some(StatusCode::VersionMismatch);
        let dir = Dir::new("versions");
        fs::create_dir_all(&dir.0)?;
        assert_eq!(code(dir.open(1)), refused, "a blank mount is not a disk");
        format_target(&dir.0, CLUSTER, TargetId(1))?;
        assert!(format_target(&dir.0, CLUSTER, TargetId(1)).is_err());
        assert_eq!(code(dir.open(2)), refused);
        let foreign = Target::open(&dir.0, 8, TargetId(1), SMALL, Duration::MAX);
        assert_eq!(code(foreign), refused);

        let chain = ChainId(3);
        let v = ChainVersion;
        let target = dir.open(1)?;
        assert_eq!(target.claim().adopted, None);
        target.adopt(chain, v(4), Serving)?;
        assert_eq!(code(target.adopt(ChainId(9), v(5), Serving)), refused);
        assert_eq!(code(target.adopt(chain, v(3), Serving)), refused);
        target.adopt(chain, v(5), LastSrv)?;
        target.adopt(chain, v(6), Serving)?;
        target.adopt(chain, v(7), Offline)?;
        assert_eq!(code(target.adopt(chain, v(8), Serving)), refused);
        drop(target);

        let target = dir.open(1)?;
        assert_eq!(target.claim().adopted, Some((chain, v(7))));
        assert_eq!(code(target.adopt(chain, v(7), LastSrv)), refused);
        assert!(!target.adopt(chain, v(8), Syncing)?);
        assert_eq!(code(target.caught_up(v(7))), refused);
        target.caught_up(v(8))?;
        assert!(target.adopt(chain, v(8), Syncing)?, "survives a restart");
        // A new version may contain writes that this disk did not receive.
        assert!(!target.adopt(chain, v(9), Syncing)?);
        assert_eq!(code(target.adopt(chain, v(10), Serving)), refused);
        target.caught_up(v(9))?;
        target.adopt(chain, v(11), Serving)?;
        assert_eq!(code(target.caught_up(v(11))), refused);
        drop(target);
        fs::remove_file(dir.0.join("metadata.wal"))?;
        fs::remove_file(dir.0.join("extents.bin"))?;
        assert_eq!(code(dir.open(1)), refused);
        Ok(())
    }

    #[test]
    fn every_truncation_and_bit_flip_of_the_record_is_detected() -> Result<()> {
        let dir = Dir::new("bits");
        format_target(&dir.0, CLUSTER, TargetId(1))?;
        dir.open(1)?.adopt(ChainId(1), ChainVersion(2), Serving)?;
        let path = dir.0.join(FILE);
        let valid = fs::read(&path)?;
        for at in 0..SIZE {
            fs::write(&path, &valid[..at])?;
            assert_eq!(code(dir.open(1)), Some(StatusCode::ChecksumMismatch));
            let mut bad = valid.clone();
            bad[at] ^= 1;
            fs::write(&path, bad)?;
            assert_eq!(code(dir.open(1)), Some(StatusCode::ChecksumMismatch));
        }
        fs::write(&path, valid)?;
        dir.open(1)?;
        Ok(())
    }
}
