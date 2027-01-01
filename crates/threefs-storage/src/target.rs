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
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChunkVer, PublicTargetState, Result, StatusCode, TargetId, ThreeFsError,
    crc32c,
};
use threefs_proto::services::{ChainSpace, Room};

use crate::access::AccessLog;
use crate::comeback::too_early;
use crate::epoch::unavailable;
use crate::faults::{self, Opening};
use crate::forget::Graves;
use crate::health::Health;
use crate::ledger::Ledger;
use crate::membership::Claim;
use crate::room;
use crate::route::{nonce, publish, regular};
use crate::space::space;
use crate::wire::MAX_IMAGE;

const FILE: &str = "target.identity";
const MAGIC: &[u8; 8] = b"3FSTGT\0\x05";
const SIZE: usize = 68;
/// The same record without a floor, which was always zero then. Still accepted.
const WITHOUT_FLOOR: &[u8; 8] = b"3FSTGT\0\x04";
/// Magic and size of the records of earlier versions, which had no layout or one
/// with slots of a single size.
const OUTDATED: [(&[u8; 8], u64); 3] = [
    (b"3FSTGT\0\x01", 64),
    (b"3FSTGT\0\x02", 56),
    (b"3FSTGT\0\x03", 64),
];

/// Room for the largest value with all its receipts, and 16 GiB in total. Small
/// chunks take small slots in any layout. With a lower maximum the regions are
/// smaller too, which suits targets of a few GiB or less.
pub const DEFAULT_LAYOUT: EngineConfig = EngineConfig {
    max_chunk: MAX_IMAGE as u32,
    regions: 1024,
};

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
    layout: EngineConfig,
    /// See `forget.rs`.
    floor: ChunkVer,
}

fn refuse(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, reason)
}

fn corrupt() -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, "invalid target identity")
}

impl Record {
    // Network byte order: magic 8, cluster 8, disk 16, target 8, chain 4,
    // version 4, contents 1, zero 3, largest chunk 4, regions 4, floor 4, CRC32C 4.
    fn encode(&self) -> [u8; SIZE] {
        let mut out = [0; SIZE];
        out[..8].copy_from_slice(MAGIC);
        out[8..16].copy_from_slice(&self.cluster.to_be_bytes());
        out[16..32].copy_from_slice(&self.disk);
        out[32..40].copy_from_slice(&self.target.get().to_be_bytes());
        out[40..44].copy_from_slice(&self.chain.get().to_be_bytes());
        out[44..48].copy_from_slice(&self.version.get().to_be_bytes());
        out[48] = self.contents as u8;
        out[52..56].copy_from_slice(&self.layout.max_chunk.to_be_bytes());
        out[56..60].copy_from_slice(&self.layout.regions.to_be_bytes());
        out[60..64].copy_from_slice(&self.floor.get().to_be_bytes());
        let crc = crc32c(&out[..64]);
        out[64..].copy_from_slice(&crc.to_be_bytes());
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
            layout: EngineConfig {
                max_chunk: word(52),
                regions: word(56),
            },
            floor: ChunkVer(word(60)),
        };
        // Also checks the magic, the reserved bytes and the checksum.
        if record.encode() != *bytes
            || !is_valid(record.layout)
            || (record.version.get() == 0) != (record.contents == Contents::Blank)
        {
            return Err(corrupt());
        }
        Ok(record)
    }
}

fn is_valid(layout: EngineConfig) -> bool {
    layout.is_valid() && layout.max_chunk <= DEFAULT_LAYOUT.max_chunk
}

fn load(path: &Path, id: TargetId) -> Result<Record> {
    let len = match regular(path)? {
        Some(len) => len,
        None => {
            let dir = path.parent().unwrap_or(path).display();
            return Err(refuse(format!(
                "{id} has no formatted disk at {dir}, or it is not mounted"
            )));
        }
    };
    let mut bytes = Vec::new();
    File::open(path)?
        .take(SIZE as u64 + 1)
        .read_to_end(&mut bytes)?;
    if OUTDATED
        .iter()
        .any(|(magic, size)| bytes.starts_with(&magic[..]) && len == *size)
    {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            format!("{id} was formatted by an earlier version. Format an empty directory instead"),
        ));
    }
    if let Some((data, crc)) = bytes.split_at_checked(SIZE - 8)
        && data.starts_with(WITHOUT_FLOOR)
        && crc == crc32c(data).to_be_bytes()
    {
        let mut data = [data, &[0; 4]].concat();
        data[..8].copy_from_slice(MAGIC);
        data.extend(crc32c(&data).to_be_bytes());
        bytes = data;
    }
    Record::decode(bytes[..].try_into().map_err(|_| corrupt())?)
}

impl Record {
    fn claim(&self) -> Claim {
        Claim {
            target: self.target,
            disk: self.disk,
            adopted: (self.contents != Contents::Blank).then_some((self.chain, self.version)),
            complete: self.contents == Contents::Complete,
        }
    }

    /// Anything else means that someone mixed up the disks.
    fn expect(&self, cluster: u64, id: TargetId) -> Result<()> {
        if self.cluster == cluster && self.target == id {
            return Ok(());
        }
        Err(refuse(format!(
            "found the disk of {} instead of {id}, or of another cluster",
            self.target
        )))
    }
}

/// Prepare an empty directory as a new disk for `target`. A server refuses a
/// directory without this step, so an unmounted or wiped disk cannot pass for
/// a replica that holds no chunks. The layout is fixed from here on, see
/// [`DEFAULT_LAYOUT`]. The largest chunk is a multiple of 4 KiB up to 1 MiB.
///
/// The smallest maximum among the serving replicas of a chain limits its chunks.
/// A target with a smaller one than that cannot join the chain.
pub fn format_target(
    dir: &Path,
    cluster: u64,
    target: TargetId,
    layout: EngineConfig,
) -> Result<()> {
    if !is_valid(layout) {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "expected a largest chunk of a multiple of 4 KiB up to 1 MiB, and two regions or more",
        ));
    }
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
        layout,
        floor: ChunkVer(0),
    };
    publish(&dir.join(FILE), &record.encode())
}

/// Have the next reader find what the disk holds. See `comeback.rs`.
fn drop_cached(file: &File) -> Result<()> {
    // Pages that are not written yet would stay.
    file.sync_all()?;
    #[cfg(target_os = "linux")]
    rustix::fs::fadvise(file, 0, None, rustix::fs::Advice::DontNeed)
        .map_err(std::io::Error::from)?;
    Ok(())
}

pub(crate) struct Target {
    pub id: TargetId,
    pub engine: Arc<ChunkEngine>,
    pub health: Arc<Health>,
    pub ledger: Arc<Ledger>,
    /// Kept across chain versions, because a target never changes its chain.
    pub accesses: AccessLog,
    pub graves: Arc<Graves>,
    dir: PathBuf,
    /// The file system of the data. Other targets may share it.
    pub device: u64,
    /// Log length when someone last looked for commits to write, and whether
    /// that is happening now.
    idle: Mutex<(u64, bool)>,
    identity: Arc<Identity>,
}

struct Identity {
    path: PathBuf,
    /// Held while the disk is written, which may take forever.
    changing: Mutex<()>,
    /// What the disk holds. Never locked during disk access.
    record: Mutex<Record>,
}

impl Identity {
    /// Replace the record by what `next` makes of it.
    fn change(&self, next: impl FnOnce(Record) -> Result<Record>) -> Result<Record> {
        let _one = self.changing.lock().unwrap();
        let record = *self.record.lock().unwrap();
        let next = next(record)?;
        if record != next {
            publish(&self.path, &next.encode())?;
            *self.record.lock().unwrap() = next;
        }
        Ok(next)
    }
}

impl Target {
    /// `ledger` is a new one, or that of the same disk before it was closed.
    pub fn open(
        dir: &Path,
        cluster: u64,
        id: TargetId,
        disk_timeout: Duration,
        ledger: Arc<Ledger>,
    ) -> Result<Self> {
        let path = dir.join(FILE);
        let record = load(&path, id)?;
        record.expect(cluster, id)?;
        let blank = record.contents == Contents::Blank;
        if !blank && !matches!(regular(&dir.join("metadata.wal"))?, Some(1..)) {
            return Err(refuse(format!("{id} lost its chunk metadata")));
        }
        // If the disk hung until now, somebody may have mounted another one over
        // it, and the engine would create its files there. Reading these entries
        // before the identity leaves it little else to wait for until it has
        // opened them.
        regular(&dir.join("extents.bin"))?;
        faults::opening(dir, Opening::Engine);
        let unchanged = || match load(&path, id)? == record {
            true => Ok(()),
            false => Err(unavailable(format!("{id} was in use while it was opened"))),
        };
        unchanged()?;
        let engine = ChunkEngine::open_with_config(dir, record.layout)?;
        if blank && engine.used_slots() != 0 {
            return Err(refuse(format!("{id} holds chunks of an unknown chain")));
        }
        // Only now that the engine is locked is it certain that nobody else
        // changes the record. It would be written back as it was read before.
        unchanged()?;
        faults::opening(dir, Opening::End);
        let identity = Arc::new(Identity {
            path,
            changing: Mutex::default(),
            record: Mutex::new(record),
        });
        let disk = Arc::clone(&identity);
        let save = move |floor| {
            disk.change(|record| Ok(Record { floor, ..record }))
                .map(drop)
        };
        Ok(Self {
            id,
            graves: Arc::new(Graves::new(record.floor, Box::new(save))),
            engine: Arc::new(engine),
            health: Arc::new(Health::new(disk_timeout)),
            ledger,
            accesses: AccessLog::new(),
            dir: dir.to_owned(),
            device: dir.metadata()?.dev(),
            idle: Mutex::default(),
            identity,
        })
    }

    /// Like [`Self::open`], for the start of a server. The inner error concerns
    /// only this disk, and the server can do without it. The outer one means that
    /// the server should not run like this: somebody mixed up the disks, or
    /// another process uses this one.
    pub fn start(
        dir: &Path,
        cluster: u64,
        id: TargetId,
        disk_timeout: Duration,
    ) -> Result<Result<Self>> {
        faults::opening(dir, Opening::Identity);
        match load(&dir.join(FILE), id) {
            Ok(record) => record.expect(cluster, id)?,
            Err(error) => return Ok(Err(error)),
        }
        match Self::open(dir, cluster, id, disk_timeout, Arc::default()) {
            Err(error) if too_early(&error) => Err(error),
            result => Ok(result),
        }
    }

    /// Like [`Self::open`], for a disk that this process had open before, or
    /// could not open. `Unavailable` means that something still uses it.
    pub fn reopen(
        dir: &Path,
        cluster: u64,
        id: TargetId,
        disk_timeout: Duration,
        before: Option<&Claim>,
        ledger: Arc<Ledger>,
    ) -> Result<Self> {
        faults::opening(dir, Opening::Identity);
        for file in [FILE, "metadata.wal", "extents.bin"] {
            let path = dir.join(file);
            if regular(&path)?.is_some() {
                drop_cached(&File::open(path)?)?;
            }
        }
        let target = Self::open(dir, cluster, id, disk_timeout, ledger)?;
        let (Some(before), now) = (before, target.claim()) else {
            return Ok(target);
        };
        if now.disk != before.disk {
            return Err(refuse(format!("found another disk of {id}")));
        }
        let moved = now.adopted.map(|at| at.0) != before.adopted.map(|at| at.0);
        if before.adopted.is_some() && moved || now.adopted < before.adopted {
            return Err(refuse(format!("the disk of {id} was rolled back")));
        }
        Ok(target)
    }

    /// Take it apart if nothing else uses it any more. Every thread that works
    /// on the disk holds the target or its engine, and nobody can get hold of
    /// them again after this.
    pub fn into_parts(self: Arc<Self>) -> std::result::Result<Self, Arc<Self>> {
        // These are only ever cloned from the target, or from each other.
        let busy = Arc::strong_count(&self.engine) > 1 || Arc::strong_count(&self.graves) > 1;
        if busy {
            Err(self)
        } else {
            Arc::try_unwrap(self)
        }
    }

    /// Reads from the disk. `sharing` counts the targets on this file system.
    pub fn space(&self, sharing: usize) -> Result<ChainSpace> {
        space(&self.engine, &self.dir, sharing)
    }

    /// Like [`Self::space`], for the head of the chain.
    pub fn room(&self, sharing: usize) -> Result<Room> {
        let measure = || -> Result<_> {
            let disk = rustix::fs::statvfs(&self.dir).map_err(std::io::Error::from)?;
            let left = disk.f_bavail.saturating_mul(disk.f_frsize) / sharing.max(1) as u64;
            // The log lives on the same file system. If it cannot grow, the disk
            // is lost, so no chunk may take the last of the space.
            let log = self.engine.log_stats().bytes;
            let free = match left < room::LOG_BYTES.saturating_add(log) {
                true => 0,
                false => self.space(sharing)?.free,
            };
            let room = self.engine.room();
            Ok(room::measure(self.engine.config(), free, room))
        };
        let room = measure()?;
        // Commits that are not durable yet keep the versions they replaced.
        let least = room.free.last().copied().unwrap_or_default();
        if least <= 2 * room.reserve && self.engine.deferred_commits() > 0 {
            self.engine.flush()?;
            return measure();
        }
        Ok(room)
    }

    /// Write deferred commits, move a few chunks together and give free space
    /// back, if nothing else has written the log since the last call. Called now
    /// and then, and never waits for the disk. A busy disk writes the commits
    /// anyway, and has better things to do than the rest.
    pub fn tidy_if_idle(self: &Arc<Self>) {
        let mut idle = self.idle.lock().unwrap();
        let (length, running) = *idle;
        idle.0 = self.engine.log_stats().bytes;
        if running || length != idle.0 || !self.engine.is_untidy() {
            return;
        }
        idle.1 = true;
        let target = Arc::downgrade(self);
        let health = Arc::clone(&self.health);
        tokio::spawn(async move {
            let work = move || {
                // A failure fences the engine, which the next look will find.
                if let Some(target) = target.upgrade() {
                    let result = target.engine.tidy();
                    target.idle.lock().unwrap().1 = false;
                    return result;
                }
                Ok(())
            };
            health.run(work).await
        });
    }

    pub fn claim(&self) -> Claim {
        self.identity.record.lock().unwrap().claim()
    }

    /// Record a chain version before taking part in it. Returns whether the
    /// disk already caught up under exactly this version.
    pub fn adopt(
        &self,
        chain: ChainId,
        version: ChainVersion,
        role: PublicTargetState,
    ) -> Result<bool> {
        let next = |record| self.adopted(record, chain, version, role);
        let record = self.identity.change(next)?;
        Ok(record.contents == Contents::CaughtUp)
    }

    fn adopted(
        &self,
        record: Record,
        chain: ChainId,
        version: ChainVersion,
        role: PublicTargetState,
    ) -> Result<Record> {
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
        Ok(Record {
            chain,
            version,
            contents,
            ..record
        })
    }

    /// Record that the predecessor copied everything under this version.
    pub fn caught_up(&self, version: ChainVersion) -> Result<()> {
        let next = |record: Record| {
            if record.version != version
                || !matches!(record.contents, Contents::Behind | Contents::CaughtUp)
            {
                return Err(refuse("not catching up under this chain version"));
            }
            Ok(Record {
                contents: Contents::CaughtUp,
                ..record
            })
        };
        self.identity.change(next).map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use PublicTargetState::{LastSrv, Offline, Serving, Syncing};

    const CLUSTER: u64 = 7;
    const SMALL: EngineConfig = EngineConfig {
        max_chunk: 4096,
        regions: 2,
    };

    struct Dir(PathBuf);

    impl Dir {
        fn new(name: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("target-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            Self(dir)
        }
        fn open(&self, id: u64) -> Result<Target> {
            let (limit, ledger) = (Duration::MAX, Arc::default());
            Target::open(&self.0, CLUSTER, TargetId(id), limit, ledger)
        }
        fn reopen(&self, before: &Claim) -> Result<Target> {
            Target::reopen(
                &self.0,
                CLUSTER,
                before.target,
                Duration::MAX,
                Some(before),
                Arc::default(),
            )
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
        format_target(&dir.0, CLUSTER, TargetId(1), SMALL)?;
        assert!(format_target(&dir.0, CLUSTER, TargetId(1), SMALL).is_err());
        assert_eq!(code(dir.open(2)), refused);
        let foreign = Target::open(&dir.0, 8, TargetId(1), Duration::MAX, Arc::default());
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
    fn only_the_same_disk_comes_back_and_only_once_it_is_free() -> Result<()> {
        let refused = Some(StatusCode::VersionMismatch);
        let dir = Dir::new("reopen");
        format_target(&dir.0, CLUSTER, TargetId(1), SMALL)?;
        let target = Arc::new(dir.open(1)?);
        target.adopt(ChainId(3), ChainVersion(4), Serving)?;
        let old = fs::read(dir.0.join(FILE))?;
        target.adopt(ChainId(3), ChainVersion(5), Serving)?;
        let chunk = target
            .engine
            .put(threefs_core::ChunkId::new(b"k"), ChunkVer(1), b"value")?;
        let claim = target.claim();

        let engine = Arc::clone(&target.engine);
        let target = target.into_parts().err().expect("the engine is in use");
        drop(engine);
        let other = Arc::clone(&target);
        let target = target.into_parts().err().expect("the target is in use");
        drop(other);
        drop(target.into_parts().ok().expect("nothing else uses it"));
        assert!(code(dir.reopen(&claim)) == Some(StatusCode::Unavailable));
        assert_eq!(chunk.read()?, b"value");
        drop(chunk);

        let target = dir.reopen(&claim)?;
        assert_eq!(target.claim(), claim);
        drop(target);
        let adopted = Some((ChainId(3), ChainVersion(6)));
        assert_eq!(code(dir.reopen(&Claim { adopted, ..claim })), refused);
        let adopted = Some((ChainId(2), ChainVersion(5)));
        assert_eq!(code(dir.reopen(&Claim { adopted, ..claim })), refused);
        let disk = [0; 16];
        assert_eq!(code(dir.reopen(&Claim { disk, ..claim })), refused);
        fs::write(dir.0.join(FILE), old)?;
        assert_eq!(code(dir.reopen(&claim)), refused);
        Ok(())
    }

    /// The identity was read, the disk hung, and somebody else used it since.
    #[cfg(feature = "fault-injection")]
    #[test]
    fn a_late_opening_neither_disturbs_nor_repeats_what_another_one_did() -> Result<()> {
        let dir = Dir::new("late");
        format_target(&dir.0, CLUSTER, TargetId(1), SMALL)?;
        dir.open(1)?.adopt(ChainId(3), ChainVersion(4), Serving)?;
        let late = || {
            let path = dir.0.clone();
            let open = move || Target::start(&path, CLUSTER, TargetId(1), Duration::MAX);
            std::thread::spawn(open)
        };
        // The other one is done when it goes on, or still at it.
        for done in [true, false] {
            let release = faults::plan::hang_opening(&dir.0, Opening::Engine);
            let opening = late();
            while faults::plan::is_expected(&dir.0) {
                std::thread::yield_now();
            }
            let other = dir.open(1)?;
            let version = ChainVersion(other.claim().adopted.unwrap().1.get() + 1);
            other.adopt(ChainId(3), version, Serving)?;
            let claim = other.claim();
            let other = (!done).then_some(other);
            drop(release);
            assert_eq!(code(opening.join().unwrap()), Some(StatusCode::Unavailable));
            drop(other);
            assert_eq!(dir.open(1)?.claim(), claim);
        }
        // Another disk is there by now, or nothing. It stays as it is.
        let kept = dir.0.with_extension("kept");
        for formatted in [true, false] {
            let release = faults::plan::hang_opening(&dir.0, Opening::Engine);
            let opening = late();
            while faults::plan::is_expected(&dir.0) {
                std::thread::yield_now();
            }
            fs::rename(&dir.0, &kept)?;
            fs::create_dir(&dir.0)?;
            if formatted {
                format_target(&dir.0, CLUSTER, TargetId(1), DEFAULT_LAYOUT)?;
            }
            drop(release);
            assert!(opening.join().unwrap().flatten().is_err());
            assert_eq!(fs::read_dir(&dir.0)?.count(), usize::from(formatted));
            fs::remove_dir_all(&dir.0)?;
            fs::rename(&kept, &dir.0)?;
        }
        // One that hangs at the end holds the lock.
        let release = faults::plan::hang_opening(&dir.0, Opening::End);
        let opening = late();
        while faults::plan::is_expected(&dir.0) {
            std::thread::yield_now();
        }
        assert_eq!(code(dir.open(1)), Some(StatusCode::Unavailable));
        drop(release);
        opening.join().unwrap()?.map(drop)
    }

    #[test]
    fn every_truncation_and_bit_flip_of_the_record_is_detected() -> Result<()> {
        let dir = Dir::new("bits");
        format_target(&dir.0, CLUSTER, TargetId(1), SMALL)?;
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
        for (magic, size) in OUTDATED {
            let mut old = valid.clone();
            old.resize(size as usize, 0);
            old[..8].copy_from_slice(magic);
            fs::write(&path, old)?;
            let error = dir.open(1).err().unwrap();
            assert_eq!(error.code(), StatusCode::InvalidArgument);
            assert!(error.message().contains("earlier version"));
        }
        fs::write(&path, valid)?;
        assert_eq!(dir.open(1)?.engine.config(), SMALL);
        Ok(())
    }

    #[test]
    fn only_layouts_that_some_value_can_use_are_formatted() {
        let dir = Dir::new("layouts");
        let layout = |max_chunk, regions| EngineConfig { max_chunk, regions };
        for bad in [(4096, 1), (2048, 2), (5000, 2), (2 << 20, 2), (0, 2)] {
            let refused = format_target(&dir.0, CLUSTER, TargetId(1), layout(bad.0, bad.1));
            assert_eq!(code(refused), Some(StatusCode::InvalidArgument), "{bad:?}");
            assert!(!dir.0.exists());
        }
    }
}
