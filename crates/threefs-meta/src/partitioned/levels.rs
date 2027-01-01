//! The part of a store that is on disk: a snapshot made of sorted runs.
//!
//! A snapshot covers every commit up to its position, and can contain parts of
//! later ones. It adds one run with what changed since the one before, so its
//! cost follows the changes and not the size of the store. A background thread
//! merges runs of similar size. Each entry is rewritten a few times until it is
//! in a run so large that it rarely has to move, and the number of runs grows
//! with the logarithm of the data.
//!
//! The file `checkpoint.N` lists the runs of the snapshot at position N. After
//! a magic it has the store's identity, N, its epoch, the last commit of which
//! it can contain a part, a u32 count, for each run
//! from the newest on a u64 file number, offset and length, and a CRC32C. It
//! gets its name once it and its runs are complete and synced, so any damage is
//! an error.
//!
//! Another replica gets a snapshot as one file, an *archive*. It starts with
//! such a list, in which the file number is [`HERE`], and contains the runs.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::thread::JoinHandle;

use bytes::Buf;
use threefs_core::{Result, StatusCode, ThreeFsError, crc32c};

use super::checkpoint;
use super::log::{corrupt, numbered, sync_directory};
use super::run::{Cache, Merge, Run, RunFile, Stop, Writer};

const MAGIC: &[u8; 8] = b"3FMSNP\0\x03";
/// Stands for the file that contains the list.
const HERE: u64 = u64::MAX;
/// Merge only so many runs or more.
const WIDTH: usize = 4;

/// The newest comes first.
pub(super) type Runs = Arc<[Arc<Run>]>;

#[derive(Debug, Clone, PartialEq, Eq)]
struct List {
    position: u64,
    epoch: u64,
    last: u64,
    /// File number, offset and length.
    runs: Vec<(u64, u64, u64)>,
}

impl List {
    fn encode(&self, store: u64) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        for field in [store, self.position, self.epoch, self.last] {
            out.extend_from_slice(&field.to_le_bytes());
        }
        out.extend_from_slice(&(self.runs.len() as u32).to_le_bytes());
        for run in &self.runs {
            for field in [run.0, run.1, run.2] {
                out.extend_from_slice(&field.to_le_bytes());
            }
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// Ignores what follows the list.
    fn decode(bytes: &[u8], store: u64, position: u64) -> Option<Self> {
        let mut rest = bytes.strip_prefix(MAGIC)?;
        let same = rest.try_get_u64_le().ok()? == store;
        let list = Self {
            position: rest.try_get_u64_le().ok()?,
            epoch: rest.try_get_u64_le().ok()?,
            last: rest.try_get_u64_le().ok()?,
            runs: {
                let count = rest.try_get_u32_le().ok()? as usize;
                if count > rest.len() / 24 {
                    return None;
                }
                let mut field = || rest.get_u64_le();
                (0..count).map(|_| (field(), field(), field())).collect()
            },
        };
        let crc = rest.try_get_u32_le().ok()?;
        let end = bytes.len() - rest.len() - 4;
        let intact = crc == crc32c(&bytes[..end]);
        (same && intact && list.position == position).then_some(list)
    }

    fn read(path: &Path, store: u64, position: u64) -> Result<Self> {
        // An archive is large, and its list is small.
        let mut head = Vec::new();
        std::io::Read::read_to_end(
            &mut std::io::Read::take(File::open(path)?, 1 << 20),
            &mut head,
        )?;
        Self::decode(&head, store, position).ok_or_else(|| corrupt(path, 0))
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Current {
    position: u64,
    epoch: u64,
    last: u64,
    /// The number for the next file.
    next: u64,
}

pub(super) struct Levels {
    root: PathBuf,
    store: u64,
    pub(super) cache: Cache,
    runs: RwLock<Runs>,
    /// Held while the list changes.
    current: Mutex<Current>,
    merging: Mutex<Option<JoinHandle<()>>>,
    stop: AtomicBool,
    #[cfg(test)]
    pub(super) steps: std::sync::atomic::AtomicUsize,
}

fn run_path(root: &Path, id: u64) -> PathBuf {
    root.join(format!("run.{id:020}"))
}

fn stopped() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "metadata store is closing")
}

/// A merge never asks for the disk, it always may use it.
pub(super) fn done<T>(read: std::result::Result<T, Stop>) -> Result<T> {
    read.map_err(|stop| match stop {
        Stop::Failed(error) => error,
        Stop::Miss => ThreeFsError::new(StatusCode::Internal, "read without access to the disk"),
    })
}

/// A whole snapshot as the bytes of one file. They stay readable when the
/// store has moved on.
pub(super) struct Archive {
    pub(super) position: u64,
    /// It can contain parts of the commits up to here.
    pub(super) last: u64,
    head: Vec<u8>,
    runs: Runs,
    pub(super) length: u64,
}

impl Archive {
    /// Fill `data` with the bytes from `offset` on.
    pub(super) fn read_at(&self, mut data: &mut [u8], mut offset: u64) -> Result<()> {
        let head = self.head.len() as u64;
        if offset < head {
            let part = &self.head[offset as usize..];
            let length = part.len().min(data.len());
            data[..length].copy_from_slice(&part[..length]);
            data = &mut data[length..];
            offset = head;
        }
        let mut start = head;
        for run in &*self.runs {
            let end = start + run.length;
            if offset < end && !data.is_empty() {
                let length = (end - offset).min(data.len() as u64) as usize;
                let (part, rest) = data.split_at_mut(length);
                run.read_at(part, offset - start)?;
                data = rest;
                offset += length as u64;
            }
            start = end;
        }
        Ok(())
    }
}

/// What was found in a directory.
pub(super) struct Found {
    pub(super) position: u64,
    pub(super) epoch: u64,
    /// A snapshot in the format from before there were runs.
    pub(super) old: Option<PathBuf>,
}

impl Levels {
    /// Open the newest snapshot.
    pub(super) fn open(root: &Path, store: u64) -> Result<(Self, Found)> {
        let mut list = List {
            position: 0,
            epoch: 0,
            last: 0,
            runs: Vec::new(),
        };
        let mut old = None;
        if let Some((position, path)) = numbered(root, "checkpoint")?.pop() {
            if let Some(epoch) = checkpoint::epoch(&path, store, position)? {
                (list.position, list.epoch) = (position, epoch);
                old = Some(path);
            } else {
                list = List::read(&path, store, position)?;
            }
        }
        let used: HashSet<u64> = list.runs.iter().map(|run| run.0).collect();
        let mut next = 0;
        for (id, _) in numbered(root, "run")? {
            next = id + 1;
        }
        let mut files: Vec<Arc<RunFile>> = Vec::new();
        for id in used {
            files.push(RunFile::open(&run_path(root, id), id)?);
        }
        let mut runs = Vec::new();
        for (id, offset, length) in list.runs {
            let file = files
                .iter()
                .find(|file| file.id == id)
                .expect("just opened");
            runs.push(Run::open(Arc::clone(file), offset, length)?);
        }
        let levels = Self {
            root: root.to_owned(),
            store,
            cache: Cache::new(),
            runs: RwLock::new(runs.into()),
            current: Mutex::new(Current {
                // The old format does not count, it has no runs.
                position: if old.is_some() { 0 } else { list.position },
                epoch: list.epoch,
                last: list.last,
                next,
            }),
            merging: Mutex::new(None),
            stop: AtomicBool::new(false),
            #[cfg(test)]
            steps: std::sync::atomic::AtomicUsize::new(usize::MAX),
        };
        let found = Found {
            position: list.position,
            epoch: list.epoch,
            old,
        };
        Ok((levels, found))
    }

    /// Remove the files of interrupted work. Only call this once the rest of
    /// the store turned out to be complete: if the list is gone, the runs may
    /// be all that is left.
    pub(super) fn clean(&self) -> Result<()> {
        let used: HashSet<u64> = self.runs().iter().map(|run| run.file.id).collect();
        for (id, path) in numbered(&self.root, "run")? {
            if !used.contains(&id) {
                fs::remove_file(path)?;
            }
        }
        Ok(())
    }

    /// Turn a received archive into the snapshot of an empty directory.
    pub(super) fn adopt(root: &Path, store: u64, archive: &Path, position: u64) -> Result<()> {
        let mut list = List::read(archive, store, position)?;
        if list.runs.iter().any(|run| run.0 != HERE) {
            return Err(corrupt(archive, 0));
        }
        for run in &mut list.runs {
            run.0 = 0;
        }
        fs::rename(archive, run_path(root, 0))?;
        Self::publish(root, store, &list)
    }

    fn publish(root: &Path, store: u64, list: &List) -> Result<()> {
        let temporary = root.join("snapshot.new");
        let mut file = File::create(&temporary)?;
        file.write_all(&list.encode(store))?;
        file.sync_all()?;
        // The names of new runs have to be durable before the list is.
        sync_directory(root)?;
        fs::rename(&temporary, checkpoint::path(root, list.position))?;
        Ok(sync_directory(root)?)
    }

    pub(super) fn runs(&self) -> Runs {
        Arc::clone(&self.runs.read().expect("runs lock"))
    }

    /// The snapshot can contain parts of the commits up to here.
    pub(super) fn last(&self) -> u64 {
        self.current().last
    }

    fn current(&self) -> MutexGuard<'_, Current> {
        self.current.lock().expect("list lock")
    }

    /// Fails at a chosen step in tests, as if the process ended there.
    fn step(&self) -> Result<()> {
        #[cfg(test)]
        if self.steps.load(Ordering::SeqCst) != usize::MAX
            && self
                .steps
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_err()
        {
            return Err(stopped());
        }
        Ok(())
    }

    /// A file for a new run, and its number.
    pub(super) fn create(&self, expected: u64) -> Result<(u64, Writer)> {
        self.step()?;
        let id = {
            let mut current = self.current();
            current.next += 1;
            current.next - 1
        };
        Ok((id, Writer::create(&run_path(&self.root, id), expected)?))
    }

    /// Remove a file that was never offered as part of a snapshot. After a
    /// failed offer it has to stay, because the list could be on disk.
    pub(super) fn abandon(&self, id: u64) {
        let _ = fs::remove_file(run_path(&self.root, id));
    }

    /// Put `change` of the runs into effect, with a position, epoch and last
    /// commit if those change.
    fn replace(
        &self,
        end: Option<(u64, u64, u64)>,
        change: impl FnOnce(&Runs) -> Vec<Arc<Run>>,
    ) -> Result<()> {
        self.step()?;
        let mut current = self.current();
        let old = self.runs();
        let new: Runs = change(&old).into();
        let same = (current.position, current.epoch, current.last);
        let (position, epoch, last) = end.unwrap_or(same);
        let list = List {
            position,
            epoch,
            last,
            runs: new
                .iter()
                .map(|run| (run.file.id, run.offset, run.length))
                .collect(),
        };
        Self::publish(&self.root, self.store, &list)?;
        (current.position, current.epoch, current.last) = (position, epoch, last);
        *self.runs.write().expect("runs lock") = Arc::clone(&new);
        self.step()?;
        // Whoever still reads from these has them open.
        let used: HashSet<u64> = new.iter().map(|run| run.file.id).collect();
        let mut gone = HashSet::new();
        for run in old.iter().filter(|run| !used.contains(&run.file.id)) {
            if gone.insert(run.file.id) {
                // The next open tries again.
                let _ = fs::remove_file(run_path(&self.root, run.file.id));
            }
        }
        Ok(())
    }

    /// Make a new snapshot from the last one and what changed since then.
    /// It contains nothing after `last`, which never goes back.
    pub(super) fn advance(
        &self,
        (position, epoch, last): (u64, u64, u64),
        run: Option<Arc<Run>>,
    ) -> Result<()> {
        let last = last.max(self.last());
        self.replace(Some((position, epoch, last)), |old| {
            run.into_iter().chain(old.iter().cloned()).collect()
        })
    }

    /// The current snapshot. `None` if there has never been one.
    pub(super) fn archive(&self) -> Option<Archive> {
        let current = self.current();
        if current.position == 0 {
            return None;
        }
        let runs = self.runs();
        let mut list = List {
            position: current.position,
            epoch: current.epoch,
            last: current.last,
            runs: vec![(0, 0, 0); runs.len()],
        };
        let mut offset = list.encode(self.store).len() as u64;
        for (run, place) in runs.iter().zip(&mut list.runs) {
            *place = (HERE, offset, run.length);
            offset += run.length;
        }
        Some(Archive {
            position: list.position,
            last: list.last,
            head: list.encode(self.store),
            runs,
            length: offset,
        })
    }

    /// Start to merge if that is due. `lock` stays taken until it is done.
    pub(super) fn merge_when_due(self: &Arc<Self>, lock: &Arc<File>) {
        let mut merging = self.merging.lock().expect("merge lock");
        if merging.as_ref().is_some_and(|thread| !thread.is_finished())
            || due(&self.runs()).is_none()
        {
            return;
        }
        let (levels, lock) = (Arc::clone(self), Arc::clone(lock));
        let thread = std::thread::Builder::new()
            .name("meta-merge".into())
            .spawn(move || {
                // More runs can have arrived in the meantime. After an error
                // the old runs stay, and the next snapshot tries again.
                while let Some(count) = due(&levels.runs()) {
                    if levels.merge(count).is_err() {
                        break;
                    }
                }
                drop(lock);
            });
        *merging = thread.ok();
    }

    /// Interrupt a merge. A later snapshot can start one again.
    pub(super) fn pause(&self) {
        let mut merging = self.merging.lock().expect("merge lock");
        if let Some(thread) = merging.take() {
            self.stop.store(true, Ordering::Relaxed);
            let _ = thread.join();
            self.stop.store(false, Ordering::Relaxed);
        }
    }

    /// Merge the newest `count` runs.
    pub(super) fn merge(&self, count: usize) -> Result<()> {
        let all = self.runs();
        let old = &all[..count];
        let mut merge = Merge::all(old, count == all.len());
        let (id, mut writer) = self.create(old.iter().map(|run| run.entries).sum())?;
        let written = (|| {
            while let Some((key, entry)) = done(merge.next())? {
                if writer.entries.is_multiple_of(1024) && self.stop.load(Ordering::Relaxed) {
                    return Err(stopped());
                }
                writer.add(&key, &entry)?;
            }
            self.step()?;
            Ok(if writer.entries > 0 {
                Some(writer.finish(id)?)
            } else {
                None
            })
        })();
        if !matches!(written, Ok(Some(_))) {
            self.abandon(id);
        }
        let new = written?;
        self.replace(None, |runs| {
            let at = runs.iter().position(|run| Arc::ptr_eq(run, &old[0]));
            let at = at.expect("only a merge removes runs");
            let before = runs[..at].iter().cloned();
            let after = runs[at + count..].iter().cloned();
            before.chain(new).chain(after).collect()
        })
    }
}

/// How many of the newest runs to merge. A run joins if it is not much larger
/// than all newer ones together.
fn due(runs: &[Arc<Run>]) -> Option<usize> {
    let mut total = runs.first()?.length;
    let mut count = 1;
    for run in &runs[1..] {
        if run.length > 2 * total {
            break;
        }
        total += run.length;
        count += 1;
    }
    (count >= WIDTH).then_some(count)
}
