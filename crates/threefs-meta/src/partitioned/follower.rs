//! A copy of the store that follows the log of a primary.

use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use threefs_core::{Result, StatusCode, ThreeFsError};

use super::backup::Backup;
use super::log::{self, Batch, Journal, Log, Quorum};
use super::tables::View;
use super::{LogOptions, PartitionedKv, Tables, invalid};

const INCOMING: &str = "incoming";

/// Most bytes that are written before a sync.
const MERGED: usize = 4 << 20;

/// A batch that can still grow.
struct Open {
    epoch: u64,
    first: u64,
    records: u32,
    body: Vec<u8>,
}

struct Incoming {
    position: u64,
    file: File,
    bytes: u64,
}

struct Snapshotting {
    cancel: Arc<AtomicBool>,
    thread: JoinHandle<Result<()>>,
}

/// Batches reach the tables only after the disk, so the two always agree.
pub(super) struct Follower {
    root: PathBuf,
    /// `None` only after a failed operation, and during a replacement.
    journal: Option<Journal>,
    tables: Arc<Tables>,
    backup: Arc<Backup>,
    options: LogOptions,
    logged: u64,
    snapshotting: Option<Snapshotting>,
    incoming: Option<Incoming>,
}

fn broken() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "metadata replica failed")
}

impl Follower {
    pub(super) fn open(
        root: &Path,
        group: u64,
        partitions: usize,
        options: LogOptions,
    ) -> Result<Self> {
        let tables = Arc::new(Tables::new(partitions, options.memory_bytes)?);
        let lock = log::lock(root)?;
        let journal = Journal::recover(root, lock, Some(group), &tables, options)?;
        Ok(Self {
            root: root.to_owned(),
            backup: Arc::new(Backup::new(
                journal.last,
                journal.whole,
                journal.epochs.clone(),
            )),
            journal: Some(journal),
            tables,
            options,
            logged: 0,
            snapshotting: None,
            incoming: None,
        })
    }

    /// For reads. Valid until the next snapshot from the primary.
    pub(super) fn reader(&self) -> PartitionedKv {
        PartitionedKv {
            tables: Arc::clone(&self.tables),
            log: None,
            backup: Some(Arc::clone(&self.backup)),
        }
    }

    /// The last position and its epoch.
    pub(super) fn end(&self) -> Result<(u64, u64)> {
        let journal = self.journal.as_ref().ok_or_else(broken)?;
        let epoch = journal.epochs.at(journal.last).ok_or_else(broken)?;
        Ok((journal.last, epoch))
    }

    /// Returns false if the log does not end where the batches begin. After an
    /// error the follower is unusable.
    pub(super) fn accept(
        &mut self,
        previous: u64,
        previous_epoch: u64,
        batches: &[Batch],
    ) -> Result<bool> {
        if self.end()? != (previous, previous_epoch) {
            return Ok(false);
        }
        let mut journal = self.journal.take().ok_or_else(broken)?;
        let (mut last, mut epoch) = (previous, previous_epoch);
        // One sync for all of them.
        let mut merged: Option<Open> = None;
        for batch in batches {
            let follows = batch.first == last + 1 && batch.records > 0 && epoch <= batch.epoch;
            if !follows {
                return Err(invalid("batches are out of order"));
            }
            merged = match merged.take() {
                Some(mut open)
                    if open.epoch == batch.epoch
                        && open.body.len() + batch.body.len() <= MERGED =>
                {
                    open.records += batch.records;
                    open.body.extend_from_slice(&batch.body);
                    Some(open)
                }
                open => {
                    if let Some(full) = open {
                        self.append(&mut journal, full)?;
                    }
                    Some(Open {
                        epoch: batch.epoch,
                        first: batch.first,
                        records: batch.records,
                        body: batch.body.to_vec(),
                    })
                }
            };
            last = batch.last();
            epoch = batch.epoch;
        }
        if let Some(open) = merged {
            self.append(&mut journal, open)?;
        }
        self.backup.advance(journal.last, &journal.epochs);
        self.snapshot_when_due(&mut journal)?;
        self.journal = Some(journal);
        Ok(true)
    }

    fn append(&mut self, journal: &mut Journal, open: Open) -> Result<()> {
        let batch = Batch {
            epoch: open.epoch,
            first: open.first,
            records: open.records,
            body: open.body.into(),
        };
        self.logged += batch.body.len() as u64;
        journal.accept(&self.tables, &batch)
    }

    fn snapshot_when_due(&mut self, journal: &mut Journal) -> Result<()> {
        if let Some(running) = self.snapshotting.take_if(|s| s.thread.is_finished()) {
            // The log keeps everything until the next one succeeds.
            let _ = running.thread.join();
        }
        if self.logged < self.options.checkpoint_bytes || self.snapshotting.is_some() {
            return Ok(());
        }
        self.logged = 0;
        journal.rotate()?;
        let cancel = Arc::new(AtomicBool::new(false));
        let (root, lock) = (self.root.clone(), Arc::clone(journal.lock()));
        let position = journal.last;
        let epoch = journal.epochs.at(position).ok_or_else(broken)?;
        let (tables, stop) = (Arc::clone(&self.tables), Arc::clone(&cancel));
        let thread = std::thread::Builder::new()
            .name("meta-checkpoint".into())
            .spawn(move || {
                let (view, end) = (View::Changing(&tables), (position, epoch));
                log::snapshot(&root, &lock, &tables, view, end, |_| {
                    if stop.load(Ordering::Relaxed) {
                        return Err(broken());
                    }
                    Ok(())
                })
            })?;
        self.snapshotting = Some(Snapshotting { cancel, thread });
        Ok(())
    }

    fn stop_snapshot(&mut self) {
        if let Some(running) = self.snapshotting.take() {
            running.cancel.store(true, Ordering::Relaxed);
            let _ = running.thread.join();
        }
    }

    /// Stop everything that writes files in the background.
    fn rest(&mut self) {
        self.stop_snapshot();
        if let Some(levels) = self.tables.levels() {
            levels.pause();
        }
    }

    /// Take one part of a snapshot. The last part replaces everything here.
    pub(super) fn install(
        &mut self,
        position: u64,
        offset: u64,
        data: &[u8],
        done: bool,
    ) -> Result<()> {
        let path = self.root.join(INCOMING);
        if offset == 0 {
            self.incoming = Some(Incoming {
                position,
                file: File::create(&path)?,
                bytes: 0,
            });
        }
        let incoming = self
            .incoming
            .as_mut()
            .filter(|incoming| (incoming.position, incoming.bytes) == (position, offset))
            .ok_or_else(|| invalid("snapshot part is out of order"))?;
        incoming.file.write_all_at(data, offset)?;
        incoming.bytes += data.len() as u64;
        if !done {
            return Ok(());
        }
        incoming.file.sync_all()?;
        self.incoming = None;
        self.rest();
        let journal = self.journal.take().ok_or_else(broken)?;
        let tables = Arc::new(Tables::new(self.tables.len(), self.tables.memory())?);
        let journal = journal.replace(&path, position, &tables, self.options)?;
        self.logged = 0;
        self.tables = tables;
        self.backup.close();
        self.backup = Arc::new(Backup::new(
            journal.last,
            journal.whole,
            journal.epochs.clone(),
        ));
        self.journal = Some(journal);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.tables.dump()
    }

    /// Become the primary.
    pub(super) fn lead(mut self, epoch: u64, quorum: Quorum) -> Result<PartitionedKv> {
        self.stop_snapshot();
        self.backup.close();
        let journal = self.journal.take().ok_or_else(broken)?;
        let tables = Arc::clone(&self.tables);
        let log = Log::lead(
            journal,
            Arc::clone(&tables),
            self.options,
            epoch,
            Some(quorum),
        )?;
        Ok(PartitionedKv {
            tables,
            log: Some(Arc::new(log)),
            backup: None,
        })
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.rest();
        self.backup.close();
        if self.incoming.take().is_some() {
            let _ = fs::remove_file(self.root.join(INCOMING));
        }
    }
}
