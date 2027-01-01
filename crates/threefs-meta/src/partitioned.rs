//! An ordered store with a shared durable log.
//!
//! The first key byte selects one of up to 256 partitions, in order, each with
//! its own lock. The metadata key layout puts a directory, its entries, its
//! files and their sessions into the same partition. Most operations then take
//! one lock for about a microsecond, and different directories do not contend.
//!
//! A commit locks the partitions it touched in index order, checks that its
//! tracked reads are current, appends its writes to the log buffer and applies
//! them. It then releases the locks and waits for the log to reach the disk.
//! The buffer is appended to under those locks, so the log order is a valid
//! serial order for the whole store and one record makes a transaction across
//! partitions atomic. One sync covers all commits that queued up behind the
//! previous one.
//!
//! Others can read a commit before it is durable. They inherit its position in
//! the log and wait for it before they report a result. No answer can
//! therefore depend on data that a crash takes away.
//!
//! Data that does not fit into memory is only on disk, see `tables` and `levels`.
//! A store belongs to one process. See [`Replica`] for copies on other servers.

use std::collections::BTreeMap;
use std::ops::{Bound, Range};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLockReadGuard, RwLockWriteGuard};

use bytes::Bytes;
use threefs_core::{Result, StatusCode, ThreeFsError};

use crate::kv::{
    KeyValue, MAX_KEY, MAX_TRANSACTION, MAX_VALUE, Transaction, TransactionalKv, conflict,
};

mod backup;
mod checkpoint;
mod follower;
mod levels;
mod log;
mod replica;
mod run;
mod tables;
#[cfg(test)]
mod tests;

use backup::Backup;
use log::Log;
pub use log::LogOptions;
pub use replica::{
    Arbiter, LocalArbiter, LogEnd, Replica, ReplicaNetwork, ReplicaOptions, TcpPeers, View,
    log_end, recovered_view,
};
use tables::{Entry, Table, Tables};

type Key = Box<[u8]>;

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Write {
    Set(Bytes),
    Clear,
    Max(Bytes),
}

impl Write {
    /// The visible value on top of a committed one.
    fn over(&self, base: Option<&Bytes>) -> Option<Bytes> {
        match self {
            Self::Set(value) => Some(value.clone()),
            Self::Clear => None,
            Self::Max(value) => Some(base.map_or(value, |base| base.max(value)).clone()),
        }
    }
}

/// What a store does at the moment, for monitoring.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KvStatus {
    /// Zero without replication.
    pub epoch: u64,
    /// The last commit in the tables.
    pub applied: u64,
    /// The last commit that is known to survive. A backup only learns this
    /// when it answers reads.
    pub confirmed: u64,
    /// Transactions that failed because of another one, since the start.
    pub conflicts: u64,
    /// Bytes that the tables use, without the block cache.
    pub memory_bytes: u64,
    /// Partitions that are only partly in memory.
    pub cold_partitions: usize,
    /// Sorted files of the current snapshot, and their size.
    pub files: usize,
    pub file_bytes: u64,
}

/// See the module documentation. Clones share one store.
#[derive(Clone)]
pub struct PartitionedKv {
    tables: Arc<Tables>,
    log: Option<Arc<Log>>,
    /// Set on a copy that only answers reads.
    backup: Option<Arc<Backup>>,
}

impl PartitionedKv {
    /// A store that loses everything when dropped, for simulation and tests.
    pub fn in_memory(partitions: usize) -> Result<Self> {
        Ok(Self {
            tables: Arc::new(Tables::new(partitions, u64::MAX)?),
            log: None,
            backup: None,
        })
    }

    /// Open or create a durable store. The partition count is not part of the
    /// format and can change at each open. Only one process at a time can have
    /// a directory open.
    pub fn open(root: &Path, partitions: usize, options: LogOptions) -> Result<Self> {
        let tables = Arc::new(Tables::new(partitions, options.memory_bytes)?);
        let log = Log::open(root, Arc::clone(&tables), options)?;
        Ok(Self {
            tables,
            log: Some(Arc::new(log)),
            backup: None,
        })
    }

    /// Write a snapshot and drop the log before it. The store also does this
    /// on its own when the log has grown. Commits continue in the meantime.
    pub fn checkpoint(&self) -> Result<()> {
        self.log.as_ref().map_or(Ok(()), |log| log.checkpoint())
    }

    /// Never waits for a disk or another server.
    pub fn status(&self) -> KvStatus {
        let mut status = self.tables.status();
        if let Some(log) = &self.log {
            (status.epoch, status.confirmed) = log.position();
        } else if let Some(backup) = &self.backup {
            (status.epoch, status.applied, status.confirmed) = backup.position();
        } else {
            status.confirmed = status.applied;
        }
        status
    }

    #[cfg(test)]
    fn dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.tables.dump()
    }
}

impl TransactionalKv for PartitionedKv {
    type Transaction = PartitionedTransaction;

    async fn begin(&self) -> Result<PartitionedTransaction> {
        if let Some(log) = &self.log {
            log.check()?;
        }
        if let Some(backup) = &self.backup {
            backup.confirm().await?;
        }
        Ok(PartitionedTransaction {
            kv: self.clone(),
            gets: Vec::new(),
            scans: Vec::new(),
            writes: BTreeMap::new(),
            size: 0,
            observed: 0,
        })
    }
}

struct Scan {
    /// The covered part of the requested range.
    begin: Key,
    end: Key,
    /// For each partition in it, the latest version when it was first read.
    horizons: Vec<(usize, u64)>,
}

pub struct PartitionedTransaction {
    kv: PartitionedKv,
    /// With the latest version in the partition at that time.
    gets: Vec<(Key, u64)>,
    scans: Vec<Scan>,
    writes: BTreeMap<Key, Write>,
    size: usize,
    /// Latest log position that any read depends on.
    observed: u64,
}

enum Guard<'a> {
    Read(RwLockReadGuard<'a, Table>),
    Write(RwLockWriteGuard<'a, Table>),
}

impl Guard<'_> {
    fn table(&self) -> &Table {
        match self {
            Self::Read(table) => table,
            Self::Write(table) => table,
        }
    }
}

struct Guards<'a>(Vec<(usize, Guard<'a>)>);

impl Guards<'_> {
    fn table(&self, partition: usize) -> &Table {
        let at = self
            .0
            .binary_search_by_key(&partition, |(index, _)| *index)
            .expect("partition was locked");
        self.0[at].1.table()
    }
}

impl PartitionedTransaction {
    async fn read(&mut self, key: &[u8], track: bool) -> Result<Option<Bytes>> {
        // Only `Max` depends on the committed value underneath.
        if let Some(write @ (Write::Set(_) | Write::Clear)) = self.writes.get(key) {
            return Ok(write.over(None));
        }
        let (found, horizon, removed) = self.kv.tables.get(key).await?;
        self.observe(found.as_ref().map_or(removed, |(version, _)| *version));
        if track {
            self.gets.push((key.into(), horizon));
        }
        let value = found.map(|(_, value)| value);
        Ok(match self.writes.get(key) {
            Some(write) => write.over(value.as_ref()),
            None => value,
        })
    }

    fn observe(&mut self, version: u64) {
        self.observed = self.observed.max(version);
    }

    async fn read_range(
        &mut self,
        range: Range<&[u8]>,
        limit: usize,
        track: bool,
    ) -> Result<Vec<KeyValue>> {
        let (begin, end) = (range.start, range.end);
        let mut found = Vec::new();
        if begin >= end || limit == 0 {
            return Ok(found);
        }
        let mut horizons = Vec::new();
        let tables = Arc::clone(&self.kv.tables);
        // Own writes up to this key are in the result already.
        let mut last = None;
        'partitions: for partition in tables.span(begin, end) {
            let mut from = None;
            loop {
                let start = from.as_deref().unwrap_or(begin);
                let want = limit - found.len();
                let (chunk, horizon, removed) = tables.range(partition, start, end, want).await?;
                if from.is_none() {
                    horizons.push((partition, horizon));
                }
                self.observe(removed);
                for (key, (version, value)) in chunk.found {
                    if self.add_own(&mut found, (begin, last.as_ref()), &key, limit) {
                        break 'partitions;
                    }
                    self.observe(version);
                    let value = match self.writes.get(&*key) {
                        Some(write) => write.over(Some(&value)),
                        None => Some(value),
                    };
                    if !self.writes.is_empty() {
                        last = Some(key.clone());
                    }
                    if let Some(value) = value {
                        found.push((key, value));
                        if found.len() == limit {
                            break 'partitions;
                        }
                    }
                }
                from = chunk.next;
                if from.is_none() {
                    break;
                }
            }
        }
        if found.len() < limit {
            self.add_own(&mut found, (begin, last.as_ref()), end, limit);
        }
        if track {
            // A full page says nothing about the keys behind its last one.
            let covered = match found.last() {
                Some((key, _)) if found.len() == limit => key.iter().copied().chain([0]).collect(),
                _ => end.into(),
            };
            self.scans.push(Scan {
                begin: begin.into(),
                end: covered,
                horizons,
            });
        }
        Ok(found)
    }

    /// Add own writes in a range without any committed entry. It starts at the
    /// given key, or behind the other one. Returns whether that filled the page.
    fn add_own(
        &self,
        found: &mut Vec<KeyValue>,
        (begin, last): (&[u8], Option<&Bytes>),
        end: &[u8],
        limit: usize,
    ) -> bool {
        let begin = last.map_or(Bound::Included(begin), |last| Bound::Excluded(&**last));
        let (Bound::Included(first) | Bound::Excluded(first)) = begin else {
            return false;
        };
        if self.writes.is_empty() || first >= end {
            return false;
        }
        for (key, write) in self.writes.range::<[u8], _>((begin, Bound::Excluded(end))) {
            if let Some(value) = write.over(None) {
                found.push((Bytes::copy_from_slice(key), value));
                if found.len() == limit {
                    return true;
                }
            }
        }
        false
    }

    fn put(&mut self, key: &[u8], write: Write) -> Result<()> {
        let value = match &write {
            Write::Set(value) | Write::Max(value) => value.len(),
            Write::Clear => 0,
        };
        if key.is_empty() || key.len() > MAX_KEY || value > MAX_VALUE {
            return Err(invalid("unsupported key or value size"));
        }
        let size = self.size + log::OPERATION + key.len() + value;
        if size > MAX_TRANSACTION {
            return Err(invalid("transaction too large"));
        }
        self.size = size;
        let write = match (write, self.writes.get(key)) {
            // Keep the first operation's independence of the committed value.
            (Write::Max(value), Some(Write::Set(old))) => Write::Set(value.max(old.clone())),
            (Write::Max(value), Some(Write::Max(old))) => Write::Max(value.max(old.clone())),
            (Write::Max(value), Some(Write::Clear)) => Write::Set(value),
            (write, _) => write,
        };
        self.writes.insert(key.into(), write);
        Ok(())
    }

    /// Lock every partition that the reads and writes touched. All callers
    /// lock in index order, so they cannot deadlock.
    fn lock<'a>(&self, tables: &'a Tables) -> Guards<'a> {
        let mut touched: Vec<(usize, bool)> = Vec::with_capacity(4);
        let mut touch = |partition: usize, write: bool| match touched
            .iter_mut()
            .find(|(index, _)| *index == partition)
        {
            Some((_, exclusive)) => *exclusive |= write,
            None => touched.push((partition, write)),
        };
        for key in self.writes.keys() {
            touch(tables.index(key), true);
        }
        for (key, _) in &self.gets {
            touch(tables.index(key), false);
        }
        for scan in &self.scans {
            for (partition, _) in &scan.horizons {
                touch(*partition, false);
            }
        }
        touched.sort_unstable();
        Guards(
            touched
                .into_iter()
                .map(|(partition, write)| {
                    let guard = if write {
                        Guard::Write(tables.write(partition))
                    } else {
                        Guard::Read(tables.read(partition))
                    };
                    (partition, guard)
                })
                .collect(),
        )
    }

    fn check(&self, tables: &Tables, guards: &Guards<'_>) -> Result<()> {
        let gets = self.gets.iter().all(|(key, horizon)| {
            let table = guards.table(tables.index(key));
            table.is_current(key, *horizon)
        });
        let scans = self.scans.iter().all(|scan| {
            scan.horizons.iter().all(|(partition, horizon)| {
                let table = guards.table(*partition);
                table.is_range_current(&scan.begin, &scan.end, *horizon)
            })
        });
        if gets && scans {
            Ok(())
        } else {
            tables.conflicts.fetch_add(1, Ordering::Relaxed);
            Err(conflict())
        }
    }

    async fn durable(&self, position: u64) -> Result<()> {
        match &self.kv.log {
            Some(log) => log.durable(position).await,
            None => Ok(()),
        }
    }

    async fn current(&self) -> Result<()> {
        match (&self.kv.log, &self.kv.backup) {
            (Some(log), _) => log.current(self.observed).await,
            (None, Some(backup)) => backup.settle(self.observed).await,
            (None, None) => Ok(()),
        }
    }

    /// Returns the log position to wait for.
    fn apply(&mut self) -> Result<u64> {
        if self.kv.backup.is_some() && !self.writes.is_empty() {
            return Err(backup::unavailable(
                "this server is not the metadata primary",
            ));
        }
        let tables = Arc::clone(&self.kv.tables);
        let record = match &self.kv.log {
            Some(_) if !self.writes.is_empty() => log::encode(&self.writes, self.size),
            _ => Vec::new(),
        };
        if let Some(log) = &self.kv.log
            && !self.writes.is_empty()
        {
            log.check_writable()?;
        }
        let mut guards = self.lock(&tables);
        self.check(&tables, &guards)?;
        if self.writes.is_empty() {
            return Ok(self.observed);
        }
        let version = match &self.kv.log {
            Some(log) => log.append(&record)?,
            None => tables.sequence.fetch_add(1, Ordering::Relaxed) + 1,
        };
        let mut at = 0;
        for (key, write) in std::mem::take(&mut self.writes) {
            // Both the writes and the guards are in partition order.
            while guards.0[at].0 != tables.index(&key) {
                at += 1;
            }
            let Guard::Write(table) = &mut guards.0[at].1 else {
                unreachable!("written partitions are locked exclusively");
            };
            table.apply(version, key, write);
        }
        // All reads precede this commit in the log.
        Ok(version)
    }
}

impl Transaction for PartitionedTransaction {
    async fn get(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        self.read(key, true).await
    }

    async fn peek(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        self.read(key, false).await
    }

    async fn scan(&mut self, range: Range<&[u8]>, limit: usize) -> Result<Vec<KeyValue>> {
        self.read_range(range, limit, true).await
    }

    async fn peek_scan(&mut self, range: Range<&[u8]>, limit: usize) -> Result<Vec<KeyValue>> {
        self.read_range(range, limit, false).await
    }

    fn set(&mut self, key: &[u8], value: Bytes) -> Result<()> {
        self.put(key, Write::Set(value))
    }

    fn clear(&mut self, key: &[u8]) -> Result<()> {
        self.put(key, Write::Clear)
    }

    fn max(&mut self, key: &[u8], value: Bytes) -> Result<()> {
        self.put(key, Write::Max(value))
    }

    async fn validate(&mut self) -> Result<()> {
        {
            let tables = Arc::clone(&self.kv.tables);
            let guards = self.lock(&tables);
            self.check(&tables, &guards)?;
        }
        self.current().await
    }

    async fn settle(&mut self) -> Result<()> {
        self.current().await
    }

    async fn commit(mut self) -> Result<()> {
        let writes = !self.writes.is_empty();
        let position = self.apply()?;
        if writes {
            self.durable(position).await
        } else {
            self.current().await
        }
    }
}
