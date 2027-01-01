//! An ordered in-memory store with a shared durable log.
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
//! All data must fit in memory. A store belongs to one process. See [`Replica`]
//! for copies on other servers.

use std::collections::BTreeMap;
use std::ops::{Bound, Range};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use bytes::Bytes;
use threefs_core::{Result, StatusCode, ThreeFsError};

use crate::kv::{
    KeyValue, MAX_KEY, MAX_TRANSACTION, MAX_VALUE, Transaction, TransactionalKv, conflict,
};

mod backup;
mod checkpoint;
mod follower;
mod log;
mod replica;
#[cfg(test)]
mod tests;

use backup::Backup;
use log::Log;
pub use log::LogOptions;
pub use replica::{
    Arbiter, LocalArbiter, LogEnd, Replica, ReplicaNetwork, ReplicaOptions, TcpPeers, View,
    log_end, recovered_view,
};

type Key = Box<[u8]>;

#[derive(Debug, Clone)]
struct Entry {
    version: u64,
    value: Bytes,
}

#[derive(Default)]
struct Table {
    entries: BTreeMap<Key, Entry>,
    /// Version of the latest removal, for readers that see a key missing.
    removed: u64,
}

/// Keep the locks of busy partitions on different cache lines.
#[derive(Default)]
#[repr(align(128))]
struct Partition(RwLock<Table>);

struct Tables {
    partitions: Box<[Partition]>,
    /// Commit order without a log.
    sequence: AtomicU64,
}

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

impl Tables {
    fn new(partitions: usize) -> Result<Self> {
        if !partitions.is_power_of_two() || partitions > 256 {
            return Err(invalid("partitions must be a power of two up to 256"));
        }
        Ok(Self {
            partitions: (0..partitions).map(|_| Partition::default()).collect(),
            sequence: AtomicU64::new(0),
        })
    }

    fn index(&self, key: &[u8]) -> usize {
        usize::from(key.first().copied().unwrap_or(0)) * self.partitions.len() / 256
    }

    /// The partitions that keys in this nonempty range can belong to.
    fn span(&self, begin: &[u8], end: &[u8]) -> std::ops::RangeInclusive<usize> {
        // A one-byte bound excludes everything that starts with that byte.
        let last = match end {
            [first] => self.index(&[first.saturating_sub(1)]),
            _ => self.index(end),
        };
        self.index(begin)..=last
    }

    fn read(&self, partition: usize) -> RwLockReadGuard<'_, Table> {
        self.partitions[partition].0.read().expect("partition lock")
    }

    fn write(&self, partition: usize) -> RwLockWriteGuard<'_, Table> {
        self.partitions[partition]
            .0
            .write()
            .expect("partition lock")
    }
}

impl Table {
    fn apply(&mut self, version: u64, key: Key, write: Write) {
        match write {
            Write::Set(value) => {
                self.entries.insert(key, Entry { version, value });
            }
            Write::Clear => {
                self.entries.remove(&key);
                self.removed = version;
            }
            Write::Max(value) => {
                let entry = self.entries.entry(key).or_insert_with(|| Entry {
                    version,
                    value: Bytes::new(),
                });
                entry.version = version;
                if entry.value < value {
                    entry.value = value;
                }
            }
        }
    }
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
            tables: Arc::new(Tables::new(partitions)?),
            log: None,
            backup: None,
        })
    }

    /// Open or create a durable store. The partition count is not part of the
    /// format and can change at each open. Only one process at a time can have
    /// a directory open.
    pub fn open(root: &Path, partitions: usize, options: LogOptions) -> Result<Self> {
        let tables = Arc::new(Tables::new(partitions)?);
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

    #[cfg(test)]
    fn dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.tables.dump()
    }
}

#[cfg(test)]
impl Tables {
    fn dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        (0..self.partitions.len())
            .flat_map(|partition| {
                let table = self.read(partition);
                let pairs: Vec<_> = table
                    .entries
                    .iter()
                    .map(|(key, entry)| (key.to_vec(), entry.value.to_vec()))
                    .collect();
                pairs
            })
            .collect()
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
    seen: Vec<(Key, u64)>,
}

pub struct PartitionedTransaction {
    kv: PartitionedKv,
    gets: Vec<(Key, Option<u64>)>,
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
    fn read(&mut self, key: &[u8], track: bool) -> Option<Bytes> {
        let own = self.writes.get(key);
        // Only `Max` depends on the committed value underneath.
        if let Some(write @ (Write::Set(_) | Write::Clear)) = own {
            return write.over(None);
        }
        let table = self.kv.tables.read(self.kv.tables.index(key));
        let entry = table.entries.get(key);
        let version = entry.map(|entry| entry.version);
        self.observed = self.observed.max(version.unwrap_or(table.removed));
        let value = entry.map(|entry| entry.value.clone());
        drop(table);
        if track {
            self.gets.push((key.into(), version));
        }
        match own {
            Some(write) => write.over(value.as_ref()),
            None => value,
        }
    }

    fn read_range(&mut self, range: Range<&[u8]>, limit: usize, track: bool) -> Vec<KeyValue> {
        let (begin, end) = (range.start, range.end);
        let mut found = Vec::new();
        if begin >= end || limit == 0 {
            return found;
        }
        let bounds = (Bound::Included(begin), Bound::Excluded(end));
        let mut own = self.writes.range::<[u8], _>(bounds).peekable();
        let mut seen = Vec::new();
        let tables = &self.kv.tables;
        'partitions: for partition in tables.span(begin, end) {
            let table = tables.read(partition);
            self.observed = self.observed.max(table.removed);
            for (key, entry) in table.entries.range::<[u8], _>(bounds) {
                while let Some((other, write)) = own.next_if(|(other, _)| *other < key) {
                    if let Some(value) = write.over(None) {
                        found.push((Bytes::copy_from_slice(other), value));
                        if found.len() == limit {
                            break 'partitions;
                        }
                    }
                }
                self.observed = self.observed.max(entry.version);
                if track {
                    seen.push((key.clone(), entry.version));
                }
                let value = match own.next_if(|(other, _)| *other == key) {
                    Some((_, write)) => write.over(Some(&entry.value)),
                    None => Some(entry.value.clone()),
                };
                if let Some(value) = value {
                    found.push((Bytes::copy_from_slice(key), value));
                    if found.len() == limit {
                        break 'partitions;
                    }
                }
            }
        }
        if found.len() < limit {
            for (key, write) in own {
                if let Some(value) = write.over(None) {
                    found.push((Bytes::copy_from_slice(key), value));
                    if found.len() == limit {
                        break;
                    }
                }
            }
        }
        if track {
            // A full page says nothing about the keys behind its last one.
            let covered = match found.last() {
                Some((key, _)) if found.len() == limit => {
                    let mut next = key.to_vec();
                    next.push(0);
                    next.into()
                }
                _ => end.into(),
            };
            self.scans.push(Scan {
                begin: begin.into(),
                end: covered,
                seen,
            });
        }
        found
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
            for partition in tables.span(&scan.begin, &scan.end) {
                touch(partition, false);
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
        for (key, version) in &self.gets {
            let table = guards.table(tables.index(key));
            if table.entries.get(key).map(|entry| entry.version) != *version {
                return Err(conflict());
            }
        }
        for scan in &self.scans {
            let bounds = (Bound::Included(&*scan.begin), Bound::Excluded(&*scan.end));
            let current = tables
                .span(&scan.begin, &scan.end)
                .flat_map(|partition| guards.table(partition).entries.range::<[u8], _>(bounds))
                .map(|(key, entry)| (key, entry.version));
            if !current.eq(scan.seen.iter().map(|(key, version)| (key, *version))) {
                return Err(conflict());
            }
        }
        Ok(())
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
        Ok(self.read(key, true))
    }

    async fn peek(&mut self, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.read(key, false))
    }

    async fn scan(&mut self, range: Range<&[u8]>, limit: usize) -> Result<Vec<KeyValue>> {
        Ok(self.read_range(range, limit, true))
    }

    async fn peek_scan(&mut self, range: Range<&[u8]>, limit: usize) -> Result<Vec<KeyValue>> {
        Ok(self.read_range(range, limit, false))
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
