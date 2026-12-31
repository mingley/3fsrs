//! POSIX metadata operations as transactions on a [`TransactionalKv`].
//!
//! A [`MetaStore`] keeps nothing that another instance would need. Any number
//! of them can serve one KV store at the same time.
//!
//! Every operation runs in one transaction and starts over after a conflict.
//! An error is only reported once the reads that led to it are confirmed as
//! current. Path components above the last directory are read one after the
//! other, as in a local file system. A concurrent rename of a distant ancestor
//! therefore may or may not affect an operation.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use threefs_core::{
    ChainTableId, ChainTableVersion, InodeId, Result, StatusCode, ThreeFsError, UserInfo,
};
use threefs_proto::services::{
    Access, Acl, Caller, ChainSelection, DirectoryData, FilesystemStats, IMMUTABLE, Inode,
    InodeData, Layout, PERMISSION_BITS, ROOT_INODE, STICKY,
};

use crate::kv::{Transaction, TransactionalKv, conflict, prefix_end};

mod attributes;
mod collect;
mod file;
mod keys;
mod migrate;
mod namespace;
mod rename;
mod resolve;
mod service;
#[cfg(test)]
mod tests;

pub use collect::Collected;

/// Microseconds since the Unix epoch.
pub trait WallClock: Send + Sync + 'static {
    fn now_micros(&self) -> i64;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl WallClock for SystemClock {
    fn now_micros(&self) -> i64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(after) => i64::try_from(after.as_micros()).unwrap_or(i64::MAX),
            Err(before) => i64::try_from(before.duration().as_micros()).map_or(i64::MIN, |t| -t),
        }
    }
}

/// Current chain tables, from which new files get their chains.
pub trait ChainTables: Send + Sync + 'static {
    /// Current version and number of chains of a table.
    fn table(&self, id: ChainTableId) -> Option<(ChainTableVersion, u32)>;
}

/// One table that never changes.
#[derive(Debug, Clone, Copy)]
pub struct FixedChains {
    pub table: ChainTableId,
    pub version: ChainTableVersion,
    pub chains: u32,
}

impl ChainTables for FixedChains {
    fn table(&self, id: ChainTableId) -> Option<(ChainTableVersion, u32)> {
        (id == self.table).then_some((self.version, self.chains))
    }
}

/// What metadata needs from chunk storage. All calls can be repeated safely.
pub trait FileStorage: Send + Sync + 'static {
    /// The end of the furthest byte stored for this file, on any chain of its
    /// stripe, or zero without any chunks. The recorded length can be shorter.
    fn length(&self, file: &Inode) -> impl Future<Output = Result<u64>> + Send;

    /// Remove every chunk of this file, or of all files in a directory that
    /// [holds blobs](Inode::holds_blobs). An error leaves the rest for later.
    fn remove(&self, file: &Inode) -> impl Future<Output = Result<()>> + Send;

    /// Whether there is any file in a directory of blobs.
    fn holds_blobs(&self, directory: &Inode) -> impl Future<Output = Result<bool>> + Send;

    fn stats(&self) -> impl Future<Output = Result<FilesystemStats>> + Send;
}

/// Fails every request. Everything that needs no storage still works.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoStorage;

fn no_storage<T>() -> Result<T> {
    Err(error(
        StatusCode::Unavailable,
        "the metadata service has no storage client",
    ))
}

impl FileStorage for NoStorage {
    async fn length(&self, _file: &Inode) -> Result<u64> {
        no_storage()
    }

    async fn remove(&self, _file: &Inode) -> Result<()> {
        no_storage()
    }

    async fn holds_blobs(&self, _directory: &Inode) -> Result<bool> {
        no_storage()
    }

    async fn stats(&self) -> Result<FilesystemStats> {
        no_storage()
    }
}

#[derive(Debug, Clone)]
pub struct StoreOptions {
    /// Time between losing the last name and losing the data. A client has to
    /// report the files it has open more often than this, to keep them longer.
    pub removal_delay: Duration,
    /// A client that has not called `KeepAlive` for this long loses its write
    /// sessions.
    pub session_timeout: Duration,
    /// How long a repeated request is recognized. Clients must not retry one
    /// after this time.
    pub request_memory: Duration,
    /// Most directories to check before a recursive removal by a user other
    /// than root. Larger trees are refused.
    pub recursive_check: usize,
    /// Attempts per operation before a conflict is reported.
    pub attempts: u32,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            removal_delay: Duration::from_secs(300),
            session_timeout: Duration::from_secs(900),
            request_memory: Duration::from_secs(600),
            recursive_check: 65536,
            attempts: 1000,
        }
    }
}

/// IDs reserved by one transaction.
const ID_BLOCK: u64 = 4096;
const MAX_SYMLINKS: usize = 40;
const MAX_LINKS: u32 = 65535;

struct Shared<K, S> {
    kv: K,
    storage: S,
    chains: Box<dyn ChainTables>,
    clock: Box<dyn WallClock>,
    options: StoreOptions,
    ids: Mutex<Range<u64>>,
    next_chain: AtomicU32,
    conflicts: AtomicU64,
    garbage_slot: AtomicU8,
    opened: Mutex<Opened>,
}

/// Files that clients reported as open. Only the server that removes data needs
/// this. After a change of the server, clients report again.
#[derive(Default)]
struct Opened {
    /// The end of each report's validity.
    files: HashMap<InodeId, i64>,
    /// Until then, some clients may not have reported here yet.
    unknown_until: i64,
}

/// Clones share everything.
pub struct MetaStore<K, S>(Arc<Shared<K, S>>);

impl<K, S> Clone for MetaStore<K, S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

pub(crate) fn error(code: StatusCode, message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(code, message)
}

fn invalid(message: &str) -> ThreeFsError {
    error(StatusCode::InvalidArgument, message)
}

fn missing(message: &str) -> ThreeFsError {
    error(StatusCode::NotFound, message)
}

fn denied(message: &str) -> ThreeFsError {
    error(StatusCode::PermissionDenied, message)
}

/// Run a transaction until it neither conflicts nor rests on stale reads.
/// `write` commits. `read` only waits until the result is durable.
macro_rules! transact {
    ($store:expr, $finish:ident, |$txn:ident| $body:expr) => {{
        let mut attempts = 0;
        loop {
            let mut $txn = $store.0.kv.begin().await?;
            let result = $body.await;
            if let Some(value) = $store.$finish($txn, result, &mut attempts).await? {
                break Ok::<_, ThreeFsError>(value);
            }
        }
    }};
}
use transact;

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

/// Move a timestamp forward even if the clock did not advance.
fn advance(time: &mut i64, now: i64) {
    *time = now.max(time.saturating_add(1));
}

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    /// Attach to a store, and create the root directory if it is empty. Its
    /// template then is `layout`. An existing store keeps its own.
    pub async fn open(
        kv: K,
        storage: S,
        chains: impl ChainTables,
        clock: impl WallClock,
        layout: Layout,
        options: StoreOptions,
    ) -> Result<Self> {
        layout.validate()?;
        let now = clock.now_micros();
        let store = Self(Arc::new(Shared {
            kv,
            storage,
            chains: Box::new(chains),
            clock: Box::new(clock),
            options,
            ids: Mutex::new(0..0),
            // Instances that start together should not pick the same chains.
            next_chain: AtomicU32::new(now as u32),
            conflicts: AtomicU64::new(0),
            garbage_slot: AtomicU8::new(0),
            opened: Mutex::default(),
        }));
        transact!(store, write, |txn| store.format(&mut txn, &layout, now))?;
        Ok(store)
    }

    async fn format(&self, txn: &mut K::Transaction, layout: &Layout, now: i64) -> Result<()> {
        match txn.get(&keys::FORMAT).await? {
            Some(version) if version[..] == [keys::VERSION] => return Ok(()),
            Some(_) => {
                return Err(error(
                    StatusCode::VersionMismatch,
                    "unsupported metadata format",
                ));
            }
            None => {}
        }
        txn.set(&keys::FORMAT, Bytes::from_static(&[keys::VERSION]))?;
        let root = Inode {
            id: ROOT_INODE,
            acl: Acl {
                uid: threefs_core::Uid(0),
                gid: threefs_core::Gid(0),
                mode: 0o755,
                iflags: 0,
            },
            links: 1,
            accessed: now,
            modified: now,
            changed: now,
            data: InodeData::Directory(DirectoryData {
                parent: ROOT_INODE,
                name: Bytes::new(),
                layout: layout.clone(),
                lock: None,
            }),
        };
        put_inode(txn, &root)
    }

    /// Transactions that had to start over, for monitoring.
    #[must_use]
    pub fn conflicts(&self) -> u64 {
        self.0.conflicts.load(Ordering::Relaxed)
    }

    fn now(&self) -> i64 {
        self.0.clock.now_micros()
    }

    async fn retry(&self, attempts: &mut u32, error: ThreeFsError) -> Result<()> {
        if error.code() != StatusCode::TransactionConflict {
            return Err(error);
        }
        self.0.conflicts.fetch_add(1, Ordering::Relaxed);
        *attempts += 1;
        if *attempts >= self.0.options.attempts {
            return Err(error);
        }
        tokio::task::yield_now().await;
        Ok(())
    }

    async fn write<T>(
        &self,
        mut txn: K::Transaction,
        result: Result<T>,
        attempts: &mut u32,
    ) -> Result<Option<T>> {
        let outcome = match result {
            Ok(value) => txn.commit().await.map(|()| value),
            Err(error) if error.code() == StatusCode::TransactionConflict => Err(error),
            Err(error) => txn.validate().await.and(Err(error)),
        };
        match outcome {
            Ok(value) => Ok(Some(value)),
            Err(error) => self.retry(attempts, error).await.map(|()| None),
        }
    }

    async fn read<T>(
        &self,
        mut txn: K::Transaction,
        result: Result<T>,
        attempts: &mut u32,
    ) -> Result<Option<T>> {
        let outcome = match result {
            Ok(value) => txn.settle().await.map(|()| value),
            Err(error) if error.code() == StatusCode::TransactionConflict => Err(error),
            Err(error) => txn.validate().await.and(Err(error)),
        };
        match outcome {
            Ok(value) => Ok(Some(value)),
            Err(error) => self.retry(attempts, error).await.map(|()| None),
        }
    }

    /// A new inode ID in the partition slot of `near`, or in a pseudorandom
    /// one. Files stay with their directory. Directories spread out.
    async fn new_id(&self, near: Option<InodeId>) -> Result<InodeId> {
        let serial = loop {
            if let Some(serial) = self.0.ids.lock().expect("ID lock").next() {
                break serial;
            }
            let block = transact!(self, write, |txn| self.reserve_ids(&mut txn))?;
            // If two callers got here, one block goes unused.
            *self.0.ids.lock().expect("ID lock") = block;
        };
        let slot = match near {
            Some(near) => keys::slot(near),
            None => (serial.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 56) as u8,
        };
        Ok(InodeId(serial << 8 | u64::from(slot)))
    }

    async fn reserve_ids(&self, txn: &mut K::Transaction) -> Result<Range<u64>> {
        let next = match txn.get(&keys::NEXT_ID).await? {
            Some(bytes) => u64::from_be_bytes(
                bytes[..]
                    .try_into()
                    .map_err(|_| error(StatusCode::Internal, "malformed ID counter"))?,
            ),
            None => 1, // zero is the root's
        };
        let end = next + ID_BLOCK;
        if end >= 1 << 48 {
            return Err(error(StatusCode::Unavailable, "inode IDs exhausted"));
        }
        txn.set(&keys::NEXT_ID, Bytes::copy_from_slice(&end.to_be_bytes()))?;
        Ok(next..end)
    }

    /// Turn a template into the layout of one new file.
    fn assign_chains(&self, template: &Layout, inode: InodeId) -> Result<Layout> {
        template.validate()?;
        let (version, chains) = self
            .0
            .chains
            .table(template.table)
            .filter(|(_, chains)| *chains > 0)
            .ok_or_else(|| error(StatusCode::Unavailable, "chain table is not available"))?;
        let mut layout = template.clone();
        if template.is_template() {
            layout.table_version = version;
            layout.stripe_size = template.stripe_size.min(chains);
            let first = self
                .0
                .next_chain
                .fetch_add(layout.stripe_size, Ordering::Relaxed);
            layout.chains = ChainSelection::Range {
                first: first % chains + 1,
                seed: inode.get() | 1 << 63,
            };
        }
        layout.validate_file()?;
        Ok(layout)
    }
}

fn put_inode(txn: &mut impl Transaction, inode: &Inode) -> Result<()> {
    txn.set(&keys::inode(inode.id), inode.encode()?)
}

/// Load an inode for an update, or for a check that must hold at commit.
async fn load(txn: &mut impl Transaction, id: InodeId) -> Result<Option<Inode>> {
    let bytes = txn.get(&keys::inode(id)).await?;
    bytes.map(|bytes| Inode::decode(&bytes)).transpose()
}

async fn peek(txn: &mut impl Transaction, id: InodeId) -> Result<Option<Inode>> {
    let bytes = txn.peek(&keys::inode(id)).await?;
    bytes.map(|bytes| Inode::decode(&bytes)).transpose()
}

/// Changes of entries update the directory's times in a separate key, without
/// reading it. Concurrent changes in one directory then do not conflict.
fn touch(txn: &mut impl Transaction, directory: InodeId, now: i64) -> Result<()> {
    txn.max(&keys::times(directory), keys::ordered(now).to_vec().into())
}

/// Include the entry changes in the times that callers see.
async fn with_times(txn: &mut impl Transaction, mut inode: Inode) -> Result<Inode> {
    if matches!(inode.data, InodeData::Directory(_))
        && let Some(time) = txn.peek(&keys::times(inode.id)).await?
    {
        let time = keys::parse_ordered(&time)?;
        inode.modified = inode.modified.max(time);
        inode.changed = inode.changed.max(time);
    }
    Ok(inode)
}

/// Clients have to look at the inode, and then go to storage.
fn only_blobs() -> ThreeFsError {
    invalid("the files of this directory are known to storage only")
}

/// Checks before adding, removing or replacing an entry.
fn check_change(directory: &Inode, caller: &Caller, user: &UserInfo) -> Result<()> {
    let data = directory.directory()?;
    if directory.links == 0 {
        return Err(missing("the directory was removed"));
    }
    if directory.holds_blobs() {
        return Err(only_blobs());
    }
    directory.acl.check(user, Access::Write)?;
    directory.acl.check(user, Access::Execute)?;
    if directory.acl.iflags & IMMUTABLE != 0 {
        return Err(denied("the directory is immutable"));
    }
    if data.lock.is_some_and(|holder| holder != caller.client) {
        return Err(error(
            StatusCode::LockHeld,
            "another client locked the directory",
        ));
    }
    Ok(())
}

/// Checks before a name of `inode` in `directory` goes away.
fn check_removal(directory: &Inode, inode: &Inode, user: &UserInfo) -> Result<()> {
    let owner = user.is_root() || user.uid == inode.acl.uid || user.uid == directory.acl.uid;
    if directory.acl.mode & STICKY != 0 && !owner {
        return Err(denied("the directory is sticky and the entry not yours"));
    }
    if inode.acl.iflags & IMMUTABLE != 0 {
        return Err(denied("the inode is immutable"));
    }
    Ok(())
}

fn permissions(mode: u32) -> Result<u32> {
    if mode & !PERMISSION_BITS != 0 {
        return Err(invalid("mode has more than permission bits"));
    }
    Ok(mode)
}

/// All keys that start with `prefix`.
async fn scan_prefix(
    txn: &mut impl Transaction,
    prefix: &[u8],
    limit: usize,
) -> Result<Vec<crate::KeyValue>> {
    txn.scan(prefix..&prefix_end(prefix), limit).await
}
