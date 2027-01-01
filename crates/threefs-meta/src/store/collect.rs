//! Background work: removing data without a name, ending abandoned write
//! sessions and forgetting old requests.
//!
//! Every step can be repeated, and several servers can do the same work at
//! once. Chunks go before the inode that names them, so an interruption leaves
//! nothing behind that nobody knows about.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use tokio::task::JoinSet;

use threefs_core::ClientId;
use threefs_proto::services::{
    DirectoryEntry, EntryKind, KeepAlive, Lease, MAX_OPENED, PruneSessions, SessionRef,
};

use super::file::{Session, has_writer};
use super::migrate::copy_of;
use super::namespace::drop_directory;
use super::*;

/// Keys handled per scan and entries removed per transaction.
const PAGE: usize = 256;
/// Inodes removed at the same time. Most of the time goes to chunk storage.
const REMOVALS: usize = 64;
/// Storage that does not answer must not hold up sessions for longer.
const PATIENCE: Duration = Duration::from_secs(30);

/// What one round did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Collected {
    /// Files whose chunks and inode are gone, and other inodes without links.
    pub inodes: u64,
    pub directories: u64,
    /// Unlinked files that a client may still have open.
    pub in_use: u64,
    pub sessions: u64,
    pub requests: u64,
    /// Work left for the next round after an error, and the first such error.
    pub failed: u64,
    pub error: Option<ThreeFsError>,
}

impl Collected {
    pub(crate) fn add(&mut self, other: Self) {
        self.inodes += other.inodes;
        self.directories += other.directories;
        self.in_use += other.in_use;
        self.sessions += other.sessions;
        self.requests += other.requests;
        self.failed += other.failed;
        if self.error.is_none() {
            self.error = other.error;
        }
    }

    fn fail(&mut self, error: ThreeFsError) {
        self.failed += 1;
        self.error.get_or_insert(error);
    }
}

fn finished(removal: Option<std::result::Result<Collected, tokio::task::JoinError>>) -> Collected {
    let mut done = Collected::default();
    match removal {
        Some(Ok(removed)) => done = removed,
        Some(Err(_)) => done.fail(error(StatusCode::Internal, "removing a file failed")),
        None => {}
    }
    done
}

fn after(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    next.push(0);
    next
}

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    /// Do all background work that is due. A failure in one place does not
    /// stop the rest. An error is returned only if the KV store fails.
    pub async fn collect(&self) -> Result<Collected> {
        let mut done = Collected::default();
        for slot in 0..=u8::MAX {
            self.collect_requests(slot, &mut done).await?;
        }
        self.collect_sessions(&mut done).await?;
        let now = self.now();
        let forget = |opened: &mut Opened| opened.files.retain(|_, until| *until > now);
        forget(&mut self.0.opened.lock().expect("opened lock"));
        // Removing a directory makes its contents due, possibly in a slot
        // that was already visited.
        let start = Instant::now();
        loop {
            let before = done.directories;
            done.in_use = 0;
            for _ in 0..=u8::MAX {
                // The next round goes on where this one gives up.
                let slot = self.0.garbage_slot.fetch_add(1, Ordering::Relaxed);
                self.collect_garbage(slot, start, &mut done).await?;
                if done.failed > 0 && start.elapsed() > PATIENCE {
                    return Ok(done);
                }
            }
            if done.directories == before {
                return Ok(done);
            }
        }
    }

    /// Give clients time to report the files that they opened through an earlier
    /// server, before [`Self::collect`] removes any data.
    pub fn await_reports(&self) {
        let until = self
            .now()
            .saturating_add(micros(self.0.options.removal_delay));
        self.0.opened.lock().expect("opened lock").unknown_until = until;
    }

    fn may_be_open(&self, id: InodeId) -> bool {
        let opened = self.0.opened.lock().expect("opened lock");
        let until = opened.files.get(&id).copied().unwrap_or(i64::MIN);
        until.max(opened.unknown_until) > self.now()
    }

    async fn page(&self, begin: &[u8], end: &[u8]) -> Result<Vec<crate::KeyValue>> {
        let mut txn = self.0.kv.begin().await?;
        let page = txn.peek_scan(begin..end, PAGE).await?;
        txn.settle().await?;
        Ok(page)
    }

    async fn collect_garbage(&self, slot: u8, start: Instant, done: &mut Collected) -> Result<()> {
        let mut begin = keys::all_garbage(slot);
        let end = keys::garbage_until(slot, self.now().saturating_add(1));
        loop {
            let page = self.page(&begin, &end).await?;
            let mut removals = JoinSet::new();
            for (key, retired) in &page {
                let id = keys::parse_garbage(key)?;
                if removals.len() == REMOVALS {
                    done.add(finished(removals.join_next().await));
                }
                let (store, key, retired) = (self.clone(), key.clone(), retired.clone());
                removals.spawn(async move {
                    let mut done = Collected::default();
                    let removed = if retired.is_empty() {
                        store.remove_inode(id, &key, &mut done).await
                    } else {
                        store.remove_retired(&retired, &key).await
                    };
                    if let Err(error) = removed {
                        done.fail(error);
                    }
                    done
                });
            }
            while !removals.is_empty() {
                done.add(finished(removals.join_next().await));
            }
            if done.failed > 0 && start.elapsed() > PATIENCE {
                return Ok(());
            }
            match page.last() {
                Some((key, _)) if page.len() == PAGE => begin = after(key),
                _ => return Ok(()),
            }
        }
    }

    /// Even while the file is open. A reader that finds nothing in the old place
    /// looks for the new one.
    async fn remove_retired(&self, inode: &Bytes, key: &Bytes) -> Result<()> {
        self.0.storage.remove(&Inode::decode(inode)?).await?;
        transact!(self, write, |txn| async { txn.clear(key) })
    }

    async fn remove_inode(&self, id: InodeId, key: &Bytes, done: &mut Collected) -> Result<()> {
        let (inode, copy, in_use) = transact!(self, read, |txn| async {
            let inode = load(&mut txn, id).await?;
            let copy = match &inode {
                Some(inode) if inode.kind() == EntryKind::File => copy_of(&mut txn, inode).await?,
                _ => None,
            };
            Ok((inode, copy, has_writer(&mut txn, id, None).await?))
        })?;
        match inode {
            Some(inode) if inode.kind() == EntryKind::Directory => {
                if inode.holds_blobs() {
                    self.0.storage.remove(&inode).await?;
                }
                while !transact!(self, write, |txn| self.empty(&mut txn, id, key))? {}
                done.directories += 1;
            }
            Some(_) if in_use => done.in_use += 1,
            Some(inode) => {
                if inode.kind() == EntryKind::File {
                    if self.may_be_open(id) {
                        done.in_use += 1;
                        return Ok(());
                    }
                    self.0.storage.remove(&inode).await?;
                    if let Some(copy) = copy {
                        self.0.storage.remove(&copy).await?;
                    }
                }
                // Nothing can open or link an inode without links any more.
                transact!(self, write, |txn| async {
                    txn.clear(&keys::inode(id))?;
                    txn.clear(&keys::migration(id))?;
                    txn.clear(key)
                })?;
                done.inodes += 1;
            }
            None => transact!(self, write, |txn| async { txn.clear(key) })?,
        }
        Ok(())
    }

    /// Remove one page of entries of a detached directory. Subdirectories
    /// become garbage of their own. Returns whether the directory is gone.
    async fn empty(&self, txn: &mut K::Transaction, id: InodeId, key: &Bytes) -> Result<bool> {
        let now = self.now();
        let page = scan_prefix(txn, &keys::entry(id, b""), PAGE).await?;
        for (name, value) in &page {
            let entry = DirectoryEntry::decode(value)?;
            txn.clear(name)?;
            // Two names in one page can share an inode, and this read then
            // includes the first removal.
            let inode = load(txn, entry.inode).await?.ok_or_else(conflict)?;
            if entry.kind == EntryKind::Directory {
                self.detach(txn, inode, now)?;
            } else {
                self.unlink(txn, inode, now)?;
            }
        }
        if page.len() < PAGE {
            drop_directory(txn, id)?;
            txn.clear(key)?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn collect_requests(&self, slot: u8, done: &mut Collected) -> Result<()> {
        let oldest = self
            .now()
            .saturating_sub(micros(self.0.options.request_memory));
        let mut begin = keys::requests(slot);
        let end = prefix_end(&begin);
        loop {
            let page = self.page(&begin, &end).await?;
            let mut old = Vec::new();
            for (key, value) in &page {
                if keys::parse_ordered(value.get(..8).unwrap_or_default())? < oldest {
                    old.push(key);
                }
            }
            if !old.is_empty() {
                transact!(self, write, |txn| async {
                    old.iter().try_for_each(|key| txn.clear(key))
                })?;
                done.requests += old.len() as u64;
            }
            match page.last() {
                Some((key, _)) if page.len() == PAGE => begin = after(key),
                _ => return Ok(()),
            }
        }
    }

    async fn collect_sessions(&self, done: &mut Collected) -> Result<()> {
        let now = self.now();
        let timeout = micros(self.0.options.session_timeout);
        let mut leases = HashMap::new();
        for slot in 0..=u8::MAX {
            let prefix = keys::leases(slot);
            let mut begin = prefix.clone();
            loop {
                let page = self.page(&begin, &prefix_end(&prefix)).await?;
                for (key, value) in &page {
                    let client = key
                        .get(prefix.len()..)
                        .and_then(|id| id.try_into().ok())
                        .ok_or_else(|| error(StatusCode::Internal, "malformed key"))?;
                    let client = ClientId(u128::from_be_bytes(client));
                    let until = keys::parse_ordered(value)?;
                    leases.insert(client, until);
                    // Its sessions still count from their own start.
                    if until.saturating_add(timeout) < now {
                        transact!(self, write, |txn| self.forget_lease(&mut txn, client, now))?;
                    }
                }
                match page.last() {
                    Some((key, _)) if page.len() == PAGE => begin = after(key),
                    _ => break,
                }
            }
        }
        for slot in 0..=u8::MAX {
            let mut begin = keys::all_sessions(slot);
            let end = prefix_end(&begin);
            loop {
                let page = self.page(&begin, &end).await?;
                for (key, value) in &page {
                    let (inode, session) = keys::parse_session(key)?;
                    let Session { client, opened } = Session::decode(value)?;
                    let until = leases.get(&client).copied().unwrap_or(i64::MIN);
                    if until.max(opened.saturating_add(timeout)) >= now {
                        continue;
                    }
                    let reference = SessionRef { inode, session };
                    let ended = transact!(self, write, |txn| self.end_session(
                        &mut txn,
                        client,
                        &reference,
                        Some(now)
                    ));
                    match ended {
                        Ok(ended) => done.sessions += u64::from(ended),
                        Err(error) => done.fail(error),
                    }
                }
                match page.last() {
                    Some((key, _)) if page.len() == PAGE => begin = after(key),
                    _ => break,
                }
            }
        }
        Ok(())
    }

    async fn forget_lease(
        &self,
        txn: &mut K::Transaction,
        client: ClientId,
        now: i64,
    ) -> Result<()> {
        let key = keys::lease(client);
        if let Some(until) = txn.get(&key).await?
            && keys::parse_ordered(&until)? < now
        {
            txn.clear(&key)?;
        }
        Ok(())
    }

    /// End a session without its client. With `expired`, do so only if the
    /// client has not renewed its lease in the meantime.
    async fn end_session(
        &self,
        txn: &mut K::Transaction,
        client: ClientId,
        reference: &SessionRef,
        expired: Option<i64>,
    ) -> Result<bool> {
        let key = keys::session(reference.inode, reference.session);
        let Some(session) = txn.get(&key).await? else {
            return Ok(false);
        };
        if Session::decode(&session)?.client != client {
            return Err(denied("the session belongs to another client"));
        }
        if let Some(now) = expired
            && let Some(until) = txn.get(&keys::lease(client)).await?
            && keys::parse_ordered(&until)? >= now
        {
            return Ok(false);
        }
        if let Some(mut inode) = load(txn, reference.inode).await? {
            // The client may have written without a sync.
            let before = inode.data.clone();
            self.settle(&mut inode).await?;
            if inode.data != before {
                let now = self.now();
                inode.modified = inode.modified.max(now);
                advance(&mut inode.changed, now);
                put_inode(txn, &inode)?;
            }
        }
        txn.clear(&key)?;
        Ok(true)
    }

    pub(super) async fn prune_in(
        &self,
        txn: &mut K::Transaction,
        request: &PruneSessions,
    ) -> Result<()> {
        for reference in &request.sessions {
            self.end_session(txn, request.client, reference, None)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn keep_alive_in(
        &self,
        txn: &mut K::Transaction,
        request: &KeepAlive,
    ) -> Result<Lease> {
        if request.opened.len() > MAX_OPENED {
            return Err(invalid("too many opened files in one request"));
        }
        let timeout = self.0.options.session_timeout;
        let until = self.now().saturating_add(micros(timeout));
        let until = Bytes::copy_from_slice(&keys::ordered(until));
        txn.max(&keys::lease(request.client), until)?;
        Ok(Lease {
            timeout_micros: micros(timeout) as u64,
            opened_micros: micros(self.0.options.removal_delay) as u64,
        })
    }

    /// Only after the commit of the same request, which a server that does not
    /// remove data cannot make.
    pub(super) fn note_opened(&self, files: &[InodeId]) {
        let delay = micros(self.0.options.removal_delay);
        let until = self.now().saturating_add(delay);
        let mut opened = self.0.opened.lock().expect("opened lock");
        opened.files.extend(files.iter().map(|&id| (id, until)));
    }
}
