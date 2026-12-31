//! One open file.
//!
//! A write goes to storage at once. What metadata still has to learn about it
//! is kept in [`Pending`] until a sync or close succeeds. Writes that failed
//! or were cancelled may have reached storage in part. The next sync then
//! takes the length from storage, so that no hidden data stays behind the end.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_core::{InodeId, Result, StatusCode, ThreeFsError, UserInfo};
use threefs_proto::services::{
    Access, CloseFile, Inode, MetaService, OpenFile, PathAt, SessionRef, SyncFile, VersionedLength,
};
use tokio::sync::{Mutex as AsyncMutex, RwLock};

use super::combine::Combiner;
use super::data::Plan;
use super::{FileData, FsClient, call, now};
use crate::codec::invalid;
use crate::store::FileStore;

/// Changes in storage that metadata does not know about.
#[derive(Debug, Clone, Default)]
struct Pending {
    /// End of the furthest completed write, with the oldest truncate version
    /// that one of the writes started from.
    written: Option<VersionedLength>,
    /// Truncate version before an update with an unknown outcome.
    uncertain: Option<u64>,
    modified: Option<i64>,
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.modified.is_none() && self.uncertain.is_none()
    }

    fn end(&self) -> u64 {
        self.written.as_ref().map_or(0, |written| written.length)
    }

    fn version(&self) -> Option<u64> {
        let written = self.written.as_ref().map(|w| w.truncate_version);
        written.into_iter().chain(self.uncertain).min()
    }

    fn merge(&mut self, other: Self) {
        self.written = match (self.written.take(), other.written) {
            (Some(a), Some(b)) => Some(VersionedLength {
                length: a.length.max(b.length),
                truncate_version: a.truncate_version.min(b.truncate_version),
            }),
            (a, b) => a.or(b),
        };
        self.uncertain = self.uncertain.into_iter().chain(other.uncertain).min();
        self.modified = self.modified.max(other.modified);
    }
}

struct State {
    /// The latest attributes that the service sent.
    inode: Inode,
    pending: Pending,
    /// Part of a report that has not been confirmed.
    reported: Pending,
    closed: bool,
}

impl State {
    fn version(&self) -> u64 {
        self.inode.file().map_or(0, |file| file.truncate_version)
    }

    fn adopt(&mut self, inode: Inode) {
        // Replies can overtake each other.
        if inode.changed >= self.inode.changed {
            self.inode = inode;
        }
    }

    /// The end of the file as far as this client knows.
    fn known_length(&self) -> u64 {
        let recorded = self.inode.file().map_or(0, |file| file.length);
        recorded.max(self.pending.end()).max(self.reported.end())
    }
}

/// A file opened by [`FsClient::open`]. All methods can run concurrently.
///
/// Close a file after writing to it. A drop leaves the rest to the client's
/// background work: data is safe, but the new length appears later.
pub struct File<M: MetaService + Send, S: FileStore> {
    fs: FsClient<M, S>,
    user: UserInfo,
    access: Access,
    session: Option<u128>,
    /// Replaced only while reading, after the file moved to another layout.
    data: Mutex<Arc<FileData>>,
    combiner: Combiner,
    state: Mutex<State>,
    /// Writes share it. Whatever depends on the end of the file excludes them.
    writes: RwLock<()>,
    /// Held while reporting, so that the confirmation of one report cannot
    /// clear what a later one still carries.
    reports: AsyncMutex<()>,
}

/// Marks a write as uncertain unless it completes.
struct Attempt<'a> {
    state: &'a Mutex<State>,
    version: u64,
    done: bool,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if !self.done {
            let mut state = self.state.lock().expect("file lock");
            state.pending.merge(Pending {
                written: None,
                uncertain: Some(self.version),
                modified: Some(now()),
            });
        }
    }
}

impl<M: MetaService + Send, S: FileStore + 'static> File<M, S> {
    pub(super) async fn new(
        fs: FsClient<M, S>,
        user: UserInfo,
        access: Access,
        session: Option<u128>,
        inode: Inode,
    ) -> Result<Self> {
        let data = match FileData::resolve(&inode, &fs.0.tables).await {
            Ok(data) => data,
            Err(error) => {
                fs.abandon(&inode, session);
                return Err(error);
            }
        };
        fs.count(inode.id);
        Ok(Self {
            fs,
            user,
            access,
            session,
            data: Mutex::new(Arc::new(data)),
            combiner: Combiner::default(),
            state: Mutex::new(State {
                inode,
                pending: Pending::default(),
                reported: Pending::default(),
                closed: false,
            }),
            writes: RwLock::new(()),
            reports: AsyncMutex::new(()),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("file lock")
    }

    fn data(&self) -> Arc<FileData> {
        Arc::clone(&self.data.lock().expect("data lock"))
    }

    /// Fails if writes of this session went to a place that the file has left.
    /// That takes a session that expired before.
    fn check_place(&self, inode: &Inode) -> Result<()> {
        if inode.file()?.layout.version == self.data().version() {
            return Ok(());
        }
        Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            "the file moved after its write session expired, and later writes are lost",
        ))
    }

    fn check(&self, access: Access) -> Result<()> {
        if self.state().closed {
            return Err(invalid("the file is closed"));
        }
        if self.access as u8 & access as u8 == 0 {
            return Err(ThreeFsError::new(
                StatusCode::PermissionDenied,
                format!("the file is not open for {access:?}"),
            ));
        }
        Ok(())
    }

    /// The latest attributes received, without a call to the service. The
    /// length includes completed writes of this handle.
    #[must_use]
    pub fn inode(&self) -> Inode {
        let state = self.state();
        let mut inode = state.inode.clone();
        if let Ok(file) = inode.file_mut() {
            file.length = state.known_length();
        }
        inode
    }

    /// The current length, including synced writes of other clients.
    pub async fn length(&self) -> Result<u64> {
        let id = self.state().inode.id;
        let found = self.fs.stat_inodes(vec![id]).await?.pop().flatten();
        let inode = found.ok_or_else(|| {
            ThreeFsError::new(StatusCode::NotFound, "the file was removed for good")
        })?;
        let truncated = {
            let mut state = self.state();
            state.adopt(inode);
            let version = state.version();
            let pending = [&state.pending, &state.reported];
            let truncated = pending
                .iter()
                .any(|part| part.version().is_some_and(|before| before < version));
            if !truncated {
                return Ok(state.known_length());
            }
            state.inode.file()?.length
        };
        // Someone cut the file since the unsynced writes.
        Ok(truncated.max(self.stored_length().await?))
    }

    async fn stored_length(&self) -> Result<u64> {
        let shared = &self.fs.0;
        self.data()
            .stored_length(&shared.store, shared.config.concurrency)
            .await
    }

    /// Read up to `len` bytes. A shorter result ends at the end of the file.
    pub async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.check(Access::Read)?;
        let shared = &self.fs.0;
        let limit = shared.config.concurrency;
        loop {
            let data = self.data();
            let known = self.state().known_length();
            let id = self.state().inode.id;
            // Storage can hold bytes of a write that is not complete, with
            // gaps between them.
            let reading = shared.growth.read(id);
            let certain = {
                let state = self.state();
                state.pending.end().max(state.reported.end())
            };
            let read = async |length| {
                let read = data.read(&shared.store, limit, offset, len, length);
                let mut outcome = read.await?;
                if outcome.sparse {
                    let reported = self.state().known_length();
                    let end = reading.limit(certain, reported).saturating_sub(offset);
                    let end = usize::try_from(end).unwrap_or(usize::MAX);
                    outcome.data.truncate(end);
                }
                Ok::<_, ThreeFsError>(outcome)
            };
            let outcome = read(known).await?;
            if !outcome.sparse {
                return Ok(outcome.data);
            }
            // A hole, the end of the file, or a place that the file has left.
            // Only the current attributes tell.
            let current = self.length().await?;
            let inode = self.state().inode.clone();
            if inode.file()?.layout.version != data.version() {
                if self.session.is_some() {
                    self.check_place(&inode)?;
                }
                let moved = FileData::resolve(&inode, &shared.tables).await?;
                *self.data.lock().expect("data lock") = Arc::new(moved);
                continue;
            }
            if current == known {
                return Ok(outcome.data);
            }
            return Ok(read(current).await?.data);
        }
    }

    /// Whether this file was opened through `fs`.
    pub(super) fn belongs_to(&self, fs: &FsClient<M, S>) -> bool {
        Arc::ptr_eq(&self.fs.0, &fs.0)
    }

    /// Prepare a read for [`FsClient::read_many`].
    pub(super) fn plan(&self, offset: u64, len: usize) -> Result<(Plan, u64)> {
        self.check(Access::Read)?;
        let plan = self.data().plan(offset, len)?;
        Ok((plan, self.state().known_length()))
    }

    /// Write all bytes. They are durable when this returns. The length is
    /// published by the next sync or close. Writes that wait for the same
    /// chunk go out as one update where their ranges touch.
    pub async fn write_at(&self, offset: u64, data: Bytes) -> Result<()> {
        let _shared = self.writes.read().await;
        self.check(Access::Write)?;
        self.write(offset, data).await
    }

    /// Write at the current end of the file and return that offset. Appends
    /// of one handle do not overlap. Appends of different handles can.
    pub async fn append(&self, data: Bytes) -> Result<u64> {
        let _exclusive = self.writes.write().await;
        self.check(Access::Write)?;
        let offset = self.length().await?;
        self.write(offset, data).await?;
        Ok(offset)
    }

    async fn write(&self, offset: u64, data: Bytes) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let end = offset.saturating_add(data.len() as u64);
        let mut attempt = Attempt {
            version: self.state().version(),
            state: &self.state,
            done: false,
        };
        let shared = &self.fs.0;
        let (inode, known) = {
            let state = self.state();
            (state.inode.id, state.known_length())
        };
        let grows = (end > known).then(|| shared.growth.write(inode, offset.max(known), end));
        self.data()
            .write_combined(
                &shared.store,
                &self.combiner,
                shared.config.concurrency,
                shared.config.stripe_from,
                offset,
                data,
            )
            .await?;
        attempt.done = true;
        if let Some(grows) = grows {
            grows.finish();
        }
        self.state().pending.merge(Pending {
            written: Some(VersionedLength {
                length: end,
                truncate_version: attempt.version,
            }),
            uncertain: None,
            modified: Some(now()),
        });
        Ok(())
    }

    /// Cut the file or extend it with zeros. Also publishes the new length.
    pub async fn truncate(&self, length: u64) -> Result<()> {
        let _exclusive = self.writes.write().await;
        let _report = self.reports.lock().await;
        self.check(Access::Write)?;
        let mut attempt = Attempt {
            version: self.state().version(),
            state: &self.state,
            done: false,
        };
        let shared = &self.fs.0;
        self.data()
            .truncate(&shared.store, shared.config.concurrency, length)
            .await?;
        let truncated = VersionedLength {
            length,
            truncate_version: attempt.version,
        };
        let inode = self.sync_file(None, Some(truncated), now(), false).await?;
        attempt.done = true;
        let mut state = self.state();
        state.adopt(inode);
        state.pending = Pending::default();
        state.reported = Pending::default();
        Ok(())
    }

    /// Give a range the value zero and free the chunks that lie inside it. The
    /// length stays, so nothing happens behind the end. If this fails, part of
    /// the range can be zero already.
    pub async fn punch(&self, offset: u64, len: u64) -> Result<()> {
        let _exclusive = self.writes.write().await;
        self.check(Access::Write)?;
        let length = self.length().await?;
        let end = offset.saturating_add(len).min(length);
        let size = u64::from(self.state().inode.file()?.layout.chunk_size);
        let mut whole = Vec::new();
        let mut at = offset;
        while at < end {
            let start = at - at % size;
            let next = end.min(start + size);
            // The last chunk also tells where the file ends.
            if at == start && next == start + size && next < length {
                whole.push(start);
            } else {
                let zeros = Bytes::from(vec![0; (next - at) as usize]);
                self.write(at, zeros).await?;
            }
            at = next;
        }
        if whole.is_empty() {
            return Ok(());
        }
        let shared = &self.fs.0;
        self.data()
            .discard(&shared.store, shared.config.concurrency, &whole)
            .await?;
        self.state().pending.merge(Pending {
            modified: Some(now()),
            ..Pending::default()
        });
        Ok(())
    }

    /// Publish the exact length of everything written so far.
    pub async fn sync(&self) -> Result<()> {
        self.report(false).await
    }

    /// Like [`Self::sync`], but cheaper for a file that grows in small steps.
    /// The service may record only that storage knows the exact length.
    pub async fn sync_lazy(&self) -> Result<()> {
        self.report(true).await
    }

    async fn report(&self, lazy: bool) -> Result<()> {
        let _report = self.reports.lock().await;
        if self.session.is_none() || self.state().closed {
            return Ok(());
        }
        let Some((written, modified)) = self.collect().await? else {
            let settled = self.state().inode.file().is_ok_and(|f| !f.lazy_length);
            if lazy || settled {
                return Ok(());
            }
            return self.confirm(self.sync_file(None, None, now(), false).await?);
        };
        self.confirm(self.sync_file(written, None, modified, lazy).await?)
    }

    fn confirm(&self, inode: Inode) -> Result<()> {
        let mut state = self.state();
        state.adopt(inode);
        state.reported = Pending::default();
        Ok(())
    }

    /// Move everything pending into the report, unless there is nothing. It
    /// stays there until the service confirms it, even across cancellation.
    async fn collect(&self) -> Result<Option<(Option<VersionedLength>, i64)>> {
        let report = {
            let mut state = self.state();
            let pending = std::mem::take(&mut state.pending);
            state.reported.merge(pending);
            state.reported.clone()
        };
        if report.is_empty() {
            return Ok(None);
        }
        let mut written = report.written.clone();
        if report.uncertain.is_some() {
            written = Some(VersionedLength {
                length: self.stored_length().await?.max(report.end()),
                truncate_version: report.version().unwrap_or(0),
            });
        }
        Ok(Some((written, report.modified.unwrap_or_else(now))))
    }

    async fn sync_file(
        &self,
        written: Option<VersionedLength>,
        truncated: Option<VersionedLength>,
        modified: i64,
        lazy: bool,
    ) -> Result<Inode> {
        let request = SyncFile {
            caller: self.fs.caller(&self.user),
            inode: self.state().inode.id,
            session: self.session,
            written,
            truncated,
            accessed: None,
            modified: Some(modified),
            lazy,
        };
        let inode = match call!(self.fs, sync_file, request.clone()) {
            Err(error) if error.code() == StatusCode::NotFound => {
                self.renew().await?;
                call!(self.fs, sync_file, request)?
            }
            result => result?,
        };
        self.check_place(&inode)?;
        Ok(inode)
    }

    /// Open an expired session again. Fails if the file is gone.
    async fn renew(&self) -> Result<()> {
        let request = OpenFile {
            caller: self.fs.caller(&self.user),
            path: PathAt::inode(self.state().inode.id),
            access: self.access,
            truncate: false,
            directory: false,
            session: self.session,
        };
        let opened = call!(self.fs, open_file, request)?;
        self.check_place(&opened.inode)
    }

    /// Publish everything and end the session. After an error, this can be
    /// called again. After success, all other operations fail.
    pub async fn close(&self) -> Result<()> {
        let _exclusive = self.writes.write().await;
        let _report = self.reports.lock().await;
        if self.state().closed {
            return Ok(());
        }
        if self.session.is_some() {
            let (written, modified) = match self.collect().await? {
                Some((written, modified)) => (written, Some(modified)),
                None => (None, None),
            };
            let request = CloseFile {
                caller: self.fs.caller(&self.user),
                inode: self.state().inode.id,
                session: self.session,
                written,
                accessed: None,
                modified,
            };
            let inode = match call!(self.fs, close_file, request.clone()) {
                Err(error) if error.code() == StatusCode::NotFound => {
                    self.renew().await?;
                    call!(self.fs, close_file, request)?
                }
                result => result?,
            };
            if modified.is_some() {
                self.check_place(&inode)?;
            }
            self.confirm(inode)?;
        }
        self.state().closed = true;
        Ok(())
    }
}

impl<M: MetaService + Send, S: FileStore> Drop for File<M, S> {
    fn drop(&mut self) {
        let state = self.state.get_mut().expect("file lock");
        self.fs.uncount(state.inode.id);
        if !state.closed {
            self.fs.abandon(&state.inode, self.session);
        }
    }
}

impl<M, S> FsClient<M, S> {
    /// Report this file as open from the next [`FsClient::maintain`] on.
    fn count(&self, inode: InodeId) {
        *self.opened().entry(inode).or_default() += 1;
    }

    fn uncount(&self, inode: InodeId) {
        if let Entry::Occupied(mut count) = self.opened().entry(inode) {
            *count.get_mut() -= 1;
            if *count.get() == 0 {
                count.remove();
            }
        }
    }

    fn opened(&self) -> std::sync::MutexGuard<'_, HashMap<InodeId, usize>> {
        self.0.opened.lock().expect("opened lock")
    }

    /// Let [`FsClient::maintain`] end a session. The service then takes the
    /// length from storage, which covers every write of this session.
    fn abandon(&self, inode: &Inode, session: Option<u128>) {
        if let Some(session) = session {
            let inode = inode.id;
            let mut orphans = self.0.orphans.lock().expect("orphan lock");
            orphans.push(SessionRef { inode, session });
        }
    }
}
