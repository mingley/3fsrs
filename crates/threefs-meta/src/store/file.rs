//! Opening files, write sessions and file lengths.
//!
//! The length in an inode is what writers last published. Every write is
//! covered by its writer's next sync or close, or by storage when the session
//! ends without one. A truncation raises `truncate_version`, so a length from
//! before it is recognized and checked against storage. Storage alone does not
//! know about a hole at the end of a file. Reading it can therefore only raise
//! a length.

use threefs_core::ClientId;
use threefs_proto::services::{
    CloseFile, CreateFile, EntryKind, FileData, OpenFile, OpenedFile, PathAt, SET_UID, SyncFile,
    VersionedLength,
};

use super::namespace::{is_retry, opened};
use super::resolve::{Place, follow, resolve};
use super::*;

pub(super) struct Session {
    pub(super) client: ClientId,
    pub(super) opened: i64,
}

impl Session {
    fn encode(&self) -> Bytes {
        let mut bytes = self.client.get().to_be_bytes().to_vec();
        bytes.extend_from_slice(&keys::ordered(self.opened));
        bytes.into()
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        let (client, opened) = bytes
            .split_first_chunk()
            .ok_or_else(|| error(StatusCode::Internal, "malformed session"))?;
        Ok(Self {
            client: ClientId(u128::from_be_bytes(*client)),
            opened: keys::parse_ordered(opened)?,
        })
    }
}

/// What to do to an existing file besides reading its inode.
struct Opening<'a> {
    caller: &'a Caller,
    access: Access,
    truncate: bool,
    session: Option<u128>,
}

impl Opening<'_> {
    fn check(&self) -> Result<()> {
        if self.access == Access::Execute {
            return Err(invalid("files open for reading or writing"));
        }
        if self.access.writes() != self.session.is_some() {
            return Err(invalid("write access needs a session, and only it"));
        }
        if self.truncate && !self.access.writes() {
            return Err(invalid("truncation needs write access"));
        }
        Ok(())
    }
}

/// What a sync or close reports.
struct Report {
    written: Option<VersionedLength>,
    truncated: Option<VersionedLength>,
    accessed: Option<i64>,
    modified: Option<i64>,
    lazy: bool,
}

fn put_session(
    txn: &mut impl Transaction,
    file: InodeId,
    session: u128,
    client: ClientId,
    opened: i64,
) -> Result<()> {
    let value = Session { client, opened }.encode();
    txn.set(&keys::session(file, session), value)
}

async fn session_of(
    txn: &mut impl Transaction,
    file: InodeId,
    session: Option<u128>,
    client: ClientId,
) -> Result<Option<u128>> {
    let Some(session) = session else {
        return Ok(None);
    };
    let found = txn.get(&keys::session(file, session)).await?;
    let found = found.map(|bytes| Session::decode(&bytes)).transpose()?;
    Ok(found
        .is_some_and(|found| found.client == client)
        .then_some(session))
}

/// Whether the file has a write session other than `except`. Tracked, so that
/// a new one fails the commit.
pub(super) async fn has_writer(
    txn: &mut impl Transaction,
    file: InodeId,
    except: Option<u128>,
) -> Result<bool> {
    for (key, _) in scan_prefix(txn, &keys::sessions(file), 2).await? {
        if Some(keys::parse_session(&key)?.1) != except {
            return Ok(true);
        }
    }
    Ok(false)
}

fn expired() -> ThreeFsError {
    missing("the write session does not exist, open the file again")
}

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    pub(super) async fn open_in(
        &self,
        txn: &mut K::Transaction,
        request: &OpenFile,
    ) -> Result<OpenedFile> {
        let opening = Opening {
            caller: &request.caller,
            access: request.access,
            truncate: request.truncate,
            session: request.session,
        };
        opening.check()?;
        let user = request.caller.user();
        let inode = super::resolve::find(txn, &user, &request.path, true, true).await?;
        if inode.links == 0 {
            return Err(missing("the inode was removed"));
        }
        if inode.kind() == EntryKind::Directory {
            if request.access.writes() {
                return Err(error(StatusCode::IsDirectory, "is a directory"));
            }
            inode.acl.check(&user, Access::Read)?;
            return Ok(opened(with_times(txn, inode).await?, false, false));
        }
        if request.directory {
            return Err(error(StatusCode::NotDirectory, "is not a directory"));
        }
        self.open_existing(txn, &opening, &user, inode).await
    }

    pub(super) async fn create_in(
        &self,
        txn: &mut K::Transaction,
        request: &CreateFile,
    ) -> Result<OpenedFile> {
        let caller = &request.caller;
        let opening = Opening {
            caller,
            access: request.access,
            truncate: request.truncate,
            session: request.session,
        };
        opening.check()?;
        let user = caller.user();
        let place = resolve(txn, &user, &request.path, !request.exclusive).await?;
        let Place::Name(place) = place else {
            let code = if request.exclusive {
                StatusCode::AlreadyExists
            } else {
                StatusCode::IsDirectory
            };
            return Err(error(code, "the path leads to a directory"));
        };
        if let Some(entry) = &place.entry {
            let retry = is_retry(entry, caller);
            if request.exclusive && !retry {
                return Err(error(StatusCode::AlreadyExists, "the name already exists"));
            }
            let inode = follow(txn, entry, true).await?;
            if place.directory {
                inode.directory()?;
            }
            if retry {
                // Created with all rights, whatever the mode says.
                if let Some(session) = request.session {
                    self.end_migration(txn, &inode).await?;
                    put_session(txn, inode.id, session, caller.client, self.now())?;
                }
                return Ok(opened(inode, true, false));
            }
            return self.open_existing(txn, &opening, &user, inode).await;
        }
        if place.directory {
            return Err(error(
                StatusCode::IsDirectory,
                "a file name cannot end in a slash",
            ));
        }
        let inherited = &place.parent.directory()?.layout;
        let data = InodeData::File(FileData {
            length: 0,
            truncate_version: 0,
            lazy_length: false,
            layout: request.layout.as_ref().unwrap_or(inherited).clone(),
        });
        let inode = self
            .insert(txn, caller, &user, &place, request.mode, data)
            .await?;
        if let Some(session) = request.session {
            put_session(txn, inode.id, session, caller.client, inode.changed)?;
        }
        Ok(opened(inode, true, false))
    }

    async fn open_existing(
        &self,
        txn: &mut K::Transaction,
        opening: &Opening<'_>,
        user: &UserInfo,
        mut inode: Inode,
    ) -> Result<OpenedFile> {
        let file = inode.file()?;
        let must_truncate = opening.truncate && (file.length > 0 || file.lazy_length);
        inode.acl.check(user, opening.access)?;
        if let Some(session) = opening.session {
            if inode.acl.iflags & IMMUTABLE != 0 {
                return Err(denied("the file is immutable"));
            }
            self.end_migration(txn, &inode).await?;
            let now = self.now();
            put_session(txn, inode.id, session, opening.caller.client, now)?;
            // Writes bypass this service, so the open has to take away the
            // privileges of a program that is about to change.
            let mode = attributes::without_privileges(inode.acl.mode);
            if !user.is_root() && mode != inode.acl.mode {
                debug_assert!(mode & SET_UID == 0);
                inode.acl.mode = mode;
                advance(&mut inode.changed, now);
                put_inode(txn, &inode)?;
            }
        }
        // A length of zero can still hide data of a writer that has not
        // synced. That writer goes on and is not cut off by this open.
        Ok(opened(inode, false, must_truncate))
    }

    pub(super) async fn sync_in(
        &self,
        txn: &mut K::Transaction,
        request: &SyncFile,
    ) -> Result<Inode> {
        if request.written.is_some() && request.truncated.is_some() {
            return Err(invalid("sync a write and a truncation separately"));
        }
        let caller = &request.caller;
        let near = PathAt::inode(request.inode);
        let mut inode = load(txn, request.inode)
            .await?
            .ok_or_else(|| missing("inode does not exist"))?;
        if request.truncated.is_some() && self.repeated(txn, caller, &near).await?.is_some() {
            return Ok(inode);
        }
        let report = Report {
            written: request.written.clone(),
            truncated: request.truncated.clone(),
            accessed: request.accessed,
            modified: request.modified,
            lazy: request.lazy,
        };
        let session = session_of(txn, inode.id, request.session, caller.client).await?;
        let writes = report.written.is_some() || report.truncated.is_some();
        if (writes || report.modified.is_some()) && session.is_none() {
            return Err(expired());
        }
        if session.is_none() {
            inode.acl.check(&caller.user(), Access::Read)?;
        }
        if self.publish(txn, &mut inode, &report, session).await? {
            put_inode(txn, &inode)?;
        }
        if report.truncated.is_some() {
            self.remember(txn, caller, &near, Bytes::new())?;
        }
        Ok(inode)
    }

    pub(super) async fn close_in(
        &self,
        txn: &mut K::Transaction,
        request: &CloseFile,
    ) -> Result<Inode> {
        let caller = &request.caller;
        let mut inode = load(txn, request.inode)
            .await?
            .ok_or_else(|| missing("inode does not exist"))?;
        let session = session_of(txn, inode.id, request.session, caller.client).await?;
        if session.is_none() && request.session.is_some() {
            let covered = match (&request.written, &inode.data) {
                (Some(written), InodeData::File(file)) => {
                    written.length <= file.length
                        && written.truncate_version <= file.truncate_version
                }
                _ => true,
            };
            return if covered { Ok(inode) } else { Err(expired()) };
        }
        if session.is_none() {
            if request.written.is_some() || request.modified.is_some() {
                return Err(invalid("only a write session can change a file"));
            }
            if request.accessed.is_some() {
                inode.acl.check(&caller.user(), Access::Read)?;
            }
        }
        let report = Report {
            written: request.written.clone(),
            truncated: None,
            accessed: request.accessed,
            modified: request.modified,
            // Others may still be writing into the last chunk.
            lazy: session.is_some()
                && inode.file().is_ok_and(|file| file.lazy_length)
                && has_writer(txn, inode.id, session).await?,
        };
        if self.publish(txn, &mut inode, &report, session).await? {
            put_inode(txn, &inode)?;
        }
        if let Some(session) = session {
            txn.clear(&keys::session(inode.id, session))?;
        }
        Ok(inode)
    }

    /// Apply a report to the inode. Returns whether it has to be stored.
    async fn publish(
        &self,
        txn: &mut K::Transaction,
        inode: &mut Inode,
        report: &Report,
        session: Option<u128>,
    ) -> Result<bool> {
        let before = inode.clone();
        if let Some(target) = &report.truncated {
            self.truncate(txn, inode, target, session).await?;
        } else if let Some(written) = &report.written {
            self.extend(inode, written, report.lazy).await?;
        }
        if session.is_some() && !report.lazy && inode.file()?.lazy_length {
            self.settle(inode).await?;
        }
        if inode.data != before.data || report.modified.is_some() {
            let now = self.now();
            // A client clock far in the future must not stick to the file.
            let sample = report.modified.unwrap_or(now).min(now);
            // Reports can arrive late and out of order, so the latest write
            // counts. But a time ahead of the last change was set by a user,
            // and a write after that change replaces it.
            let ahead = inode.modified > inode.changed;
            inode.modified = if ahead && sample > inode.changed {
                sample
            } else {
                inode.modified.max(sample)
            };
            advance(&mut inode.changed, now);
        }
        if let Some(accessed) = report.accessed {
            inode.accessed = inode.accessed.max(accessed.min(self.now()));
        }
        Ok(*inode != before)
    }

    async fn truncate(
        &self,
        txn: &mut K::Transaction,
        inode: &mut Inode,
        target: &VersionedLength,
        session: Option<u128>,
    ) -> Result<()> {
        let id = inode.id;
        let file = inode.file()?;
        let version = file.truncate_version;
        if target.truncate_version > version {
            return Err(invalid("truncate version from the future"));
        }
        let mut length = target.length;
        let shrinks = target.length < file.length || file.lazy_length;
        // Another writer may have added data behind the target meanwhile.
        if shrinks && (target.truncate_version < version || has_writer(txn, id, session).await?) {
            length = length.max(self.0.storage.length(inode).await?);
        }
        let file = inode.file_mut()?;
        file.length = length;
        if shrinks {
            file.truncate_version += 1;
            file.lazy_length = false;
        }
        Ok(())
    }

    async fn extend(&self, inode: &mut Inode, written: &VersionedLength, lazy: bool) -> Result<()> {
        let file = inode.file()?;
        if written.truncate_version > file.truncate_version {
            return Err(invalid("truncate version from the future"));
        }
        // Refuse offsets that no chunk can hold.
        file.layout.chunk_index(written.length.saturating_sub(1))?;
        if written.length <= file.length {
            return Ok(());
        }
        if written.truncate_version < file.truncate_version {
            // The write may have happened before or after the truncation.
            return self.settle(inode).await;
        }
        let last = |length: u64| file.layout.chunk_index(length.saturating_sub(1));
        let same_chunk = file.length > 0 && last(file.length)? == last(written.length)?;
        if lazy && file.lazy_length && same_chunk {
            return Ok(());
        }
        let file = inode.file_mut()?;
        file.length = written.length;
        file.lazy_length |= lazy;
        Ok(())
    }

    /// Make the length exact, given that no write is in flight that a later
    /// sync would not report.
    pub(super) async fn settle(&self, inode: &mut Inode) -> Result<()> {
        let stored = self.0.storage.length(inode).await?;
        let file = inode.file_mut()?;
        file.length = file.length.max(stored);
        file.lazy_length = false;
        Ok(())
    }
}
