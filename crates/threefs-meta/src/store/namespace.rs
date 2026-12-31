//! Creating and removing names.

use threefs_core::Gid;
use threefs_proto::services::{
    DirectoryEntry, EntryKind, MAX_PATH, MakeDirectory, MakeLink, MakeSpecial, MakeSymlink,
    OpenedFile, PathAt, RemoveEntry, RemoveKind, SET_GID,
};

use super::resolve::{Name, Place, find, follow, resolve};
use super::*;

fn exists() -> ThreeFsError {
    error(StatusCode::AlreadyExists, "the name already exists")
}

/// Whether this entry is the work of an earlier attempt of the same request.
pub(super) fn is_retry(entry: &DirectoryEntry, caller: &Caller) -> bool {
    caller.request != 0 && entry.request == mark(caller)
}

/// What an entry keeps of its request. Different clients can count their
/// requests from the same number, so the client is mixed in.
fn mark(caller: &Caller) -> u128 {
    const ODD: u128 = 0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835;
    if caller.request == 0 {
        return 0;
    }
    caller.client.get().wrapping_mul(ODD) ^ caller.request
}

/// The group and mode of a new inode. In a set-group-ID directory it gets the
/// directory's group, and a subdirectory also the bit.
fn new_acl(parent: &Inode, caller: &Caller, user: &UserInfo, mode: u32, kind: EntryKind) -> Acl {
    let mut acl = Acl {
        uid: caller.uid,
        gid: caller.gid,
        mode,
        iflags: 0,
    };
    if parent.acl.mode & SET_GID != 0 {
        acl.gid = parent.acl.gid;
        if kind == EntryKind::Directory {
            acl.mode |= SET_GID;
        }
    }
    if kind != EntryKind::Directory && !may_set_group(user, acl.gid) {
        acl.mode &= !SET_GID;
    }
    acl
}

/// Whether the user may create programs that run with this group.
pub(super) fn may_set_group(user: &UserInfo, group: Gid) -> bool {
    user.is_root() || user.in_group(group)
}

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    /// Add an inode and its entry. The caller has resolved the name and found
    /// it free.
    pub(super) async fn insert(
        &self,
        txn: &mut K::Transaction,
        caller: &Caller,
        user: &UserInfo,
        place: &Name,
        mode: u32,
        data: InodeData,
    ) -> Result<Inode> {
        check_change(&place.parent, caller, user)?;
        let now = self.now();
        let directory = matches!(data, InodeData::Directory(_) | InodeData::Blobs(_));
        let near = (!directory).then_some(place.parent.id);
        let mut inode = Inode {
            id: self.new_id(near).await?,
            acl: Acl {
                uid: caller.uid,
                gid: caller.gid,
                mode: permissions(mode)?,
                iflags: 0,
            },
            links: 1,
            accessed: now,
            modified: now,
            changed: now,
            data,
        };
        inode.acl = new_acl(&place.parent, caller, user, mode, inode.kind());
        match &mut inode.data {
            InodeData::File(file) => {
                file.layout = self.assign_chains(&file.layout, inode.id)?;
            }
            InodeData::Blobs(directory) => {
                // Each blob picks its chain by its name.
                let mut layout = directory.layout.clone();
                (layout.progressive_quota, layout.progressive_growth) = (0, 0);
                directory.layout = self.assign_chains(&layout, inode.id)?;
            }
            _ => {}
        }
        put_inode(txn, &inode)?;
        put_entry(txn, caller, place, &inode)?;
        touch(txn, place.parent.id, now)?;
        Ok(inode)
    }

    /// Create something other than a regular file, or recognize a retry.
    async fn make(
        &self,
        txn: &mut K::Transaction,
        caller: &Caller,
        path: &PathAt,
        mode: u32,
        data: InodeData,
    ) -> Result<Inode> {
        let user = caller.user();
        let place = resolve(txn, &user, path, false).await?;
        let Place::Name(place) = place else {
            return Err(exists());
        };
        if let Some(entry) = &place.entry {
            if is_retry(entry, caller) {
                return follow(txn, entry, true).await;
            }
            return Err(exists());
        }
        if place.directory {
            return Err(missing("only a directory can have a trailing slash"));
        }
        self.insert(txn, caller, &user, &place, mode, data).await
    }

    pub(super) async fn directory_in(
        &self,
        txn: &mut K::Transaction,
        request: &MakeDirectory,
    ) -> Result<Inode> {
        if let Some(layout) = &request.layout {
            layout.validate()?;
        }
        let user = request.caller.user();
        if request.recursive {
            // The transaction sees its own new directories.
            let path = &request.path.path;
            let end = path.iter().rposition(|&byte| byte != b'/').unwrap_or(0);
            for at in 1..end {
                if path[at] != b'/' || path[at - 1] == b'/' {
                    continue;
                }
                let above = PathAt::new(request.path.parent, path.slice(..at));
                if let Place::Name(place) = resolve(txn, &user, &above, true).await?
                    && place.entry.is_none()
                {
                    self.subdirectory(txn, request, &user, &place, false)
                        .await?;
                }
            }
        }
        let place = resolve(txn, &user, &request.path, false).await?;
        let Place::Name(place) = place else {
            return Err(exists());
        };
        match &place.entry {
            Some(entry) if is_retry(entry, &request.caller) => follow(txn, entry, true).await,
            Some(_) => Err(exists()),
            None => {
                self.subdirectory(txn, request, &user, &place, request.blobs)
                    .await
            }
        }
    }

    async fn subdirectory(
        &self,
        txn: &mut K::Transaction,
        request: &MakeDirectory,
        user: &UserInfo,
        place: &Name,
        blobs: bool,
    ) -> Result<Inode> {
        let inherited = &place.parent.directory()?.layout;
        let data = DirectoryData {
            parent: place.parent.id,
            name: place.name.clone(),
            layout: request.layout.as_ref().unwrap_or(inherited).clone(),
            lock: None,
        };
        let data = if blobs {
            InodeData::Blobs(data)
        } else {
            InodeData::Directory(data)
        };
        self.insert(txn, &request.caller, user, place, request.mode, data)
            .await
    }

    pub(super) async fn symlink_in(
        &self,
        txn: &mut K::Transaction,
        request: &MakeSymlink,
    ) -> Result<Inode> {
        if request.target.is_empty() || request.target.contains(&0) {
            return Err(invalid("symlink target is empty or has a zero byte"));
        }
        if request.target.len() > MAX_PATH {
            return Err(error(StatusCode::NameTooLong, "symlink target is too long"));
        }
        let data = InodeData::Symlink(request.target.clone());
        self.make(txn, &request.caller, &request.path, 0o777, data)
            .await
    }

    pub(super) async fn special_in(
        &self,
        txn: &mut K::Transaction,
        request: &MakeSpecial,
    ) -> Result<Inode> {
        let data = InodeData::Special(request.kind);
        self.make(txn, &request.caller, &request.path, request.mode, data)
            .await
    }

    pub(super) async fn link_in(
        &self,
        txn: &mut K::Transaction,
        request: &MakeLink,
    ) -> Result<Inode> {
        let user = request.caller.user();
        let Place::Name(place) = resolve(txn, &user, &request.path, false).await? else {
            return Err(exists());
        };
        if let Some(entry) = &place.entry {
            if is_retry(entry, &request.caller) {
                return follow(txn, entry, true).await;
            }
            return Err(exists());
        }
        if place.directory {
            return Err(missing("only a directory can have a trailing slash"));
        }
        let mut inode = find(txn, &user, &request.existing, request.follow, true).await?;
        if inode.links == 0 {
            return Err(missing("the inode was removed"));
        }
        if inode.kind() == EntryKind::Directory {
            return Err(error(StatusCode::IsDirectory, "cannot link a directory"));
        }
        if inode.acl.iflags & IMMUTABLE != 0 {
            return Err(denied("the inode is immutable"));
        }
        if inode.links >= MAX_LINKS {
            return Err(error(StatusCode::TooManyLinks, "too many links"));
        }
        check_change(&place.parent, &request.caller, &user)?;
        let now = self.now();
        inode.links += 1;
        advance(&mut inode.changed, now);
        put_inode(txn, &inode)?;
        put_entry(txn, &request.caller, &place, &inode)?;
        touch(txn, place.parent.id, now)?;
        Ok(inode)
    }

    pub(super) async fn remove_in(
        &self,
        txn: &mut K::Transaction,
        request: &RemoveEntry,
    ) -> Result<()> {
        let caller = &request.caller;
        if self.repeated(txn, caller, &request.path).await?.is_some() {
            return Ok(());
        }
        let user = caller.user();
        let place = resolve(txn, &user, &request.path, false).await?.name()?;
        let entry = place
            .entry
            .as_ref()
            .ok_or_else(|| missing("no such file or directory"))?;
        if request.expected.is_some_and(|id| id != entry.inode) {
            return Err(missing("the name leads to another inode"));
        }
        let inode = follow(txn, entry, true).await?;
        check_change(&place.parent, caller, &user)?;
        check_removal(&place.parent, &inode, &user)?;
        let directory = inode.kind() == EntryKind::Directory;
        if directory && request.kind == RemoveKind::File {
            return Err(error(StatusCode::IsDirectory, "is a directory"));
        }
        if !directory && (request.kind == RemoveKind::Directory || place.directory) {
            return Err(error(StatusCode::NotDirectory, "is not a directory"));
        }
        let now = self.now();
        txn.clear(&keys::entry(place.parent.id, &place.name))?;
        touch(txn, place.parent.id, now)?;
        if !directory {
            self.unlink(txn, inode, now)?;
        } else if request.kind == RemoveKind::Recursive {
            self.check_tree(txn, &inode, &user).await?;
            self.detach(txn, inode, now)?;
        } else {
            self.drop_empty(txn, inode, now).await?;
        }
        self.remember(txn, caller, &request.path, Bytes::new())
    }

    /// Remove a directory that lost its entry, unless there is something in it.
    pub(super) async fn drop_empty(
        &self,
        txn: &mut K::Transaction,
        inode: Inode,
        now: i64,
    ) -> Result<()> {
        let empty = if inode.holds_blobs() {
            !self.0.storage.holds_blobs(&inode).await?
        } else {
            is_empty(txn, inode.id).await?
        };
        if !empty {
            return Err(error(StatusCode::NotEmpty, "directory is not empty"));
        }
        if inode.holds_blobs() {
            // A client may just be adding one.
            return self.detach(txn, inode, now);
        }
        drop_directory(txn, inode.id)
    }

    /// Leave a directory that lost its entry to the collector, contents
    /// included. Clients look at a directory of blobs only now and then, and
    /// have the removal delay to notice.
    pub(super) fn detach(
        &self,
        txn: &mut K::Transaction,
        mut inode: Inode,
        now: i64,
    ) -> Result<()> {
        inode.links = 0;
        let due = if inode.holds_blobs() {
            now.saturating_add(micros(self.0.options.removal_delay))
        } else {
            now
        };
        txn.set(&keys::garbage(inode.id, due), Bytes::new())?;
        put_inode(txn, &inode)
    }

    /// Take one link away, and leave an inode without links to the collector.
    pub(super) fn unlink(
        &self,
        txn: &mut K::Transaction,
        mut inode: Inode,
        now: i64,
    ) -> Result<()> {
        inode.links -= 1;
        advance(&mut inode.changed, now);
        if inode.links == 0 {
            let due = now.saturating_add(micros(self.0.options.removal_delay));
            txn.set(&keys::garbage(inode.id, due), Bytes::new())?;
        }
        put_inode(txn, &inode)
    }

    /// The user must be able to empty every directory of the tree. Changes
    /// during this walk do not fail the removal.
    async fn check_tree(
        &self,
        txn: &mut K::Transaction,
        top: &Inode,
        user: &UserInfo,
    ) -> Result<()> {
        if user.is_root() {
            return Ok(());
        }
        let mut left = self.0.options.recursive_check;
        let mut pending = vec![top.clone()];
        while let Some(directory) = pending.pop() {
            left = left.checked_sub(1).ok_or_else(|| {
                invalid("too many directories to check, remove parts of the tree first")
            })?;
            if directory.acl.iflags & IMMUTABLE != 0 {
                return Err(denied("the tree contains an immutable directory"));
            }
            directory.acl.check(user, Access::ReadWrite)?;
            directory.acl.check(user, Access::Execute)?;
            let end = prefix_end(&keys::entry(directory.id, b""));
            let mut begin = keys::entry(directory.id, b"");
            loop {
                let page = txn.peek_scan(&begin..&end, 1024).await?;
                for (_, entry) in &page {
                    let entry = DirectoryEntry::decode(entry)?;
                    let sticky = directory.acl.mode & STICKY != 0;
                    if (entry.kind == EntryKind::Directory || sticky)
                        && let Some(child) = peek(txn, entry.inode).await?
                    {
                        check_removal(&directory, &child, user)?;
                        if entry.kind == EntryKind::Directory {
                            pending.push(child);
                        }
                    }
                }
                let Some((last, _)) = page.last().filter(|_| page.len() == 1024) else {
                    break;
                };
                begin = last.to_vec();
                begin.push(0);
            }
        }
        Ok(())
    }

    /// The stored result of an earlier attempt of this request.
    pub(super) async fn repeated(
        &self,
        txn: &mut K::Transaction,
        caller: &Caller,
        path: &PathAt,
    ) -> Result<Option<Bytes>> {
        if caller.request == 0 {
            return Ok(None);
        }
        let key = keys::request(path.parent, caller.client, caller.request);
        Ok(txn.get(&key).await?.map(|bytes| bytes.slice(8..)))
    }

    /// Keep a result for `repeated`. For operations whose effect does not
    /// name the request that caused it.
    pub(super) fn remember(
        &self,
        txn: &mut K::Transaction,
        caller: &Caller,
        path: &PathAt,
        result: Bytes,
    ) -> Result<()> {
        if caller.request == 0 {
            return Ok(());
        }
        let mut value = keys::ordered(self.now()).to_vec();
        value.extend_from_slice(&result);
        let key = keys::request(path.parent, caller.client, caller.request);
        txn.set(&key, value.into())
    }
}

pub(super) fn put_entry(
    txn: &mut impl Transaction,
    caller: &Caller,
    place: &Name,
    inode: &Inode,
) -> Result<()> {
    let entry = DirectoryEntry {
        inode: inode.id,
        kind: inode.kind(),
        request: mark(caller),
    };
    txn.set(&keys::entry(place.parent.id, &place.name), entry.encode()?)
}

/// Tracked, so that a new entry fails the commit.
pub(super) async fn is_empty(txn: &mut impl Transaction, directory: InodeId) -> Result<bool> {
    let page = scan_prefix(txn, &keys::entry(directory, b""), 1).await?;
    Ok(page.is_empty())
}

pub(super) fn drop_directory(txn: &mut impl Transaction, id: InodeId) -> Result<()> {
    txn.clear(&keys::inode(id))?;
    txn.clear(&keys::times(id))
}

pub(super) fn opened(inode: Inode, created: bool, must_truncate: bool) -> OpenedFile {
    OpenedFile {
        inode,
        created,
        must_truncate,
    }
}
