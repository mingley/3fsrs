//! Changing attributes, directory locks, listings and canonical paths.

use threefs_proto::services::{
    AbsolutePath, DirectoryEntry, DirectoryPage, EntryKind, HUGE_FILE, ListDirectory, ListedEntry,
    LockAction, LockDirectory, MAX_PAGE, RealPath, SET_GID, SET_UID, SetAttributes, SetTime,
};

use super::namespace::may_set_group;
use super::resolve::{find, follow};
use super::*;

/// Stop filling a page before the reply could exceed the RPC limit.
const PAGE_BYTES: usize = 4 << 20;

/// Drop the bits that let a program run with the rights of its owner or
/// group. Without group execution, set-group-ID has another meaning.
pub(super) fn without_privileges(mode: u32) -> u32 {
    let group = if mode & 0o010 != 0 { SET_GID } else { 0 };
    mode & !(SET_UID | group)
}

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    pub(super) async fn set_attributes_in(
        &self,
        txn: &mut K::Transaction,
        request: &SetAttributes,
    ) -> Result<Inode> {
        let user = request.caller.user();
        let mut inode = find(txn, &user, &request.path, request.follow, true).await?;
        self.check_attributes(&inode, request, &user)?;
        let now = self.now();
        let directory = inode.kind() == EntryKind::Directory;
        if directory && request.modified.is_some() {
            // An explicit time also replaces a later one of an entry change.
            inode = with_times(txn, inode).await?;
            txn.get(&keys::times(inode.id)).await?;
            txn.clear(&keys::times(inode.id))?;
        }
        if let Some(mode) = request.mode {
            inode.acl.mode = mode;
            if !may_set_group(&user, request.gid.unwrap_or(inode.acl.gid)) {
                inode.acl.mode &= !SET_GID;
            }
        } else if (request.uid.is_some() || request.gid.is_some())
            && inode.kind() == EntryKind::File
        {
            inode.acl.mode = without_privileges(inode.acl.mode);
        }
        inode.acl.uid = request.uid.unwrap_or(inode.acl.uid);
        inode.acl.gid = request.gid.unwrap_or(inode.acl.gid);
        inode.acl.iflags = request.iflags.unwrap_or(inode.acl.iflags);
        let time = |set: SetTime| match set {
            SetTime::Now => now,
            SetTime::At(time) => time,
        };
        inode.accessed = request.accessed.map_or(inode.accessed, time);
        inode.modified = request.modified.map_or(inode.modified, time);
        if let Some(layout) = &request.layout {
            inode.directory_mut()?.layout = layout.clone();
        }
        advance(&mut inode.changed, now);
        put_inode(txn, &inode)?;
        with_times(txn, inode).await
    }

    fn check_attributes(
        &self,
        inode: &Inode,
        request: &SetAttributes,
        user: &UserInfo,
    ) -> Result<()> {
        let (root, owner) = (user.is_root(), user.uid == inode.acl.uid);
        if inode.links == 0 && inode.kind() == EntryKind::Directory {
            return Err(missing("the directory was removed"));
        }
        if let Some(iflags) = request.iflags {
            if iflags & !(IMMUTABLE | HUGE_FILE) != 0 {
                return Err(invalid("unsupported inode flags"));
            }
            let changed = iflags ^ inode.acl.iflags;
            if !root && !(owner && changed & !HUGE_FILE == 0) {
                return Err(denied("only root may change this inode flag"));
            }
        }
        let unlocks = request.iflags.is_some_and(|flags| flags & IMMUTABLE == 0);
        let others = request.uid.is_some()
            || request.gid.is_some()
            || request.mode.is_some()
            || request.accessed.is_some()
            || request.modified.is_some()
            || request.layout.is_some();
        if inode.acl.iflags & IMMUTABLE != 0 && others && !unlocks {
            return Err(denied("the inode is immutable"));
        }
        if let Some(mode) = request.mode {
            permissions(mode)?;
            if inode.kind() == EntryKind::Symlink {
                return Err(invalid("a symlink has no mode of its own"));
            }
            if !root && !owner {
                return Err(denied("only the owner may change the mode"));
            }
        }
        if !root && request.uid.is_some_and(|uid| uid != inode.acl.uid) {
            return Err(denied("only root may change the owner"));
        }
        if !root
            && (request.uid.is_some() || request.gid.is_some())
            && !(owner && request.gid.is_none_or(|gid| user.in_group(gid)))
        {
            return Err(denied("only the owner may pick one of their groups"));
        }
        let times = [request.accessed, request.modified];
        if times.iter().flatten().next().is_some() && !root && !owner {
            if times.iter().flatten().any(|time| *time != SetTime::Now) {
                return Err(denied("only the owner may set a time"));
            }
            inode.acl.check(user, Access::Write)?;
        }
        if let Some(layout) = &request.layout {
            inode.directory()?;
            if inode.holds_blobs() {
                return Err(only_blobs());
            }
            inode.acl.check(user, Access::Write)?;
            layout.validate()?;
        }
        Ok(())
    }

    pub(super) async fn lock_in(
        &self,
        txn: &mut K::Transaction,
        request: &LockDirectory,
    ) -> Result<()> {
        let mut inode = load(txn, request.inode)
            .await?
            .ok_or_else(|| missing("inode does not exist"))?;
        inode.acl.check(&request.caller.user(), Access::Write)?;
        let links = inode.links;
        if inode.holds_blobs() {
            return Err(only_blobs());
        }
        let directory = inode.directory_mut()?;
        if links == 0 {
            return Err(missing("the directory was removed"));
        }
        let own = Some(request.caller.client);
        let next = match request.action {
            LockAction::Take if directory.lock.is_none() || directory.lock == own => own,
            LockAction::Release if directory.lock == own => None,
            LockAction::Release if directory.lock.is_none() => {
                return Err(missing("the directory is not locked"));
            }
            LockAction::Take | LockAction::Release => {
                return Err(error(StatusCode::LockHeld, "another client has the lock"));
            }
            LockAction::Seize => own,
            LockAction::Clear => None,
        };
        if directory.lock != next {
            directory.lock = next;
            put_inode(txn, &inode)?;
        }
        Ok(())
    }

    pub(super) async fn list_in(
        &self,
        txn: &mut K::Transaction,
        request: &ListDirectory,
    ) -> Result<DirectoryPage> {
        let user = request.caller.user();
        let directory = find(txn, &user, &request.path, true, false).await?;
        directory.directory()?;
        if directory.holds_blobs() {
            return Err(only_blobs());
        }
        directory.acl.check(&user, Access::Read)?;
        if request.attributes {
            directory.acl.check(&user, Access::Execute)?;
        }
        let limit = match request.limit {
            0 => MAX_PAGE,
            limit => limit.min(MAX_PAGE),
        } as usize;
        let mut begin = keys::entry(directory.id, &request.after);
        if !request.after.is_empty() {
            begin.push(0);
        }
        let end = prefix_end(&keys::entry(directory.id, b""));
        let found = txn.peek_scan(&begin..&end, limit + 1).await?;
        let mut page = DirectoryPage {
            entries: Vec::with_capacity(found.len().min(limit)),
            more: found.len() > limit,
        };
        let mut bytes = 0;
        for (key, value) in found.into_iter().take(limit) {
            if bytes > PAGE_BYTES {
                page.more = true;
                break;
            }
            let entry = DirectoryEntry::decode(&value)?;
            let attributes = if request.attributes {
                let inode = follow(txn, &entry, false).await?;
                let inode = with_times(txn, inode).await?;
                bytes += inode.encode()?.len();
                Some(inode)
            } else {
                None
            };
            bytes += key.len() + 32;
            page.entries.push(ListedEntry {
                name: key.slice(keys::NAME..),
                inode: entry.inode,
                kind: entry.kind,
                attributes,
            });
        }
        Ok(page)
    }

    pub(super) async fn real_path_in(
        &self,
        txn: &mut K::Transaction,
        request: &RealPath,
    ) -> Result<AbsolutePath> {
        let user = request.caller.user();
        let (mut directory, file) =
            match super::resolve::resolve(txn, &user, &request.path, true).await? {
                super::resolve::Place::Itself(inode) => (inode, None),
                super::resolve::Place::Name(name) => {
                    if name.entry.is_none() {
                        return Err(missing("no such file or directory"));
                    }
                    (name.parent, Some(name.name))
                }
            };
        let mut names: Vec<Bytes> = file.into_iter().collect();
        while directory.id != ROOT_INODE {
            let data = directory.directory()?;
            if directory.links == 0 {
                return Err(missing("the directory was removed"));
            }
            names.push(data.name.clone());
            directory = load(txn, data.parent).await?.ok_or_else(conflict)?;
        }
        let mut path = Vec::new();
        for name in names.iter().rev() {
            path.push(b'/');
            path.extend_from_slice(name);
        }
        if path.is_empty() {
            path.push(b'/');
        }
        Ok(AbsolutePath { path: path.into() })
    }
}
