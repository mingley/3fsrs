//! Moving, replacing and swapping names.

use threefs_proto::services::{EntryKind, RenameEntry, RenameKind};

use super::namespace::{drop_directory, is_empty, put_entry};
use super::resolve::{Name, follow, resolve};
use super::*;

impl<K: TransactionalKv, S: FileStorage> MetaStore<K, S> {
    pub(super) async fn rename_in(
        &self,
        txn: &mut K::Transaction,
        request: &RenameEntry,
    ) -> Result<Inode> {
        let caller = &request.caller;
        if let Some(moved) = self.repeated(txn, caller, &request.from).await? {
            return Inode::decode(&moved);
        }
        let user = caller.user();
        let from = resolve(txn, &user, &request.from, false).await?.name()?;
        let to = resolve(txn, &user, &request.to, false).await?.name()?;
        let source = from
            .entry
            .as_ref()
            .ok_or_else(|| missing("no such file or directory"))?;
        if request.expected.is_some_and(|id| id != source.inode) {
            return Err(missing("the name leads to another inode"));
        }
        if to.entry.is_some() && request.kind == RenameKind::NoReplace {
            return Err(error(StatusCode::AlreadyExists, "the new name exists"));
        }
        if to.entry.is_none() && request.kind == RenameKind::Exchange {
            return Err(missing("the other name does not exist"));
        }
        let mut moved = follow(txn, source, true).await?;
        if (from.directory || to.directory) && moved.kind() != EntryKind::Directory {
            return Err(error(StatusCode::NotDirectory, "is not a directory"));
        }
        // Two names of one inode, or twice the same name: nothing to do.
        if to.entry.as_ref().map(|entry| entry.inode) == Some(moved.id) {
            return with_times(txn, moved).await;
        }
        check_change(&from.parent, caller, &user)?;
        check_change(&to.parent, caller, &user)?;
        check_leaving(&from.parent, &to.parent, &moved, &user)?;
        let other = match &to.entry {
            Some(entry) => {
                let other = follow(txn, entry, true).await?;
                check_removal(&to.parent, &other, &user)?;
                Some(other)
            }
            None => None,
        };
        check_ancestors(txn, &to.parent, &moved).await?;

        let now = self.now();
        relocate(&mut moved, &to, now)?;
        put_inode(txn, &moved)?;
        put_entry(txn, caller, &to, &moved)?;
        match other {
            Some(mut other) if request.kind == RenameKind::Exchange => {
                check_leaving(&to.parent, &from.parent, &other, &user)?;
                check_ancestors(txn, &from.parent, &other).await?;
                relocate(&mut other, &from, now)?;
                put_inode(txn, &other)?;
                put_entry(txn, caller, &from, &other)?;
            }
            Some(other) => {
                // First, because the old name can be in the replaced directory.
                self.replace(txn, &moved, other, now).await?;
                txn.clear(&keys::entry(from.parent.id, &from.name))?;
            }
            None => txn.clear(&keys::entry(from.parent.id, &from.name))?,
        }
        touch(txn, from.parent.id, now)?;
        touch(txn, to.parent.id, now)?;
        let moved = with_times(txn, moved).await?;
        self.remember(txn, caller, &request.from, moved.encode()?)?;
        Ok(moved)
    }

    /// Drop what was behind the new name.
    async fn replace(
        &self,
        txn: &mut K::Transaction,
        moved: &Inode,
        other: Inode,
        now: i64,
    ) -> Result<()> {
        let directory = moved.kind() == EntryKind::Directory;
        if other.kind() != EntryKind::Directory {
            if directory {
                return Err(error(
                    StatusCode::NotDirectory,
                    "a directory cannot replace a file",
                ));
            }
            return self.unlink(txn, other, now);
        }
        if !directory {
            return Err(error(
                StatusCode::IsDirectory,
                "a file cannot replace a directory",
            ));
        }
        if !is_empty(txn, other.id).await? {
            return Err(error(StatusCode::NotEmpty, "the new name is not empty"));
        }
        drop_directory(txn, other.id)
    }
}

/// A directory that moves changes its own parent, so the user needs to be able
/// to write to it.
fn check_leaving(from: &Inode, to: &Inode, inode: &Inode, user: &UserInfo) -> Result<()> {
    check_removal(from, inode, user)?;
    if inode.kind() == EntryKind::Directory && from.id != to.id {
        inode.acl.check(user, Access::Write)?;
    }
    Ok(())
}

/// Refuse to move a directory below itself. The ancestors are tracked. Two
/// renames that would only together make a cycle therefore conflict.
async fn check_ancestors(
    txn: &mut impl Transaction,
    directory: &Inode,
    moved: &Inode,
) -> Result<()> {
    if moved.kind() != EntryKind::Directory {
        return Ok(());
    }
    let mut current = directory.clone();
    loop {
        if current.id == moved.id {
            return Err(invalid("cannot move a directory below itself"));
        }
        if current.links == 0 {
            return Err(missing("the directory was removed"));
        }
        if current.id == ROOT_INODE {
            return Ok(());
        }
        let parent = current.directory()?.parent;
        current = load(txn, parent).await?.ok_or_else(conflict)?;
    }
}

fn relocate(inode: &mut Inode, place: &Name, now: i64) -> Result<()> {
    if let InodeData::Directory(directory) = &mut inode.data {
        directory.parent = place.parent.id;
        directory.name = place.name.clone();
    }
    advance(&mut inode.changed, now);
    Ok(())
}
