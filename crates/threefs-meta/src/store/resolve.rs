//! Path resolution.

use std::collections::VecDeque;

use bytes::Bytes;
use threefs_core::{InodeId, Result, StatusCode, UserInfo};
use threefs_proto::services::{
    Access, DirectoryEntry, EntryKind, InodeData, MAX_NAME, MAX_PATH, PathAt, ROOT_INODE,
};

use super::*;

/// Where a path leads.
pub(super) enum Place {
    /// An inode without a name of its own in the path: an empty path, the
    /// root, or a path that ends in a dot component.
    Itself(Inode),
    Name(Name),
}

pub(super) struct Name {
    /// Tracked, so that a change of the directory fails the commit.
    pub(super) parent: Inode,
    pub(super) name: Bytes,
    /// Tracked, also if it does not exist.
    pub(super) entry: Option<DirectoryEntry>,
    /// The path ended in a slash, so it must lead to a directory.
    pub(super) directory: bool,
}

impl Place {
    /// The parent and name for creating, removing or moving an entry.
    pub(super) fn name(self) -> Result<Name> {
        match self {
            Self::Name(name) => Ok(name),
            Self::Itself(_) => Err(invalid("the path does not end in a name")),
        }
    }
}

fn components(path: &Bytes) -> Result<impl DoubleEndedIterator<Item = Bytes>> {
    if path.contains(&0) {
        return Err(invalid("path contains a zero byte"));
    }
    Ok(path
        .split(|&byte| byte == b'/')
        .filter(|name| !name.is_empty())
        .map(|name| path.slice_ref(name))
        .collect::<Vec<_>>()
        .into_iter())
}

/// Load the inode of an entry. The two are written together, so an entry that
/// leads nowhere means that they were read at different times.
pub(super) async fn follow(
    txn: &mut impl Transaction,
    entry: &DirectoryEntry,
    track: bool,
) -> Result<Inode> {
    let inode = if track {
        load(txn, entry.inode).await?
    } else {
        peek(txn, entry.inode).await?
    };
    inode.filter(|inode| inode.links > 0).ok_or_else(conflict)
}

/// Resolve all but the last component, and look that one up. `last` tells
/// whether to follow a symbolic link there.
pub(super) async fn resolve(
    txn: &mut impl Transaction,
    user: &UserInfo,
    at: &PathAt,
    last: bool,
) -> Result<Place> {
    if at.path.len() > MAX_PATH {
        return Err(error(StatusCode::NameTooLong, "path is too long"));
    }
    let mut rest: VecDeque<Bytes> = components(&at.path)?.collect();
    let mut directory = at.path.ends_with(b"/");
    let start = if at.path.starts_with(b"/") {
        ROOT_INODE
    } else {
        at.parent
    };
    let mut current = enter(txn, start, rest.len()).await?;
    let mut links = 0;
    while let Some(name) = rest.pop_front() {
        let data = current.directory()?;
        if current.links == 0 {
            return Err(missing("the directory was removed"));
        }
        current.acl.check(user, Access::Execute)?;
        if &name[..] == b"." {
            continue;
        }
        if &name[..] == b".." {
            current = enter(txn, data.parent, rest.len()).await?;
            continue;
        }
        if name.len() > MAX_NAME {
            return Err(error(StatusCode::NameTooLong, "name is too long"));
        }
        let key = keys::entry(current.id, &name);
        let end = rest.is_empty();
        let found = if end {
            txn.get(&key).await?
        } else {
            txn.peek(&key).await?
        };
        let entry = found
            .map(|bytes| DirectoryEntry::decode(&bytes))
            .transpose()?;
        let next = match &entry {
            None if end => None,
            None => {
                // Confirm the absence before anyone hears of it.
                txn.get(&key).await?;
                return Err(missing("a directory in the path does not exist"));
            }
            Some(entry) if end && !(entry.kind == EntryKind::Symlink && (last || directory)) => {
                None
            }
            Some(entry) => Some(follow(txn, entry, rest.len() == 1).await?),
        };
        let Some(next) = next else {
            return Ok(Place::Name(Name {
                parent: current,
                name,
                entry,
                directory,
            }));
        };
        let InodeData::Symlink(target) = &next.data else {
            current = next;
            continue;
        };
        links += 1;
        if links > MAX_SYMLINKS {
            return Err(error(StatusCode::TooManySymlinks, "too many symlinks"));
        }
        directory |= end && target.ends_with(b"/");
        for name in components(target)?.rev() {
            rest.push_front(name);
        }
        if target.starts_with(b"/") {
            current = enter(txn, ROOT_INODE, rest.len()).await?;
        } else if rest.len() == 1 {
            // Now this is the last directory, so its state matters.
            current = enter(txn, current.id, 1).await?;
        }
    }
    if directory {
        current.directory()?;
    }
    Ok(Place::Itself(current))
}

/// Load a starting point with `rest` components to go.
async fn enter(txn: &mut impl Transaction, id: InodeId, rest: usize) -> Result<Inode> {
    let inode = if rest <= 1 {
        load(txn, id).await?
    } else {
        peek(txn, id).await?
    };
    inode.ok_or_else(|| missing("inode does not exist"))
}

/// Resolve to an existing inode. `track` applies to the inode itself.
pub(super) async fn find(
    txn: &mut impl Transaction,
    user: &UserInfo,
    at: &PathAt,
    last: bool,
    track: bool,
) -> Result<Inode> {
    match resolve(txn, user, at, last).await? {
        Place::Itself(inode) => Ok(inode),
        Place::Name(name) => {
            let entry = name
                .entry
                .ok_or_else(|| missing("no such file or directory"))?;
            let inode = follow(txn, &entry, track).await?;
            if name.directory {
                inode.directory()?;
            }
            Ok(inode)
        }
    }
}
