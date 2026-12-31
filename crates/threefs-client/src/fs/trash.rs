//! Files that someone can still get back for a while.
//!
//! `/trash/NAME` belongs to a user and holds buckets, directories such as
//! `7d-20260903_1430-20260910_1440`: a label, when the bucket began, and when
//! it can be deleted. Names and times are those of DeepSeek 3FS, so its tools
//! understand them. Moving a file there and back is an ordinary rename.

use std::time::Duration;

use bytes::Bytes;
use threefs_core::{Result, StatusCode, ThreeFsError, UserInfo};
use threefs_proto::services::{EntryKind, Inode, MetaService, PathAt, RemoveKind, RenameKind};

use super::{FsClient, now};
use crate::codec::invalid;
use crate::store::FileStore;

const TRASH: &str = "/trash";
const HOUR: i64 = 3600;
const DAY: i64 = 24 * HOUR;
/// A bucket takes what is thrown away in this many seconds.
const SLOT: i64 = 600;
/// The times in names are those of UTC+8.
const ZONE: i64 = 8 * HOUR;
/// Leaves room for a number after a name that is taken.
const LONGEST: usize = 200;

/// What [`FsClient::empty_trash`] did.
#[derive(Debug, Default)]
pub struct Emptied {
    /// Buckets that are gone.
    pub removed: Vec<String>,
    /// Buckets and users that could not be handled, and why.
    pub failed: Vec<(String, ThreeFsError)>,
}

/// Days since 1970 of a date in the Gregorian calendar.
fn days(year: i64, month: i64, day: i64) -> i64 {
    // Years that start in March have the leap day at their end.
    let year = if month <= 2 { year - 1 } else { year };
    let within = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    365 * year + year / 4 - year / 100 + year / 400 + within - 719_468
}

/// Like `20260903_1430`, of seconds since 1970.
fn stamp(seconds: i64) -> String {
    let local = seconds + ZONE;
    let (date, rest) = (local.div_euclid(DAY), local.rem_euclid(DAY));
    // Near enough to find the month in a few steps.
    let mut year = 1970 + date / 366;
    while days(year + 1, 1, 1) <= date {
        year += 1;
    }
    let mut month = 12;
    while days(year, month, 1) > date {
        month -= 1;
    }
    let day = date - days(year, month, 1) + 1;
    let (hour, minute) = (rest / HOUR, rest % HOUR / 60);
    format!("{year:04}{month:02}{day:02}_{hour:02}{minute:02}")
}

/// The opposite of [`stamp`]. `None` for anything that it does not write.
fn parse(text: &str) -> Option<i64> {
    let digits = |from: usize, to: usize| -> Option<i64> {
        let part = text.get(from..to)?;
        let plain = part.bytes().all(|byte| byte.is_ascii_digit());
        plain.then(|| part.parse().ok())?
    };
    let date = days(digits(0, 4)?, digits(4, 6)?, digits(6, 8)?);
    let seconds = date * DAY + digits(9, 11)? * HOUR + digits(11, 13)? * 60 - ZONE;
    (stamp(seconds) == text).then_some(seconds)
}

/// The name of the bucket for something that is thrown away now.
fn bucket(now: i64, keep: Duration) -> Result<String> {
    let keep = i64::try_from(keep.as_secs()).unwrap_or(i64::MAX);
    if !(HOUR..=30 * DAY).contains(&keep) || keep % HOUR != 0 {
        return Err(invalid("trash is kept for whole hours, up to 30 days"));
    }
    let label = match keep % DAY {
        0 => format!("{}d", keep / DAY),
        _ => format!("{}h", keep / HOUR),
    };
    let begin = now - now.rem_euclid(SLOT);
    // The slot is added, so that nothing goes early.
    let end = begin + keep + SLOT;
    Ok(format!("{label}-{}-{}", stamp(begin), stamp(end)))
}

/// Whether this names a bucket whose time is over.
fn is_over(name: &str, now: i64) -> bool {
    let parts: Vec<_> = name.split('-').collect();
    let [label, begin, end] = parts[..] else {
        return false;
    };
    match (parse(begin), parse(end)) {
        (Some(begin), Some(end)) => !label.is_empty() && begin <= end && end < now,
        _ => false,
    }
}

/// The directory of a path and the name in it.
fn split(path: &PathAt) -> Result<(PathAt, Bytes)> {
    let text = &path.path;
    let end = text.iter().rposition(|&byte| byte != b'/');
    let end = end.ok_or_else(|| invalid("the root cannot be thrown away"))? + 1;
    let start = text[..end].iter().rposition(|&byte| byte == b'/');
    let start = start.map_or(0, |slash| slash + 1);
    let name = text.slice(start..end);
    if name[..] == *b"." || name[..] == *b".." {
        return Err(invalid("the path has to end in a name"));
    }
    Ok((PathAt::new(path.parent, text.slice(..start)), name))
}

fn is_in_trash(path: &[u8]) -> bool {
    path.strip_prefix(TRASH.as_bytes())
        .is_some_and(|rest| rest.is_empty() || rest[0] == b'/')
}

impl<M: MetaService + Send, S: FileStore + 'static> FsClient<M, S> {
    /// Let `/trash/NAME` belong to a user. Needs root.
    pub async fn make_trash(&self, root: &UserInfo, name: &str, owner: &UserInfo) -> Result<()> {
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(invalid("a user name is one part of a path"));
        }
        if owner.uid.get() == 0 {
            return Err(invalid("root has no trash"));
        }
        let path = PathAt::root(format!("{TRASH}/{name}"));
        self.make_directory(root, path.clone(), 0o755, true, None)
            .await?;
        self.set_attributes(root, path, false, |change| {
            change.uid = Some(owner.uid);
            change.gid = Some(owner.gid);
        })
        .await?;
        Ok(())
    }

    /// Move a file or directory to the trash of a user, and return where it is
    /// now. It stays there for `keep`, whole hours up to 30 days. This acts
    /// with the rights of the user that `/trash/NAME` belongs to. A directory
    /// has to be theirs. The caller has to be allowed to act for that user.
    pub async fn trash(&self, name: &str, path: PathAt, keep: Duration) -> Result<Bytes> {
        let bucket = bucket(now() / 1_000_000, keep)?;
        let (user, home) = self.trash_of(name).await?;
        let (parent, entry) = split(&path)?;
        let source = self.real_path(&user, parent).await?;
        if is_in_trash(&source) || (source[..] == *b"/" && entry[..] == *b"trash") {
            return Err(invalid("this is in the trash already"));
        }
        let from = PathAt::root(join(&source, &entry));
        let inode = self.stat(&user, from.clone(), false).await?;
        may_discard(&user, &inode)?;
        let to = PathAt::new(home.id, bucket.clone());
        match self.make_directory(&user, to, 0o755, false, None).await {
            Err(error) if error.code() != StatusCode::AlreadyExists => return Err(error),
            _ => {}
        }
        let mut target = entry.clone();
        for _ in 0..10 {
            let place = join(format!("{TRASH}/{name}/{bucket}").as_bytes(), &target);
            let to = PathAt::root(place.clone());
            let moved = self.rename(&user, from.clone(), to, RenameKind::NoReplace);
            match moved.await {
                Ok(_) => return Ok(place),
                Err(error) if error.code() == StatusCode::AlreadyExists => {
                    let mut other = entry[..entry.len().min(LONGEST)].to_vec();
                    other.extend_from_slice(format!(".{}", now()).as_bytes());
                    target = other.into();
                }
                Err(error) => return Err(error),
            }
        }
        Err(ThreeFsError::new(
            StatusCode::AlreadyExists,
            "every name that was tried in the trash is taken",
        ))
    }

    /// Delete all buckets whose time is over, each with the rights of the user
    /// whose trash it is. Whatever is not a bucket stays.
    pub async fn empty_trash(&self, root: &UserInfo) -> Result<Emptied> {
        self.empty_trash_at(root, now() / 1_000_000).await
    }

    async fn empty_trash_at(&self, root: &UserInfo, now: i64) -> Result<Emptied> {
        let mut done = Emptied::default();
        let homes = match self.directories(root, PathAt::root(TRASH)).await {
            Err(error) if error.code() == StatusCode::NotFound => return Ok(done),
            homes => homes?,
        };
        for (name, home) in homes {
            // Such as `gc-orphans` of DeepSeek.
            if home.acl.uid.get() == 0 {
                continue;
            }
            let path = format!("{TRASH}/{name}");
            let user = owner(&home);
            let buckets = match self.directories(&user, PathAt::inode(home.id)).await {
                Ok(buckets) => buckets,
                Err(error) => {
                    done.failed.push((path, error));
                    continue;
                }
            };
            for (bucket, _) in buckets {
                if !is_over(&bucket, now) {
                    continue;
                }
                let place = PathAt::new(home.id, bucket.clone());
                let removed = self.remove(&user, place, RemoveKind::Recursive).await;
                let path = format!("{path}/{bucket}");
                match removed {
                    Ok(()) => done.removed.push(path),
                    Err(error) => done.failed.push((path, error)),
                }
            }
        }
        Ok(done)
    }

    async fn trash_of(&self, name: &str) -> Result<(UserInfo, Inode)> {
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(invalid("a user name is one part of a path"));
        }
        let root = UserInfo {
            uid: threefs_core::Uid(0),
            gid: threefs_core::Gid(0),
            groups: Vec::new(),
        };
        let path = PathAt::root(format!("{TRASH}/{name}"));
        let home = self.stat(&root, path, false).await?;
        if home.kind() != EntryKind::Directory || home.acl.uid.get() == 0 {
            return Err(ThreeFsError::new(
                StatusCode::PermissionDenied,
                format!("{TRASH}/{name} is no directory of a user"),
            ));
        }
        Ok((owner(&home), home))
    }

    /// All directories in a directory. Other names than UTF-8 are left out.
    async fn directories(&self, user: &UserInfo, path: PathAt) -> Result<Vec<(String, Inode)>> {
        let mut found = Vec::new();
        let mut after = Bytes::new();
        loop {
            let page = self.list(user, path.clone(), after, 0, true).await?;
            after = page.entries.last().map_or(Bytes::new(), |e| e.name.clone());
            for entry in page.entries {
                if let Some(inode) = entry.attributes
                    && inode.kind() == EntryKind::Directory
                    && let Ok(name) = String::from_utf8(entry.name.to_vec())
                {
                    found.push((name, inode));
                }
            }
            if !page.more || after.is_empty() {
                return Ok(found);
            }
        }
    }
}

fn owner(home: &Inode) -> UserInfo {
    UserInfo {
        uid: home.acl.uid,
        gid: home.acl.gid,
        groups: Vec::new(),
    }
}

fn join(directory: &[u8], name: &[u8]) -> Bytes {
    let slash = if directory.ends_with(b"/") {
        &b""[..]
    } else {
        b"/"
    };
    [directory, slash, name].concat().into()
}

/// The cleaner deletes a directory with everything in it, so it has to belong
/// to whoever throws it away.
pub(crate) fn may_discard(user: &UserInfo, inode: &Inode) -> Result<()> {
    let theirs =
        user.uid.get() == 0 || (inode.acl.uid == user.uid && inode.acl.mode & 0o700 == 0o700);
    if inode.kind() == EntryKind::Directory && !theirs {
        return Err(ThreeFsError::new(
            StatusCode::PermissionDenied,
            "only its owner can throw a directory away",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_those_of_the_reference() {
        // The example of its manual: 14:30 in UTC+8, for seven days.
        let now = 1_788_417_000;
        assert_eq!(stamp(now), "20260903_1430");
        let week = Duration::from_secs(7 * 86_400);
        let name = "7d-20260903_1430-20260910_1440";
        assert_eq!(bucket(now, week).unwrap(), name);
        assert_eq!(bucket(now + 599, week).unwrap(), name);
        assert_ne!(bucket(now + 600, week).unwrap(), name);
        let hours = bucket(now, Duration::from_secs(3 * 3600)).unwrap();
        assert_eq!(hours, "3h-20260903_1430-20260903_1740");
        for wrong in [0, 1800, 5000, 31 * 86_400] {
            assert!(bucket(now, Duration::from_secs(wrong)).is_err());
        }
        let end = now + 7 * DAY + SLOT;
        assert!(!is_over(name, end) && is_over(name, end + 1));

        // Every day of 200 years, one step after the other.
        let mut last = 0;
        for day in 0..73_000 {
            let seconds = day * DAY + day % 1440 * 60 - ZONE;
            let text = stamp(seconds);
            assert_eq!(parse(&text), Some(seconds), "{text}");
            let date: i64 = text[..8].parse().unwrap();
            assert!(date > last, "{text}");
            last = date;
        }
        assert_eq!(stamp(951_782_400 - ZONE), "20000229_0000");
    }

    #[test]
    fn only_buckets_can_be_over() {
        let now = 4_000_000_000;
        assert!(is_over("1d-20240801_1200-20240801_1300", now));
        for name in [
            "invalid-name",
            "1d-20240801_1200-20240801_1000",
            "-20240801_1200-20240801_1300",
            "1d-20240801_1200",
            "1d-20240801_1200-20240801_1300-x",
            "1d-20240801_1200-20240801_1360",
            "1d-20240801_1200-20240231_1300",
            "1d-20240801_1200-20240801 1300",
            "1d-20240801_1200-+0240801_1300",
            "1d-20240801_1200-202408011300",
            "1d-20240801_1200-20240801_130é",
        ] {
            assert!(!is_over(name, now), "{name}");
        }
    }

    #[test]
    fn a_path_ends_in_a_name() {
        let split = |path: &str| {
            let (parent, name) = split(&PathAt::root(path.to_owned())).ok()?;
            let text = |bytes: Bytes| String::from_utf8(bytes.to_vec()).unwrap();
            Some((text(parent.path), text(name)))
        };
        let parts = |a: &str, b: &str| Some((a.to_owned(), b.to_owned()));
        assert_eq!(split("/a/b/c"), parts("/a/b/", "c"));
        assert_eq!(split("a//"), parts("", "a"));
        assert_eq!(split("/a"), parts("/", "a"));
        for path in ["", "/", "a/..", "a/."] {
            assert_eq!(split(path), None);
        }
        assert!(is_in_trash(b"/trash") && is_in_trash(b"/trash/x"));
        assert!(!is_in_trash(b"/trashy") && !is_in_trash(b"/a/trash"));
    }
}
