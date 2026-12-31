//! File commands.

use std::io::{Read, Write};
use std::time::Duration;

use bytes::Bytes;
use threefs_client::fs::{BlobDirectory, PutMode};
use threefs_client::{FileStore, FsClient, FsConfig, OpenOptions};
use threefs_core::{ChainTableId, Gid, Result, Uid, UserInfo};
use threefs_proto::services::{
    Access, EntryKind, Inode, InodeData, Layout, MetaService, PathAt, RemoveKind, RenameKind,
};

use crate::local::{self, Place, invalid};

const USAGE: &str = "\
Usage: threefs fs ls DIR PATH
       threefs fs stat DIR PATH
       threefs fs mkdir DIR PATH
       threefs fs read DIR PATH > file
       threefs fs write DIR PATH < file
       threefs fs append DIR PATH < file
       threefs fs truncate DIR PATH LENGTH
       threefs fs mv DIR FROM TO
       threefs fs ln DIR TARGET PATH
       threefs fs rm DIR PATH
       threefs fs rmtree DIR PATH
       threefs fs trash-user DIR NAME UID GID
       threefs fs trash DIR NAME PATH TIME
       threefs fs trash-clean DIR [SECONDS]
       threefs fs migrate DIR PATH TABLE CHUNK_SIZE STRIPE_SIZE
       threefs fs mkblobs DIR PATH
       threefs fs blob-ls DIR PATH
       threefs fs blob-put DIR PATH NAME < file
       threefs fs blob-get DIR PATH NAME > file
       threefs fs blob-rm DIR PATH NAME
       threefs fs blob-sweep DIR PATH
       threefs fs df DIR
       threefs fs gc DIR

Work on files as root. Mkdir also creates missing parents. Write replaces the
file. Ln makes a symbolic link. Rm removes a file or an empty directory, rmtree
everything below a path.

Trash moves a file or directory to /trash/NAME, with the rights of the user that
it belongs to, and prints the new path. Trash-user makes /trash/NAME for a user.
TIME says how long it can be brought back with mv, such as 3h or 7d, 30d at most.
Trash-clean deletes what is over, once or every SECONDS seconds. Nothing else
does, so let it run somewhere.

Migrate copies a file to the chains of TABLE in chunks
of CHUNK_SIZE bytes, while others can go on reading it. Gc frees the data of
removed files, five minutes after their removal at the earliest. Only a local
cluster needs it.

Mkblobs makes a directory whose files only the storage servers know. They are
written once as a whole and never change, and the blob commands are the way to
them. Blob-sweep frees what puts left behind that were interrupted more than two
days ago.";

/// Bytes moved by one read or write call.
const STEP: usize = 4 << 20;

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if local::asks_for_help(args) {
        return local::help(out, USAGE);
    }
    let args = local::strings(args);
    let known = matches!(
        args[..],
        [
            "ls" | "stat" | "mkdir" | "read" | "write" | "append" | "rm" | "rmtree",
            _,
            _
        ] | ["mkblobs" | "blob-ls" | "blob-sweep", _, _]
            | ["blob-put" | "blob-get" | "blob-rm", _, _, _]
            | ["truncate" | "mv" | "ln", _, _, _]
            | ["trash-user" | "trash", _, _, _, _]
            | ["trash-clean", _]
            | ["trash-clean", _, _]
            | ["migrate", _, _, _, _, _]
            | ["df" | "gc", _]
    );
    if !known {
        return Err(invalid(USAGE));
    }
    local::run(async {
        let config = FsConfig::default();
        match local::place(args[1]).await? {
            Place::Local(dir) => {
                let (meta, store, tables) = local::files(dir).await?;
                if args[0] == "gc" {
                    let done = meta.collect().await?;
                    writeln!(out, "{done:?}")?;
                    return Ok(());
                }
                let fs = FsClient::start(meta, store, tables, config).await?;
                work(&fs, &args, out).await
            }
            Place::Cluster(_) if args[0] == "gc" => Err(invalid(
                "the metadata servers of a cluster do this themselves",
            )),
            Place::Cluster(cluster) => {
                let store = cluster.store().clone();
                let tables = cluster.tables().clone();
                let fs = FsClient::start(cluster.metadata(), store, tables, config).await?;
                work(&fs, &args, out).await
            }
        }
    })
}

async fn work<M, S>(fs: &FsClient<M, S>, args: &[&str], out: &mut impl Write) -> Result<()>
where
    M: MetaService + Send + 'static,
    S: FileStore + 'static,
{
    let user = UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: Vec::new(),
    };
    let at = |path: &str| PathAt::root(path.to_owned());
    match args[..] {
        ["mkblobs", _, path] => {
            fs.make_blob_directory(&user, at(path), 0o755, None).await?;
        }
        [op, _, path, ref name @ ..] if op.starts_with("blob-") => {
            let directory = fs.blob_directory(&user, at(path)).await?;
            let name = name.first().copied().unwrap_or_default();
            blobs(&directory, op, name.as_bytes(), out).await?;
        }
        ["ls", _, path] => list(fs, &user, path, out).await?,
        ["df", _] => {
            let space = fs.stat_filesystem(&user).await?;
            let (capacity, free) = (space.capacity_bytes, space.free_bytes);
            writeln!(out, "capacity {capacity} bytes, free {free} bytes")?;
        }
        ["stat", _, path] => {
            let inode = fs.stat(&user, at(path), false).await?;
            describe(out, &inode, path.as_bytes())?;
        }
        ["mkdir", _, path] => {
            fs.make_directory(&user, at(path), 0o755, true, None)
                .await?;
        }
        ["read", _, path] => {
            let options = OpenOptions::new(Access::Read);
            let file = fs.open(&user, at(path), options).await?;
            let mut offset = 0;
            loop {
                let data = file.read_at(offset, STEP).await?;
                out.write_all(&data)?;
                offset += data.len() as u64;
                if data.len() < STEP {
                    break;
                }
            }
        }
        [op @ ("write" | "append"), _, path] => {
            let mut options = OpenOptions::new(Access::Write).create(0o644);
            if op == "write" {
                options = options.truncate();
            }
            let file = fs.open(&user, at(path), options).await?;
            let mut offset = file.length().await?;
            loop {
                let mut data = Vec::with_capacity(STEP);
                let step = STEP as u64;
                std::io::stdin().lock().take(step).read_to_end(&mut data)?;
                let len = data.len();
                file.write_at(offset, Bytes::from(data)).await?;
                offset += len as u64;
                if len < STEP {
                    break;
                }
            }
            file.close().await?;
        }
        ["truncate", _, path, length] => {
            let length = length.parse().map_err(|_| invalid("invalid LENGTH"))?;
            fs.truncate(&user, at(path), length).await?;
        }
        ["migrate", _, path, table, chunk, stripe] => {
            let number = |text: &str, name: &str| {
                let bad = |_| invalid(format!("invalid {name}"));
                text.parse::<u32>().map_err(bad)
            };
            let table = ChainTableId(number(table, "TABLE")?);
            let (chunk, stripe) = (number(chunk, "CHUNK_SIZE")?, number(stripe, "STRIPE_SIZE")?);
            let layout = Layout::template(table, chunk, stripe);
            fs.migrate(&user, at(path), layout).await?;
        }
        ["trash-user", _, name, uid, gid] => {
            let number = |text: &str| text.parse().map_err(|_| invalid("invalid UID or GID"));
            let owner = UserInfo {
                uid: Uid(number(uid)?),
                gid: Gid(number(gid)?),
                groups: Vec::new(),
            };
            fs.make_trash(&user, name, &owner).await?;
        }
        ["trash", _, name, path, time] => {
            let place = fs.trash(name, at(path), hours(time)?).await?;
            out.write_all(&place)?;
            writeln!(out)?;
        }
        ["trash-clean", _, ref every @ ..] => {
            let every = every.first().map(|text| text.parse());
            let every = every.transpose().ok().filter(|every| *every != Some(0));
            let every = every.ok_or_else(|| invalid("invalid SECONDS"))?;
            loop {
                let failed = clean(fs, &user, out).await;
                let Some(every) = every else {
                    failed?;
                    break;
                };
                if let Err(error) = failed {
                    eprintln!("cleaning the trash: {error}");
                }
                tokio::time::sleep(Duration::from_secs(every)).await;
            }
        }
        ["mv", _, from, to] => {
            fs.rename(&user, at(from), at(to), RenameKind::Replace)
                .await?;
        }
        ["ln", _, target, path] => {
            fs.make_symlink(&user, at(path), target.to_owned()).await?;
        }
        [op, _, path] => {
            let kind = if op == "rmtree" {
                RemoveKind::Recursive
            } else {
                RemoveKind::Any
            };
            fs.remove(&user, at(path), kind).await?;
        }
        _ => return Err(invalid(USAGE)),
    }
    out.flush()?;
    Ok(())
}

/// A time such as `3h` or `7d`.
fn hours(text: &str) -> Result<Duration> {
    let hours = match text.strip_suffix('d') {
        Some(days) => days.parse::<u64>().ok().and_then(|d| d.checked_mul(24)),
        None => text.strip_suffix('h').and_then(|hours| hours.parse().ok()),
    };
    let seconds = hours.and_then(|hours| hours.checked_mul(3600));
    let seconds = seconds.ok_or_else(|| invalid("TIME has to be like 3h or 7d"))?;
    Ok(Duration::from_secs(seconds))
}

async fn clean<M, S>(fs: &FsClient<M, S>, user: &UserInfo, out: &mut impl Write) -> Result<()>
where
    M: MetaService + Send + 'static,
    S: FileStore + 'static,
{
    let mut done = fs.empty_trash(user).await?;
    for path in &done.removed {
        writeln!(out, "removed {path}")?;
    }
    out.flush()?;
    let last = done.failed.pop();
    for (path, error) in &done.failed {
        eprintln!("{path}: {error}");
    }
    match last {
        Some((path, error)) => {
            let message = format!("{path}: {}", error.message());
            Err(threefs_core::ThreeFsError::new(error.code(), message))
        }
        None => Ok(()),
    }
}

async fn blobs<M, S>(
    directory: &BlobDirectory<M, S>,
    op: &str,
    name: &[u8],
    out: &mut impl Write,
) -> Result<()>
where
    M: MetaService + Send + 'static,
    S: FileStore + 'static,
{
    match op {
        "blob-put" => {
            let mut writer = directory.begin(name, PutMode::Replace).await?;
            loop {
                let mut data = Vec::with_capacity(STEP);
                let step = STEP as u64;
                let read = std::io::stdin().lock().take(step).read_to_end(&mut data);
                let len = data.len();
                let written = match read {
                    Ok(_) => writer.write_at(writer.length(), data.into()).await,
                    Err(error) => Err(error.into()),
                };
                if let Err(error) = written {
                    let _ = writer.abort().await;
                    return Err(error);
                }
                if len < STEP {
                    break;
                }
            }
            writer.commit().await?;
        }
        "blob-get" => {
            let reader = directory.open(name).await?;
            let mut offset = 0;
            while offset < reader.blob().length {
                let data = reader.read_at(offset, STEP).await?;
                out.write_all(&data)?;
                offset += data.len() as u64;
            }
        }
        "blob-rm" => directory.remove(name).await?,
        "blob-sweep" => writeln!(out, "removed {} chunks", directory.sweep().await?)?,
        _ => {
            let mut after = Bytes::new();
            loop {
                let page = directory.list(&after, 1000).await?;
                for (name, blob) in &page.entries {
                    write!(out, "{:>12} {:>16} ", blob.length, blob.modified)?;
                    out.write_all(name)?;
                    writeln!(out)?;
                }
                match page.entries.last() {
                    Some((last, _)) if page.more => after = last.clone(),
                    _ => break,
                }
            }
        }
    }
    Ok(())
}

async fn list<M, S>(
    fs: &FsClient<M, S>,
    user: &UserInfo,
    path: &str,
    out: &mut impl Write,
) -> Result<()>
where
    M: MetaService + Send + 'static,
    S: FileStore + 'static,
{
    let mut after = Bytes::new();
    loop {
        let at = PathAt::root(path.to_owned());
        let page = fs.list(user, at, after, 0, true).await?;
        for entry in &page.entries {
            if let Some(inode) = &entry.attributes {
                describe(out, inode, &entry.name)?;
            }
        }
        match page.entries.last() {
            Some(last) if page.more => after = last.name.clone(),
            _ => return Ok(()),
        }
    }
}

fn describe(out: &mut impl Write, inode: &Inode, name: &[u8]) -> Result<()> {
    let kind = match inode.kind() {
        EntryKind::File => '-',
        EntryKind::Directory => 'd',
        EntryKind::Symlink => 'l',
        EntryKind::Fifo => 'p',
        EntryKind::Socket => 's',
    };
    let length = match &inode.data {
        InodeData::File(file) => file.length,
        _ => 0,
    };
    write!(
        out,
        "{kind}{:04o} {:>5} {:>5} {length:>12} {:>16} ",
        inode.acl.mode,
        inode.acl.uid.get(),
        inode.acl.gid.get(),
        inode.modified,
    )?;
    out.write_all(name)?;
    if let InodeData::Symlink(target) = &inode.data {
        out.write_all(b" -> ")?;
        out.write_all(target)?;
    }
    writeln!(out)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn a_tree_lasts_across_commands() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-fs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let call = |args: &[&str]| {
            let mut args: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
            args.insert(1, dir.to_str().unwrap().to_owned());
            let mut out = Vec::new();
            run(&args, &mut out).map(|()| String::from_utf8(out).unwrap())
        };
        call(&["mkdir", "a/b"]).unwrap();
        call(&["ln", "a/b", "s"]).unwrap();
        call(&["mv", "a/b", "a/c"]).unwrap();
        assert!(call(&["ls", "a"]).unwrap().trim_end().ends_with(" c"));
        assert!(call(&["stat", "s"]).unwrap().contains("s -> a/b"));
        let failed = call(&["rm", "a"]).unwrap_err();
        assert_eq!(failed.code(), StatusCode::NotEmpty);
        call(&["trash-user", "ann", "7", "8"]).unwrap();
        let denied = call(&["trash", "ann", "a", "3h"]).unwrap_err();
        assert_eq!(denied.code(), StatusCode::PermissionDenied);
        for time in ["3", "0h", "31d", "d", "-1h", "99999999999999999999h"] {
            let wrong = call(&["trash", "ann", "a", time]).unwrap_err();
            assert_eq!(wrong.code(), StatusCode::InvalidArgument, "{time}");
        }
        call(&["mkdir", "trash/ann/1h-20240801_1200-20240801_1300"]).unwrap();
        // This one belongs to root, and Ann may not remove it.
        let denied = call(&["trash-clean"]).unwrap_err();
        assert_eq!(denied.code(), StatusCode::PermissionDenied);
        assert!(denied.message().contains("/trash/ann/1h-"), "{denied}");
        assert!(call(&["trash-clean", "0"]).is_err());
        call(&["rmtree", "trash"]).unwrap();
        call(&["rmtree", "a"]).unwrap();
        assert_eq!(call(&["ls", "/"]).unwrap().lines().count(), 1);
        assert!(call(&["gc"]).unwrap().contains("Collected"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_wrong_call_explains_itself() {
        let mut out = Vec::new();
        let error = run(&["ls".to_owned()], &mut out).unwrap_err();
        assert_eq!(error.code(), StatusCode::InvalidArgument);
        assert!(error.to_string().contains("Usage"));
        assert!(out.is_empty());
    }
}
