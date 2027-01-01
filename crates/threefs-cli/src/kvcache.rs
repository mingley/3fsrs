//! KVCache commands.

use std::collections::BTreeSet;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use threefs_client::kvcache::{self, BlobKey, BlobMeta, Listed, ReadBlob, WriteBlob, Written};
use threefs_client::{ChunkStore, KvCacheClient, KvCacheConfig, Placement, Spread, system_clock};
use threefs_core::{ChainId, ChunkId, Result, StatusCode, ThreeFsError};
use threefs_gc::{
    Access, AccessTimes, Ages, CacheCollector, CacheRules, NotTracked, Recency, ReplicaTimes,
    last_uses,
};

use crate::local::{self, Chains, Place, Space, invalid};

const USAGE: &str = "\
Usage: threefs kvcache put DIR TABLE KEY [ROOT DEPTH] < file
       threefs kvcache get DIR TABLE KEY [ROOT DEPTH] > file
       threefs kvcache stat DIR TABLE KEY [ROOT DEPTH] [--reads]
       threefs kvcache rm DIR TABLE KEY [ROOT DEPTH]
       threefs kvcache ls DIR TABLE [PREFIX] [--reads]
       threefs kvcache collect DIR TABLE
       threefs kvcache tables DIR
       threefs kvcache stats DIR TABLE [--hottest=N]
       threefs kvcache drop DIR TABLE [PREFIX] [--yes]

Put keeps a blob that is already there. KEY is its own ROOT at DEPTH 0 unless
given. Collect frees what interrupted writes left behind. Tables shows the
names of all tables that hold anything. Drop removes the blobs of a table, or
only those whose keys start with PREFIX. Without --yes it only counts them.

Stats shows the size of a table, how long ago its blobs were last read, and the
N roots whose blobs were read most (default 10). --reads adds the last read of
each blob and the number of reads. Storage servers keep both in memory, so they
start again when a server does. A DIR does not record reads, so --reads is
refused there and stats goes by creation. With certificates, both need one for
an admin or a worker.";

/// The largest blob that these commands accept.
const MAX_INPUT: usize = 1 << 30;
const PAGE: usize = 256;
/// Limits the wait for the read times of one replica.
const BUDGET: Duration = Duration::from_secs(10);
/// Chains that are measured at once.
const CONCURRENCY: usize = 4;

pub fn client(store: Chains, table: &str) -> Result<KvCacheClient<Chains>> {
    open(Space::local(store), table)
}

pub fn open<S: ChunkStore>(space: Space<S>, table: &str) -> Result<KvCacheClient<S>> {
    let count = space.chains.len();
    let placement = Placement::new(space.chains, count, Spread::Key)?;
    KvCacheClient::new(
        space.store,
        space.client,
        KvCacheConfig::new(table, placement),
    )
}

fn describe(out: &mut impl Write, key: &BlobKey, meta: &BlobMeta) -> Result<()> {
    writeln!(out, "{} {meta:?}", key.key.escape_ascii())?;
    Ok(())
}

fn missing() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotFound, "no such blob")
}

fn check(failures: &[(ChunkId, ThreeFsError)], what: &str) -> Result<()> {
    match failures.first() {
        Some((_, error)) => Err(ThreeFsError::new(
            error.code(),
            format!("{} {what}, first: {error}", failures.len()),
        )),
        None => Ok(()),
    }
}

async fn tables<S: ChunkStore>(store: &S, chains: &[ChainId]) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for &chain in chains {
        names.extend(kvcache::tables(store, chain).await?);
    }
    Ok(names)
}

/// Remove the blobs whose keys start with `prefix`, or only count them.
async fn drop_blobs<S: ChunkStore>(
    cache: &KvCacheClient<S>,
    chains: &[ChainId],
    prefix: &[u8],
    remove: bool,
    out: &mut impl Write,
) -> Result<()> {
    let (mut blobs, mut bytes, mut changed) = (0, 0, 0);
    let mut failures = Vec::new();
    for &chain in chains {
        let mut after = None;
        loop {
            after = if remove {
                let done = cache.clear(chain, prefix, after, PAGE).await?;
                blobs += done.removed;
                bytes += done.bytes;
                changed += done.changed;
                failures.extend(done.failures);
                done.next
            } else {
                let page = cache.list_prefix(chain, prefix, after, PAGE).await?;
                blobs += page.items.len();
                bytes += page.items.iter().map(|blob| blob.meta.len).sum::<u64>();
                failures.extend(page.failures);
                page.next
            };
            if after.is_none() {
                break;
            }
        }
    }
    if remove {
        writeln!(out, "removed {blobs} blobs with {bytes} bytes")?;
    } else {
        writeln!(
            out,
            "{blobs} blobs with {bytes} bytes, add --yes to remove them"
        )?;
    }
    if changed > 0 {
        writeln!(out, "{changed} blobs changed meanwhile and were kept")?;
    }
    check(&failures, "chunks failed")
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if local::asks_for_help(args) {
        return local::help(out, USAGE);
    }
    let mut args = local::strings(args);
    let mut hottest = 10;
    let flag = match (args.first(), args.last()) {
        (Some(&"drop"), Some(&"--yes")) => true,
        (Some(&("ls" | "stat")), Some(&"--reads")) => true,
        (Some(&"stats"), Some(last)) => match last.strip_prefix("--hottest=") {
            Some(count) => {
                hottest = count.parse().map_err(|_| invalid("invalid --hottest"))?;
                true
            }
            None => false,
        },
        _ => false,
    };
    if flag {
        args.pop();
    }
    let mut prefix = "";
    let (op, name, table, key) = match args[..] {
        ["tables", dir] => ("tables", dir, "", None),
        [op @ ("ls" | "drop"), dir, table, only] if !only.starts_with("--") => {
            prefix = only;
            (op, dir, table, None)
        }
        [op @ ("ls" | "collect" | "drop" | "stats"), dir, table] => (op, dir, table, None),
        [op @ ("put" | "get" | "stat" | "rm"), dir, table, key] => {
            let key = BlobKey::root(key.as_bytes().to_vec());
            (op, dir, table, Some(key))
        }
        [
            op @ ("put" | "get" | "stat" | "rm"),
            dir,
            table,
            key,
            root,
            depth,
        ] => {
            let depth = depth.parse().map_err(|_| invalid("invalid DEPTH"))?;
            let key = BlobKey::new(key.as_bytes().to_vec(), root.as_bytes().to_vec(), depth);
            (op, dir, table, Some(key))
        }
        _ => return Err(invalid(USAGE)),
    };
    let (prefix, op) = match op {
        "drop" if !flag => (prefix.as_bytes(), "count"),
        "ls" if flag => (prefix.as_bytes(), "ls-reads"),
        "stat" if flag => (prefix.as_bytes(), "stat-reads"),
        _ => (prefix.as_bytes(), op),
    };
    local::run(async {
        match local::place(name).await? {
            Place::Local(dir) => {
                let space = Space::local(local::chains(dir).await?);
                if matches!(op, "ls-reads" | "stat-reads") {
                    return Err(invalid("--reads needs a running cluster"));
                }
                if op == "stats" {
                    let rules = rules(Recency::Created, hottest);
                    return stats(space, table, NotTracked, rules, out).await;
                }
                work(space, op, table, (key, prefix), &NotTracked, out).await
            }
            Place::Cluster(cluster) => {
                let mut space = Space::cluster(&cluster)?;
                // Looking at a table must not make its blobs seem used.
                if !matches!(op, "put" | "get" | "rm") {
                    space.store = cluster.background_store();
                }
                let (storage, routes) = (cluster.storage(), cluster.routes());
                let times = ReplicaTimes::new(Arc::clone(storage), Arc::clone(routes), BUDGET);
                if op == "stats" {
                    return stats(space, table, times, rules(Recency::Read, hottest), out).await;
                }
                work(space, op, table, (key, prefix), &times, out).await
            }
        }
    })
}

fn rules(recency: Recency, hottest: usize) -> CacheRules {
    CacheRules {
        recency,
        hottest,
        ..CacheRules::default()
    }
}

fn ago(now: u64, then: u64) -> String {
    format!("{:.1} s", now.saturating_sub(then) as f64 / 1e6)
}

fn show_reads(out: &mut impl Write, blob: &Listed, access: Access) -> Result<()> {
    let past = ago((system_clock())(), access.last);
    let key = blob.key.key.escape_ascii();
    let (reads, len) = (access.reads, blob.meta.len);
    if access.observed {
        writeln!(out, "{key} {len} bytes, {reads} reads, last {past} ago")?;
    } else {
        // It is that old, or a server that could know more restarted then.
        writeln!(
            out,
            "{key} {len} bytes, {reads} reads, none in the last {past}"
        )?;
    }
    Ok(())
}

fn show_ages(out: &mut impl Write, name: &str, ages: &Ages) -> Result<()> {
    let at = |share| ages.quantile(share).map(|age| age as f64 / 1e6);
    if let (Some(half), Some(most), Some(all)) = (at(0.5), at(0.9), at(0.99)) {
        writeln!(
            out,
            "{name}: 50% {half:.1} s, 90% {most:.1} s, 99% {all:.1} s"
        )?;
    }
    Ok(())
}

async fn stats<S: ChunkStore>(
    space: Space<S>,
    table: &str,
    times: impl AccessTimes,
    rules: CacheRules,
    out: &mut impl Write,
) -> Result<()> {
    let chains = space.all_chains.clone();
    let cache = Arc::new(open(space, table)?);
    let it = CacheCollector::new(cache, times, chains, rules, CONCURRENCY, system_clock())?;
    let (stats, failures) = it.measure().await;
    let (since, by) = match rules.recency {
        Recency::Read => ("time since last use", "used"),
        Recency::Created => ("time since creation", "created"),
    };
    writeln!(out, "{} blobs with {} bytes", stats.blobs, stats.bytes)?;
    if let (Some(oldest), Some(newest)) = (stats.oldest, stats.newest) {
        let now = (system_clock())();
        let (oldest, newest) = (ago(now, oldest), ago(now, newest));
        writeln!(out, "last {by} between {oldest} and {newest} ago")?;
    }
    show_ages(out, since, &stats.idle)?;
    show_ages(out, "time from creation to last read", &stats.reuse)?;
    for hot in &stats.hottest {
        let root = hot.root.escape_ascii();
        match hot.error {
            0 => writeln!(out, "root {root}: {} reads", hot.reads)?,
            error => writeln!(
                out,
                "root {root}: {} to {} reads",
                hot.reads - error,
                hot.reads
            )?,
        }
    }
    match &failures.first {
        Some((_, error)) => Err(ThreeFsError::new(
            error.code(),
            format!("the numbers are incomplete: {failures}"),
        )),
        None => Ok(()),
    }
}

async fn work<S: ChunkStore>(
    space: Space<S>,
    op: &str,
    table: &str,
    (key, prefix): (Option<BlobKey>, &[u8]),
    times: &impl AccessTimes,
    out: &mut impl Write,
) -> Result<()> {
    // Older blobs may be on chains that new ones no longer go to.
    let chains = space.all_chains.clone();
    if op == "tables" {
        for name in tables(&space.store, &chains).await? {
            writeln!(out, "{}", name.escape_debug())?;
        }
        return Ok(());
    }
    let cache = open(space, table)?;
    if matches!(op, "drop" | "count") {
        return drop_blobs(&cache, &chains, prefix, op == "drop", out).await;
    }
    let Some(key) = key else {
        let mut failures = Vec::new();
        for chain in chains {
            let mut after = None;
            loop {
                let next = if op != "collect" {
                    let page = cache.list_prefix(chain, prefix, after, PAGE).await?;
                    if op == "ls-reads" && !page.items.is_empty() {
                        let uses = last_uses(times, chain, &page.items).await?;
                        for (blob, access) in page.items.iter().zip(uses) {
                            show_reads(out, blob, access)?;
                        }
                    } else {
                        for blob in &page.items {
                            describe(out, &blob.key, &blob.meta)?;
                        }
                    }
                    failures.extend(page.failures);
                    page.next
                } else {
                    let page = cache.collect(chain, after, PAGE).await?;
                    writeln!(out, "chain {}: {} removed", chain.get(), page.removed)?;
                    failures.extend(page.failures);
                    page.next
                };
                if next.is_none() {
                    break;
                }
                after = next;
            }
        }
        return check(&failures, "unreadable chunks");
    };
    match op {
        "put" => {
            let write = WriteBlob::new(key, local::input(MAX_INPUT)?);
            match cache.write(&[write]).await.remove(0)? {
                Written::Stored(_) => writeln!(out, "stored")?,
                Written::Present => writeln!(out, "already present")?,
            }
        }
        "get" => {
            let read = ReadBlob { key, len_hint: 0 };
            let blob = cache.read(&[read]).await.remove(0)?.ok_or_else(missing)?;
            out.write_all(&blob.data)?;
            out.flush()?;
        }
        "stat" => {
            let found = cache.stat(std::slice::from_ref(&key)).await.remove(0)?;
            describe(out, &key, &found.ok_or_else(missing)?)?;
        }
        "stat-reads" => {
            let found = cache.find(std::slice::from_ref(&key)).await.remove(0)?;
            let blob = [found.ok_or_else(missing)?];
            let access = last_uses(times, blob[0].chain, &blob).await?;
            show_reads(out, &blob[0], access[0])?;
        }
        _ => {
            cache
                .remove(std::slice::from_ref(&key))
                .await
                .remove(0)?
                .ok_or_else(missing)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blobs_last_across_commands() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-kvcache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let name = dir.to_str().unwrap();
        local::run(async {
            let cache = client(local::chains(name).await?, "t")?;
            let write = WriteBlob::new(BlobKey::root(&b"k"[..]), vec![7; 2_000_000]);
            cache.write(&[write]).await.remove(0)
        })
        .unwrap();
        let call = |op: &str, rest: &[&str]| {
            let args: Vec<_> = [&[op, name, "t"], rest].concat();
            let args: Vec<_> = args.into_iter().map(str::to_owned).collect();
            let mut out = Vec::new();
            run(&args, &mut out).map(|()| out)
        };
        assert_eq!(call("get", &["k"]).unwrap(), vec![7; 2_000_000]);
        assert!(call("ls", &[]).unwrap().starts_with(b"k "));
        call("rm", &["k"]).unwrap();
        let gone = call("get", &["k"]).unwrap_err();
        assert_eq!(gone.code(), StatusCode::NotFound);
        assert!(call("ls", &[]).unwrap().is_empty());

        local::run(async {
            for (table, keys) in [("t", ["a1", "a2", "b"]), ("u", ["a1", "x", "y"])] {
                let cache = client(local::chains(name).await?, table)?;
                let writes = keys.map(|key| WriteBlob::new(BlobKey::root(key), "data"));
                for written in cache.write(&writes).await {
                    written?;
                }
            }
            Ok(())
        })
        .unwrap();
        let text = |op: &str, rest: &[&str]| String::from_utf8(call(op, rest).unwrap()).unwrap();
        let tables = || {
            let mut out = Vec::new();
            run(&["tables".to_owned(), name.to_owned()], &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        assert_eq!(tables(), "t\nu\n");
        assert_eq!(text("ls", &["a"]).lines().count(), 2);
        let counted = "2 blobs with 8 bytes, add --yes to remove them\n";
        assert_eq!(text("drop", &["a"]), counted);
        assert_eq!(text("drop", &["a"]), counted, "nothing was removed");
        assert_eq!(
            text("drop", &["a", "--yes"]),
            "removed 2 blobs with 8 bytes\n"
        );
        assert!(text("ls", &[]).starts_with("b "));
        assert_eq!(text("drop", &["--yes"]), "removed 1 blobs with 4 bytes\n");
        assert_eq!(tables(), "u\n");
        let stats = text("stats", &["--hottest=3"]);
        assert!(stats.starts_with("0 blobs with 0 bytes\n"), "{stats}");
        let put = WriteBlob::new(BlobKey::root("z"), "12345");
        let store = async {
            client(local::chains(name).await?, "t")?
                .write(&[put])
                .await
                .remove(0)
        };
        local::run(store).unwrap();
        let stats = text("stats", &[]);
        assert!(
            stats.starts_with("1 blobs with 5 bytes\nlast created "),
            "{stats}"
        );
        assert!(stats.contains("time since creation: 50% "), "{stats}");
        for (op, rest) in [
            ("ls", &["--reads"][..]),
            ("stat", &["z", "--reads"]),
            ("stats", &["--hottest=x"]),
        ] {
            let error = call(op, rest).unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument);
        }
        for wrong in [&["--no"][..], &["a", "b"], &["a", "--yes", "--yes"]] {
            let error = call("drop", wrong).unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument);
        }
        std::fs::remove_dir_all(&dir).unwrap();
        let wrong = run(&[], &mut Vec::new()).unwrap_err();
        assert_eq!(wrong.code(), StatusCode::InvalidArgument);
    }
}
