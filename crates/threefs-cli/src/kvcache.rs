//! KVCache commands.

use std::io::Write;

use threefs_client::kvcache::{BlobKey, BlobMeta, ReadBlob, WriteBlob, Written};
use threefs_client::{ChunkStore, KvCacheClient, KvCacheConfig, Placement, Spread};
use threefs_core::{Result, StatusCode, ThreeFsError};

use crate::local::{self, Chains, Place, Space, invalid};

const USAGE: &str = "\
Usage: threefs kvcache put DIR TABLE KEY [ROOT DEPTH] < file
       threefs kvcache get DIR TABLE KEY [ROOT DEPTH] > file
       threefs kvcache stat DIR TABLE KEY [ROOT DEPTH]
       threefs kvcache rm DIR TABLE KEY [ROOT DEPTH]
       threefs kvcache ls DIR TABLE
       threefs kvcache collect DIR TABLE

Put keeps a blob that is already there. KEY is its own ROOT at DEPTH 0 unless
given. Collect frees what interrupted writes left behind.";

/// The largest blob that these commands accept.
const MAX_INPUT: usize = 1 << 30;
const PAGE: usize = 256;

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

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if local::asks_for_help(args) {
        return local::help(out, USAGE);
    }
    let args = local::strings(args);
    let (op, name, table, key) = match args[..] {
        [op @ ("ls" | "collect"), dir, table] => (op, dir, table, None),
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
    local::run(async {
        match local::place(name).await? {
            Place::Local(dir) => {
                let space = Space::local(local::chains(dir).await?);
                work(space, op, table, key, out).await
            }
            Place::Cluster(cluster) => {
                let mut space = Space::cluster(&cluster)?;
                // Looking at a table must not make its blobs seem used.
                if matches!(op, "ls" | "collect" | "stat") {
                    space.store = cluster.background_store();
                }
                work(space, op, table, key, out).await
            }
        }
    })
}

async fn work<S: ChunkStore>(
    space: Space<S>,
    op: &str,
    table: &str,
    key: Option<BlobKey>,
    out: &mut impl Write,
) -> Result<()> {
    let chains = match op {
        "collect" => space.all_chains.clone(),
        _ => space.chains.clone(),
    };
    let cache = open(space, table)?;
    let Some(key) = key else {
        let mut failures = Vec::new();
        for chain in chains {
            let mut after = None;
            loop {
                let next = if op == "ls" {
                    let page = cache.list(chain, after, PAGE).await?;
                    for blob in &page.items {
                        describe(out, &blob.key, &blob.meta)?;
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
        return match failures.first() {
            Some((_, error)) => Err(ThreeFsError::new(
                error.code(),
                format!("{} unreadable chunks, first: {error}", failures.len()),
            )),
            None => Ok(()),
        };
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
        std::fs::remove_dir_all(&dir).unwrap();
        let wrong = run(&[], &mut Vec::new()).unwrap_err();
        assert_eq!(wrong.code(), StatusCode::InvalidArgument);
    }
}
