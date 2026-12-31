//! BlobKV commands.

use std::io::Write;

use bytes::Bytes;
use threefs_client::blobkv::{MaintainOptions, PutValue};
use threefs_client::{BlobKvClient, BlobKvConfig, ChunkStore};
use threefs_core::{Result, StatusCode, ThreeFsError};

use crate::local::{self, Chains, Place, Space, invalid};

const USAGE: &str = "\
Usage: threefs blobkv put DIR TABLE KEY < file
       threefs blobkv get DIR TABLE KEY > file
       threefs blobkv rm DIR TABLE KEY
       threefs blobkv ls DIR TABLE
       threefs blobkv maintain DIR TABLE

TABLE is a name of 1 to 16 bytes. Put replaces an existing value. Maintain
packs chunks and frees the space of old values.";

/// The largest value that these commands accept.
const MAX_INPUT: usize = 1 << 30;
const PAGE: usize = 256;

pub fn client(store: Chains, table: &str) -> Result<BlobKvClient<Chains>> {
    open(Space::local(store), table)
}

pub fn open<S: ChunkStore>(space: Space<S>, table: &str) -> Result<BlobKvClient<S>> {
    let mut id = [0; 16];
    let name = table.as_bytes();
    if name.is_empty() || name.len() > id.len() {
        return Err(invalid(USAGE));
    }
    id[..name.len()].copy_from_slice(name);
    let config = BlobKvConfig::new(id, space.key_chains, space.chains);
    BlobKvClient::new(space.store, space.client, config)
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if local::asks_for_help(args) {
        return local::help(out, USAGE);
    }
    let args = local::strings(args);
    let (op, name, table, key) = match args[..] {
        [op @ ("ls" | "maintain"), dir, table] => (op, dir, table, Bytes::new()),
        [op @ ("put" | "get" | "rm"), dir, table, key] => {
            (op, dir, table, Bytes::copy_from_slice(key.as_bytes()))
        }
        _ => return Err(invalid(USAGE)),
    };
    local::run(async {
        match local::place(name).await? {
            Place::Local(dir) => {
                let space = Space::local(local::chains(dir).await?);
                work(space, op, table, key, out).await
            }
            Place::Cluster(cluster) => work(Space::cluster(&cluster)?, op, table, key, out).await,
        }
    })
}

async fn work<S: ChunkStore>(
    space: Space<S>,
    op: &str,
    table: &str,
    key: Bytes,
    out: &mut impl Write,
) -> Result<()> {
    let chains = match op {
        "maintain" => space.all_chains.clone(),
        _ => space.key_chains.clone(),
    };
    let kv = open(space, table)?;
    match op {
        "put" => {
            let value = PutValue::new(key, local::input(MAX_INPUT)?);
            kv.put(&[value], true).await.remove(0)?;
        }
        "get" => {
            let found = kv.get(&[key]).await.remove(0)?;
            let value =
                found.ok_or_else(|| ThreeFsError::new(StatusCode::NotFound, "no such key"))?;
            out.write_all(&value.data)?;
            out.flush()?;
        }
        "rm" => {
            kv.delete(&[key]).await.remove(0)?;
        }
        _ => {
            for chain in chains {
                let mut after = None;
                loop {
                    let next = if op == "ls" {
                        let page = kv.list(chain, after, PAGE).await?;
                        for (key, meta) in &page.keys {
                            writeln!(out, "{} {meta:?}", key.escape_ascii())?;
                        }
                        page.next
                    } else {
                        let options = MaintainOptions::default();
                        let page = kv.maintain(chain, after, PAGE, options).await?;
                        writeln!(out, "chain {}: {page:?}", chain.get())?;
                        page.next
                    };
                    if next.is_none() {
                        break;
                    }
                    after = next;
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_last_across_commands() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-blobkv-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let name = dir.to_str().unwrap();
        local::run(async {
            let kv = client(local::chains(name).await?, "t")?;
            let value = PutValue::new(&b"k"[..], vec![7; 100_000]);
            kv.put(&[value], true).await.remove(0)
        })
        .unwrap();
        let call = |op: &str, rest: &[&str]| {
            let args: Vec<_> = [&[op, name, "t"], rest].concat();
            let args: Vec<_> = args.into_iter().map(str::to_owned).collect();
            let mut out = Vec::new();
            run(&args, &mut out).map(|()| out)
        };
        assert_eq!(call("get", &["k"]).unwrap(), vec![7; 100_000]);
        assert!(call("ls", &[]).unwrap().starts_with(b"k "));
        call("maintain", &[]).unwrap();
        call("rm", &["k"]).unwrap();
        let gone = call("get", &["k"]).unwrap_err();
        assert_eq!(gone.code(), StatusCode::NotFound);
        std::fs::remove_dir_all(&dir).unwrap();
        let wrong = run(&[], &mut Vec::new()).unwrap_err();
        assert_eq!(wrong.code(), StatusCode::InvalidArgument);
    }
}
