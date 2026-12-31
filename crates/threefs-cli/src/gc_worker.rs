//! Garbage collection on a local cluster, one pass per command.

use std::fmt::Debug;
use std::io::Write;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use threefs_client::system_clock;
use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_gc::{
    BlobCollector, BlobRules, CacheCollector, CacheRules, Failures, FileCollector, FileRules,
    NotTracked, Recency,
};

use crate::local::{self, invalid};
use crate::{blobkv, kvcache};

const USAGE: &str = "\
Usage: threefs gc-worker cache DIR TABLE [--max-age=SECONDS] [--max-bytes=BYTES]
       threefs gc-worker files DIR [--max-share=SHARE]
       threefs gc-worker blobs DIR TABLE [--min-live=SHARE] [--retention=SECONDS]

Make one pass and print a report.

  cache  Remove KVCache blobs beyond their age, then the oldest beyond the
         limit in bytes. Storage does not record reads yet, so the order is
         that of creation.
  files  Remove file chunks whose inode no longer exists. Refuses if more than
         SHARE of all inodes with chunks are missing (default 0.05).
  blobs  Compact BlobKV chunks with less than SHARE of live bytes (default
         0.5), and forget deletions older than --retention (default 7 days).

A worker for servers does not exist yet.";

/// Chains examined at once.
const CONCURRENCY: usize = 4;

fn value<T: FromStr>(option: &str, name: &str) -> Result<Option<T>> {
    let Some(value) = option.strip_prefix(name) else {
        return Ok(None);
    };
    match value.parse() {
        Ok(value) => Ok(Some(value)),
        Err(_) => Err(invalid(format!("invalid {option}"))),
    }
}

fn cache_rules(options: &[&str]) -> Result<CacheRules> {
    let mut rules = CacheRules {
        recency: Recency::Created,
        ..CacheRules::default()
    };
    for option in options {
        if let Some(seconds) = value(option, "--max-age=")? {
            rules.max_age = Some(Duration::from_secs(seconds));
        } else if let Some(bytes) = value(option, "--max-bytes=")? {
            rules.max_bytes = Some(bytes);
        } else {
            return Err(invalid(USAGE));
        }
    }
    Ok(rules)
}

fn file_rules(options: &[&str]) -> Result<FileRules> {
    // Nothing else can use the cluster meanwhile, so waiting adds nothing.
    let mut rules = FileRules {
        wait: Duration::ZERO,
        ..FileRules::default()
    };
    for option in options {
        rules.max_share = value(option, "--max-share=")?.ok_or_else(|| invalid(USAGE))?;
    }
    Ok(rules)
}

fn blob_rules(options: &[&str]) -> Result<BlobRules> {
    let mut rules = BlobRules::default();
    for option in options {
        if let Some(share) = value(option, "--min-live=")? {
            rules.min_live = share;
        } else if let Some(seconds) = value(option, "--retention=")? {
            rules.retention = Some(Duration::from_secs(seconds));
        } else {
            return Err(invalid(USAGE));
        }
    }
    Ok(rules)
}

fn finish(out: &mut impl Write, report: &impl Debug, failures: &Failures) -> Result<()> {
    writeln!(out, "{report:#?}")?;
    match &failures.first {
        Some((_, error)) => Err(ThreeFsError::new(error.code(), failures.to_string())),
        None => Ok(()),
    }
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if local::asks_for_help(args) {
        return local::help(out, USAGE);
    }
    let all = local::chain_ids;
    match local::strings(args)[..] {
        ["cache", dir, table, ref options @ ..] => {
            let rules = cache_rules(options)?;
            local::run(async {
                let client = Arc::new(kvcache::client(local::chains(dir).await?, table)?);
                let clock = system_clock();
                let it = CacheCollector::new(client, NotTracked, all(), rules, CONCURRENCY, clock)?;
                let report = it.run().await;
                finish(out, &report, &report.failures)
            })
        }
        ["files", dir, ref options @ ..] => {
            let rules = file_rules(options)?;
            local::run(async {
                let (meta, store, _) = local::files(dir).await?;
                let clock = system_clock();
                let it = FileCollector::new(store, meta, all(), rules, CONCURRENCY, clock)?;
                let report = it.run().await;
                finish(out, &report, &report.failures)?;
                if report.refused {
                    return Err(ThreeFsError::new(
                        StatusCode::PreconditionFailed,
                        "nothing removed: too many inodes are missing",
                    ));
                }
                Ok(())
            })
        }
        ["blobs", dir, table, ref options @ ..] => {
            let rules = blob_rules(options)?;
            local::run(async {
                let client = Arc::new(blobkv::client(local::chains(dir).await?, table)?);
                let it = BlobCollector::new(client, all(), all(), rules, CONCURRENCY)?;
                let report = it.run().await;
                finish(out, &report, &report.failures)
            })
        }
        _ => Err(invalid(USAGE)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_client::kvcache::{BlobKey, WriteBlob};
    use threefs_client::{ChunkStore, FileStore};
    use threefs_core::{ChainId, InodeId};
    use threefs_proto::services::{ROOT_INODE, file_chunk_id};

    fn call(args: &[&str]) -> Result<String> {
        let args: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
        let mut out = Vec::new();
        run(&args, &mut out).map(|()| String::from_utf8(out).unwrap())
    }

    #[test]
    fn one_pass_removes_what_the_rules_say() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-gc-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let name = dir.to_str().unwrap();
        local::run(async {
            let store = local::chains(name).await?;
            let cache = kvcache::client(store.clone(), "t")?;
            let writes: Vec<_> = (0..4_u8)
                .map(|i| WriteBlob::new(BlobKey::root(vec![i]), vec![i; 1000]))
                .collect();
            for outcome in cache.write(&writes).await {
                outcome?;
            }
            // Only the root inode exists.
            for inode in [ROOT_INODE, InodeId(77)] {
                let id = file_chunk_id(inode, 0, 0);
                store.write(ChainId(2), id, 0, vec![1].into()).await?;
            }
            Ok(())
        })
        .unwrap();
        let report = call(&["cache", name, "t", "--max-bytes=2500"]).unwrap();
        assert!(report.contains("evicted: 2"), "{report}");
        let refused = call(&["files", name]).unwrap_err();
        assert_eq!(refused.code(), StatusCode::PreconditionFailed);
        let report = call(&["files", name, "--max-share=0.5"]).unwrap();
        assert!(report.contains("removed_chunks: 1"), "{report}");
        call(&["blobs", name, "t", "--min-live=0.9"]).unwrap();
        let left = local::run(async {
            let store = local::chains(name).await?;
            store.list(ChainId(2), vec![0, 0], None, 9).await
        });
        assert_eq!(left.unwrap(), [file_chunk_id(ROOT_INODE, 0, 0)]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn bad_arguments_are_refused_before_anything_is_opened() {
        for args in [
            &[][..],
            &["cache", "/nonexistent/x"],
            &["cache", "/nonexistent/x", "t", "--max-age=soon"],
            &["cache", "/nonexistent/x", "t", "--max-idle=5"],
            &["files", "/nonexistent/x", "extra"],
            &["blobs", "/nonexistent/x", "t", "--max-age=5"],
        ] {
            assert_eq!(call(args).unwrap_err().code(), StatusCode::InvalidArgument);
        }
        assert!(call(&["--help"]).unwrap().contains("gc-worker files"));
    }
}
