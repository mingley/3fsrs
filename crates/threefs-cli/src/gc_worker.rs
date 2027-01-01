//! Garbage collection on a local or a running cluster.

mod cluster;

use std::fmt::Debug;
use std::io::Write;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use threefs_client::system_clock;
use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_gc::{
    BlobCollector, BlobRules, CacheCollector, CacheRules, Failures, FileCollector, FileReport,
    FileRules, NotTracked, Recency,
};

use crate::local::{self, invalid};
use crate::{blobkv, kvcache};

const USAGE: &str = "\
Usage: threefs gc-worker cache DIR TABLE [--max-age=SECONDS] [--max-idle=SECONDS]
                               [--max-bytes=BYTES] [--every=SECONDS]
                               [--concurrency=N]
       threefs gc-worker files DIR [--max-share=SHARE] [--wait=SECONDS]
                               [--every=SECONDS] [--concurrency=N]
       threefs gc-worker blobs DIR TABLE [--min-live=SHARE] [--retention=SECONDS]
                               [--every=SECONDS] [--concurrency=N]

Make one pass and print a report. On a running cluster, --every repeats it until
SIGINT or SIGTERM, with this pause in between and one line per pass. A worker
can be killed at any time, and several can run at once. --concurrency trades the
time of a pass against the delay of other clients: removals at once per chain
for cache (default 16), chains at once for files and blobs (default 4).

  cache  Remove KVCache blobs written more than --max-age ago or not read for
         --max-idle, then the least recently read beyond --max-bytes. A DIR does
         not record reads, so --max-idle is refused there and --max-bytes goes
         by creation.
  files  Remove file chunks whose inode has been missing for --wait. That is a
         day on a running cluster, so only a worker with --every gets to remove
         anything, and 0 in a DIR. Refuses if more than SHARE of all inodes with
         chunks are missing (default 0.05).
  blobs  Compact BlobKV chunks with less than SHARE of live bytes (default
         0.5), and forget deletions older than --retention (default 7 days).";

enum Work {
    Cache { table: String, rules: CacheRules },
    Files { rules: FileRules },
    Blobs { table: String, rules: BlobRules },
}

impl Work {
    fn name(&self) -> &'static str {
        match self {
            Self::Cache { .. } => "cache",
            Self::Files { .. } => "files",
            Self::Blobs { .. } => "blobs",
        }
    }
}

fn number<T: FromStr>(option: &str, value: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| invalid(format!("invalid {option}")))
}

struct Options {
    work: Work,
    /// The pause between two passes of a daemon.
    every: Option<Duration>,
    /// See [`USAGE`].
    concurrency: usize,
}

fn parse(args: &[&str], cluster: bool) -> Result<Options> {
    let (mut work, options) = match *args {
        ["cache", _, table, ref options @ ..] => {
            let recency = if cluster {
                Recency::Read
            } else {
                Recency::Created
            };
            let rules = CacheRules {
                recency,
                ..CacheRules::default()
            };
            let table = table.to_owned();
            (Work::Cache { table, rules }, options)
        }
        ["files", _, ref options @ ..] => {
            let mut rules = FileRules::default();
            if !cluster {
                // Nothing else can use it meanwhile, so waiting adds nothing.
                rules.wait = Duration::ZERO;
            }
            (Work::Files { rules }, options)
        }
        ["blobs", _, table, ref options @ ..] => {
            let (table, rules) = (table.to_owned(), BlobRules::default());
            (Work::Blobs { table, rules }, options)
        }
        _ => return Err(invalid(USAGE)),
    };
    let mut every = None;
    let mut concurrency = if matches!(work, Work::Cache { .. }) {
        16
    } else {
        4
    };
    for option in options {
        let (name, value) = option.split_once('=').ok_or_else(|| invalid(USAGE))?;
        let time = || number(option, value).map(Duration::from_secs);
        match (name, &mut work) {
            ("--every", _) if cluster => {
                every = Some(time()?).filter(|every| !every.is_zero());
                if every.is_none() {
                    return Err(invalid("--every needs at least one second"));
                }
            }
            ("--concurrency", _) => {
                concurrency = number(option, value)?;
                if concurrency == 0 {
                    return Err(invalid("--concurrency needs at least one"));
                }
            }
            ("--max-age", Work::Cache { rules, .. }) => rules.max_age = Some(time()?),
            ("--max-idle", Work::Cache { rules, .. }) if cluster => rules.max_idle = Some(time()?),
            ("--max-bytes", Work::Cache { rules, .. }) => {
                rules.max_bytes = Some(number(option, value)?);
            }
            ("--max-share", Work::Files { rules }) => rules.max_share = number(option, value)?,
            ("--wait", Work::Files { rules }) => rules.wait = time()?,
            ("--min-live", Work::Blobs { rules, .. }) => rules.min_live = number(option, value)?,
            ("--retention", Work::Blobs { rules, .. }) => rules.retention = Some(time()?),
            ("--every" | "--max-idle", _) if !cluster => {
                return Err(invalid(format!("{name} needs a running cluster")));
            }
            _ => return Err(invalid(USAGE)),
        }
    }
    Ok(Options {
        work,
        every,
        concurrency,
    })
}

fn finish(out: &mut impl Write, report: &impl Debug, failures: &Failures) -> Result<()> {
    writeln!(out, "{report:#?}")?;
    match &failures.first {
        Some((_, error)) => Err(ThreeFsError::new(error.code(), failures.to_string())),
        None => Ok(()),
    }
}

fn refused(report: &FileReport) -> Result<()> {
    if report.refused {
        return Err(ThreeFsError::new(
            StatusCode::PreconditionFailed,
            "nothing removed: too many inodes are missing",
        ));
    }
    Ok(())
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if local::asks_for_help(args) {
        return local::help(out, USAGE);
    }
    let args = local::strings(args);
    let name = args.get(1).copied().unwrap_or_default();
    let managers = name.strip_prefix("cluster:");
    let options = parse(&args, managers.is_some())?;
    local::run(async {
        match managers {
            Some(managers) => cluster::run(managers, options, out).await,
            None => once(name, options, out).await,
        }
    })
}

async fn once(dir: &str, options: Options, out: &mut impl Write) -> Result<()> {
    let (all, clock) = (local::chain_ids, system_clock());
    let concurrency = options.concurrency;
    match options.work {
        Work::Cache { table, rules } => {
            let client = Arc::new(kvcache::client(local::chains(dir).await?, &table)?);
            let it = CacheCollector::new(client, NotTracked, all(), rules, concurrency, clock)?;
            let report = it.run().await;
            finish(out, &report, &report.failures)
        }
        Work::Files { rules } => {
            let (meta, store, _) = local::files(dir).await?;
            let it = FileCollector::new(store, meta, all(), rules, concurrency, clock)?;
            let report = it.run().await;
            finish(out, &report, &report.failures)?;
            refused(&report)
        }
        Work::Blobs { table, rules } => {
            let client = Arc::new(blobkv::client(local::chains(dir).await?, &table)?);
            let it = BlobCollector::new(client, all(), all(), rules, concurrency)?;
            let report = it.run().await;
            finish(out, &report, &report.failures)
        }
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
    fn concurrency_can_be_chosen() {
        let chosen = |args: &[&str]| parse(args, false).unwrap().concurrency;
        assert_eq!(chosen(&["cache", "d", "t"]), 16);
        assert_eq!(chosen(&["files", "d"]), 4);
        assert_eq!(chosen(&["blobs", "d", "t", "--concurrency=7"]), 7);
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
            &["files", "/nonexistent/x", "--every=5"],
            &["files", "cluster:127.0.0.1:1", "--every=0"],
            &["cache", "cluster:127.0.0.1:1,", "t"],
            &["cache", "/nonexistent/x", "t", "--concurrency=0"],
            &["files", "/nonexistent/x", "--concurrency=many"],
        ] {
            assert_eq!(call(args).unwrap_err().code(), StatusCode::InvalidArgument);
        }
        assert!(call(&["--help"]).unwrap().contains("gc-worker files"));
    }
}
