//! Small random reads from a running cluster, one by one and in batches.
//!
//! `batch_load MANAGERS [SECONDS] [MIB]` creates files of MIB MiB, 64 by
//! default, in the root of the file system and removes them in the end. The
//! mount of the same cluster gives the third number, see `mount_load`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::{Cluster, ClusterConfig, FsClient, FsConfig, OpenOptions, ReadAt};
use threefs_core::{Gid, Result, Uid, UserInfo};
use threefs_proto::services::{Access, PathAt, RemoveKind};

const FILES: u64 = 16;
const LEN: usize = 4096;
/// Reads that are under way at the same time.
const DEPTH: [usize; 3] = [16, 256, 4096];

fn scatter(n: u64, limit: u64) -> u64 {
    (n.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20) % limit
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let usage = "usage: batch_load MANAGERS [SECONDS] [MIB]";
    let managers = args.first().expect(usage).split(',').map(String::from);
    let time = args.get(1).map_or(2.0, |s| s.parse().expect(usage));
    let time = Duration::from_secs_f64(time);
    let size = args.get(2).map_or(64, |s| s.parse::<u64>().expect(usage)) << 20;

    let cluster = Cluster::connect(managers.collect(), ClusterConfig::default()).await?;
    let (store, tables) = (cluster.store().clone(), cluster.tables().clone());
    let fs = FsClient::start(cluster.metadata(), store, tables, FsConfig::default()).await?;
    let user = UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
    };
    let name = |n| format!("batch-load-{}-{n}", std::process::id());
    let mut files = Vec::new();
    for n in 0..FILES {
        let options = OpenOptions::new(Access::ReadWrite).create(0o600);
        let file = fs.open(&user, PathAt::root(name(n)), options).await?;
        for at in (0..size).step_by(1 << 20) {
            file.write_at(at, Bytes::from(vec![n as u8; 1 << 20]))
                .await?;
        }
        file.sync().await?;
        files.push(file);
    }
    let files = Arc::new(files);
    let next = Arc::new(AtomicU64::new(0));

    for depth in DEPTH {
        for batch in [1, 16, 256, 1024] {
            if batch > depth {
                continue;
            }
            let start = Instant::now();
            let mut tasks = Vec::new();
            for _ in 0..depth / batch {
                let (fs, files, next) = (fs.clone(), files.clone(), next.clone());
                tasks.push(tokio::spawn(async move {
                    let mut count = 0;
                    while start.elapsed() < time {
                        let first = next.fetch_add(batch as u64, Ordering::Relaxed);
                        let at = |n| (scatter(n, FILES), scatter(n ^ 0x55, size / LEN as u64));
                        if batch == 1 {
                            let (file, block) = at(first);
                            let offset = block * LEN as u64;
                            let data = files[file as usize].read_at(offset, LEN).await?;
                            assert_eq!((data.len(), data[9]), (LEN, file as u8));
                        } else {
                            let places: Vec<_> = (first..).take(batch).map(at).collect();
                            let read = |(file, block): &(u64, u64)| ReadAt {
                                file: &files[*file as usize],
                                offset: block * LEN as u64,
                                len: LEN,
                            };
                            let reads: Vec<_> = places.iter().map(read).collect();
                            let answers = fs.read_many(&reads).await;
                            for ((file, _), data) in places.iter().zip(answers) {
                                let data = data?;
                                assert_eq!((data.len(), data[9]), (LEN, *file as u8));
                            }
                        }
                        count += batch;
                    }
                    Ok::<_, threefs_core::ThreeFsError>(count)
                }));
            }
            let mut count = 0;
            for task in tasks {
                count += task.await.expect("no panic")?;
            }
            let rate = count as f64 / start.elapsed().as_secs_f64();
            println!("{depth:>5} reads under way in batches of {batch:>4}: {rate:>8.0}/s");
        }
    }
    for n in 0..FILES {
        fs.remove(&user, PathAt::root(name(n)), RemoveKind::File)
            .await?;
    }
    Ok(())
}
