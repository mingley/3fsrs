//! Throughput of the clients on durable three-way replicated chains, all in
//! this process and over loopback TCP.
//!
//! `client_load DIR [SECONDS]` creates DIR and leaves it behind.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::fs::{ChainTables, PutMode, StoredFiles};
use threefs_client::kvcache::{BlobKey, ReadBlob, WriteBlob};
use threefs_client::{
    FsClient, FsConfig, KvCacheClient, KvCacheConfig, OpenOptions, Placement, ReplicatedStore,
    Spread,
};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ClientId, Gid, Result, Uid, UserInfo,
};
use threefs_meta::{FixedChains, LogOptions, MetaStore, PartitionedKv, StoreOptions, SystemClock};
use threefs_proto::services::{Access, DEFAULT_CHUNK, Layout, PathAt};
use threefs_storage::LocalChain;

const CHAINS: u32 = 4;
const FILE: u64 = 256 << 20;

/// Repeat a call from `tasks` tasks for a while and print its rate.
async fn measure<F, Fut>(name: &str, tasks: u64, bytes: u64, time: Duration, call: F)
where
    F: Fn(u64) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send,
{
    let call = Arc::new(call);
    let next = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut workers = Vec::new();
    for _ in 0..tasks {
        let (call, next) = (call.clone(), next.clone());
        workers.push(tokio::spawn(async move {
            let mut times = Vec::new();
            while start.elapsed() < time {
                let began = Instant::now();
                call(next.fetch_add(1, Ordering::Relaxed)).await.unwrap();
                times.push(began.elapsed());
            }
            times
        }));
    }
    let mut times = Vec::new();
    for worker in workers {
        times.extend(worker.await.unwrap());
    }
    let seconds = start.elapsed().as_secs_f64();
    times.sort_unstable();
    let rate = times.len() as f64 / seconds;
    println!(
        "{name:<28} {tasks:>3} tasks {rate:>9.0}/s {:>8.1} MB/s  p50 {:>8.0?}  p99 {:>8.0?}",
        rate * bytes as f64 / 1e6,
        times[times.len() / 2],
        times[times.len() * 99 / 100],
    );
}

fn scatter(n: u64, limit: u64) -> u64 {
    (n.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20) % limit.max(1)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let dir = args.first().expect("usage: client_load DIR [SECONDS]");
    let seconds = args.get(1).map_or(2.0, |s| s.parse().expect("SECONDS"));
    let time = Duration::from_secs_f64(seconds);
    let root = Path::new(dir);
    let ids: Vec<_> = (1..=CHAINS).map(ChainId).collect();
    let mut chains = Vec::new();
    for id in &ids {
        let path = root.join(format!("chain-{}", id.get()));
        chains.push((*id, Arc::new(LocalChain::open(&path).await?)));
    }
    let store = Arc::new(ReplicatedStore::new(chains, Duration::from_secs(10)));
    let tables = ChainTables::default();
    let (table, version) = (ChainTableId(1), ChainTableVersion(1));
    tables.insert(table, version, ids.clone());
    let meta = MetaStore::open(
        PartitionedKv::open(&root.join("meta"), 256, LogOptions::default())?,
        StoredFiles::new(store.clone(), tables.clone(), 16),
        FixedChains {
            table,
            version,
            chains: CHAINS,
        },
        SystemClock,
        Layout::template(table, DEFAULT_CHUNK, CHAINS),
        StoreOptions::default(),
    )
    .await?;
    let fs = FsClient::start(meta, store.clone(), tables, FsConfig::default()).await?;
    let user = UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
    };
    let options = OpenOptions::new(Access::ReadWrite).create(0o644);
    let file = fs.open(&user, PathAt::root("data"), options).await?;
    let file = Arc::new(file);
    let block = Bytes::from(vec![7; 4 << 20]);

    for (name, len, tasks) in [
        ("file write 4 MiB", 4_u64 << 20, 1),
        ("file write 4 MiB", 4 << 20, 4),
        ("file write 512 KiB", 512 << 10, 16),
        ("file overwrite 4 KiB", 4 << 10, 64),
    ] {
        let (file, block) = (file.clone(), block.clone());
        measure(name, tasks, len, time, move |n| {
            let (file, data) = (file.clone(), block.slice(..len as usize));
            async move { file.write_at(n * len % FILE, data).await }
        })
        .await;
    }
    for at in 0..FILE >> 22 {
        file.write_at(at << 22, block.clone()).await?;
    }
    file.sync().await?;
    for (name, len, tasks) in [
        ("file read 4 MiB", 4_u64 << 20, 1),
        ("file read 4 MiB", 4 << 20, 8),
        ("file random read 4 KiB", 4 << 10, 1),
        ("file random read 4 KiB", 4 << 10, 64),
    ] {
        let file = file.clone();
        measure(name, tasks, len, time, move |n| {
            let file = file.clone();
            async move {
                let at = scatter(n, FILE / len) * len;
                assert_eq!(file.read_at(at, len as usize).await?.len() as u64, len);
                Ok(())
            }
        })
        .await;
    }
    {
        let (fs, user) = (fs.clone(), user.clone());
        measure("create, write 4 KiB, close", 32, 4096, time, move |n| {
            let (fs, user) = (fs.clone(), user.clone());
            async move {
                let options = OpenOptions::new(Access::Write).create(0o644);
                let path = PathAt::root(format!("small-{n}"));
                let file = fs.open(&user, path, options).await?;
                file.write_at(0, Bytes::from_static(&[1; 4096])).await?;
                file.close().await
            }
        })
        .await;
    }
    // The same files again, without the metadata service.
    let path = || PathAt::root("blobs");
    fs.make_blob_directory(&user, path(), 0o755, None).await?;
    let blobs = Arc::new(fs.blob_directory(&user, path()).await?);
    for n in 0..1000 {
        let options = OpenOptions::new(Access::Write).create(0o644);
        let path = PathAt::root(format!("old-{n}"));
        let file = fs.open(&user, path, options).await?;
        file.write_at(0, Bytes::from_static(&[1; 4096])).await?;
        file.close().await?;
        let name = format!("old-{n}");
        let data = Bytes::from_static(&[1; 4096]);
        blobs.put(name.as_bytes(), data, PutMode::Create).await?;
    }
    {
        let blobs = blobs.clone();
        measure("blob put 4 KiB", 32, 4096, time, move |n| {
            let blobs = blobs.clone();
            async move {
                let (name, data) = (format!("small-{n}"), Bytes::from_static(&[1; 4096]));
                let put = blobs.put(name.as_bytes(), data, PutMode::Create);
                put.await.map(|_| ())
            }
        })
        .await;
    }
    {
        let (fs, user) = (fs.clone(), user.clone());
        measure("open, read 4 KiB", 32, 4096, time, move |n| {
            let (fs, user) = (fs.clone(), user.clone());
            async move {
                let path = PathAt::root(format!("old-{}", scatter(n, 1000)));
                let file = fs.open(&user, path, OpenOptions::new(Access::Read)).await?;
                assert_eq!(file.read_at(0, 4096).await?.len(), 4096);
                Ok(())
            }
        })
        .await;
    }
    measure("blob open, read 4 KiB", 32, 4096, time, move |n| {
        let blobs = blobs.clone();
        async move {
            let name = format!("old-{}", scatter(n, 1000));
            let blob = blobs.open(name.as_bytes()).await?;
            assert_eq!(blob.read_at(0, 4096).await?.len(), 4096);
            Ok(())
        }
    })
    .await;
    let placement = Placement::new(ids, CHAINS as usize, Spread::Key)?;
    let config = KvCacheConfig::new("bench", placement);
    let cache = Arc::new(KvCacheClient::new(store, ClientId(1), config)?);
    let key = |n: u64| BlobKey::root(Bytes::copy_from_slice(&n.to_be_bytes()));
    for (name, len) in [("KVCache put", 4096_usize), ("KVCache put", 128 << 10)] {
        let (writer, block) = (cache.clone(), block.clone());
        measure(&format!("{name} {len}"), 32, len as u64, time, move |n| {
            let (cache, data) = (writer.clone(), block.slice(..len));
            async move {
                let mut write = WriteBlob::new(key(n % 1000 + len as u64 * 1000), data);
                write.overwrite = true;
                cache.write(&[write]).await.remove(0).map(|_| ())
            }
        })
        .await;
        let writes: Vec<_> = (0..1000)
            .map(|n| WriteBlob::new(key(n + len as u64 * 1000), block_of(len)))
            .collect();
        for part in writes.chunks(100) {
            for written in cache.write(part).await {
                written?;
            }
        }
        let cache = cache.clone();
        measure(
            &format!("KVCache get {len}"),
            32,
            len as u64,
            time,
            move |n| {
                let cache = cache.clone();
                async move {
                    let read = ReadBlob {
                        key: key(scatter(n, 1000) + len as u64 * 1000),
                        len_hint: len,
                    };
                    let blob = cache.read(&[read]).await.remove(0)?;
                    assert_eq!(blob.expect("present").data.len(), len);
                    Ok(())
                }
            },
        )
        .await;
    }
    file.close().await
}

fn block_of(len: usize) -> Bytes {
    vec![7; len].into()
}
