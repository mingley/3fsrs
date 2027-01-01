//! Collection, erasure coding and clients on nearly full disks.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::fs::PutMode;
use threefs_client::kvcache::{BlobKey, ReadBlob, WriteBlob};
use threefs_client::{
    ChunkStore, Cluster, Decision, Expect, KvCacheClient, KvCacheConfig, OpenOptions, Placement,
    Spread, system_clock,
};
use threefs_core::{ChainId, ChunkId, ClientId, InodeId, Result, StatusCode, ThreeFsError};
use threefs_ec::{Chains, Change, RemoteChains};
use threefs_gc::{CacheCollector, CacheRules, NotTracked, Recency};
use threefs_proto::services::{Access, PathAt, RemoveKind, file_chunk_id};

mod audit;
mod stripe_site;
use audit::{Audit, audit, free};
use stripe_site::{FRAGMENTS, Files, Site, Store, Targets, chains, root};

const CHUNK: usize = 64 << 10;
/// How long a large cached blob may take to write, twice.
const GRACE: Duration = Duration::from_secs(20);

fn site(name: &str) -> Site {
    let name = format!("{name}-{}", std::process::id());
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let program = Path::new(env!("CARGO_BIN_EXE_threefs"));
    let targets = Targets {
        slot: 1 << 20,
        bytes: 160 << 20,
        forget_minutes: 1,
    };
    Site::with_targets(program, dir, CHUNK as u32, targets)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_audit_finds_every_kind_of_leftover() -> Result<()> {
    let site = site("audit");
    let (files, cluster) = site.connect(Some(0)).await?;
    // One of each kind, all with their owners.
    let options = OpenOptions::new(Access::ReadWrite).create(0o644);
    let at = PathAt::root("file");
    let file = files.open(&root(), at, options).await?;
    let data = Bytes::from(vec![7; 2 * CHUNK + CHUNK / 2]);
    file.write_at(0, data.clone()).await?;
    let inode = file.inode().id;
    file.close().await?;
    let (user, path) = (root(), PathAt::root("blobs"));
    files
        .make_blob_directory(&user, path.clone(), 0o755, None)
        .await?;
    let blobs = files.blob_directory(&user, path).await?;
    blobs.put(b"x", data.clone(), PutMode::Create).await?;
    let placement = Placement::new(chains().collect(), 6, Spread::Key)?;
    let cache = KvCacheClient::new(
        cluster.store().clone(),
        ClientId(1),
        KvCacheConfig::new("t", placement),
    )?;
    let big = WriteBlob::new(BlobKey::root("big"), vec![1; 3 << 19]);
    cache.write(&[big]).await.remove(0)?;
    let found = audit(&cluster).await?;
    assert_eq!(found.problems, [] as [String; 0]);
    println!("{:?}", found.owned);

    let mut part = b"\x11t:big".to_vec();
    part.extend([9; 16]);
    part.extend([0, 0, 0, 1, 0, 0]);
    let mut other = vec![0x31];
    other.extend([0; 7]);
    other.extend([1; 1]);
    other.extend([9; 20]);
    let mut fragment = vec![0, 0, 0, 1, b'k', 0, 0];
    fragment.extend([9; 13]);
    for (id, why) in [
        (file_chunk_id(InodeId(1 << 40), 0, 0), "without inode"),
        (file_chunk_id(inode, 0, 3), "behind the end"),
        (file_chunk_id(inode, 1, 0), "earlier layout"),
        (ChunkId::new(part), "without head"),
        (ChunkId::new(other), "blob without"),
        (ChunkId::new(fragment), "no stripe names"),
        (ChunkId::new("odd"), "unknown"),
    ] {
        let chain = ChainId(2);
        let store = cluster.store();
        let put = store.put(chain, id.clone(), vec![1].into(), Expect::Absent);
        let Decision::Applied(version) = put.await? else {
            panic!("{id:?} exists");
        };
        let problems = audit(&cluster).await?.problems;
        assert_eq!(problems.len(), 1, "{why}: {problems:?}");
        assert!(problems[0].contains(why), "{why}: {problems:?}");
        store.remove(chain, id, version).await?;
    }
    assert_eq!(audit(&cluster).await?, found);

    // A stripe that lost a fragment.
    let fragments = ChainId(FRAGMENTS);
    let all = RemoteChains::connect(cluster.storage().clone(), cluster.routes().clone()).await?;
    let row = all.list(fragments, &[], None, 1).await?.0.remove(0);
    all.update(fragments, &row.id, row.version, Change::Remove)
        .await?;
    let problems = audit(&cluster).await?.problems;
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].contains("lacks fragment"), "{problems:?}");
    Ok(())
}

/// Different at every position and for every seed.
fn pattern(len: usize, seed: u64) -> Bytes {
    let word = |i: usize| ((i / 8 + 1) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (seed << 7);
    (0..len).map(|i| word(i).to_le_bytes()[i % 8]).collect()
}

/// What should be stored: length and seed, by name.
#[derive(Default)]
struct Model {
    files: BTreeMap<String, (usize, u64)>,
    blobs: BTreeMap<String, (usize, u64)>,
}

struct Clients {
    files: Files,
    cluster: Cluster,
    cache: Arc<KvCacheClient<Store>>,
}

fn full(error: &ThreeFsError) -> bool {
    error.code() == StatusCode::NoSpace
}

impl Clients {
    async fn new(site: &Site) -> Result<Self> {
        let (files, cluster) = site.connect(Some(0)).await?;
        let placement = Placement::new(chains().collect(), 6, Spread::Key)?;
        let config = KvCacheConfig {
            orphan_grace: GRACE,
            ..KvCacheConfig::new("keep", placement)
        };
        let cache = KvCacheClient::new(cluster.store().clone(), ClientId(1), config)?;
        let cache = Arc::new(cache);
        Ok(Self {
            files,
            cluster,
            cache,
        })
    }

    async fn write_file(&self, name: &str, len: usize, seed: u64) -> Result<()> {
        let options = OpenOptions::new(Access::ReadWrite).create(0o644);
        let at = PathAt::root(name.to_owned());
        let file = self.files.open(&root(), at, options).await?;
        let written = file.write_at(0, pattern(len, seed)).await;
        file.close().await?;
        written.map(drop)
    }

    async fn remove_file(&self, name: &str) -> Result<()> {
        let at = PathAt::root(name.to_owned());
        self.files
            .remove(&root(), at, RemoveKind::Any)
            .await
            .map(drop)
    }

    async fn write_blob(&self, name: &str, len: usize, seed: u64) -> Result<()> {
        let key = BlobKey::root(name.to_owned());
        let blob = WriteBlob::new(key, pattern(len, seed));
        self.cache.write(&[blob]).await.remove(0).map(drop)
    }

    /// Write until nothing fits any more. Returns the accepted bytes.
    async fn fill(&self, model: &mut Model, seed: &mut u64) -> Result<usize> {
        let (mut bytes, mut refused) = (0, 0);
        while refused < 20 {
            let mut calls = Vec::new();
            for _ in 0..8 {
                *seed += 1;
                let seed = *seed;
                let len =
                    [4 << 20, 1 << 20, 3 << 19, 100_000][seed as usize % 4] + seed as usize % 97;
                calls.push(async move {
                    let name = format!("{seed}");
                    let file = seed % 4 < 2;
                    let result = if file {
                        self.write_file(&name, len, seed).await
                    } else {
                        self.write_blob(&name, len, seed).await
                    };
                    (name, file, len, seed, result)
                });
            }
            for (name, file, len, seed, result) in futures(calls).await {
                match result {
                    Ok(()) => {
                        let place = if file {
                            &mut model.files
                        } else {
                            &mut model.blobs
                        };
                        place.insert(name, (len, seed));
                        bytes += len;
                    }
                    Err(error) => {
                        assert!(full(&error), "{name}: {error}");
                        refused += 1;
                        // Whatever arrived of it has to go.
                        if file {
                            self.remove_file(&name).await?;
                        } else {
                            self.cache.remove(&[BlobKey::root(name)]).await.remove(0)?;
                        }
                    }
                }
            }
        }
        Ok(bytes)
    }

    async fn check(&self, model: &Model) -> Result<()> {
        for (name, &(len, seed)) in &model.files {
            let options = OpenOptions::new(Access::Read);
            let at = PathAt::root(name.to_owned());
            let file = self.files.open(&root(), at, options).await?;
            assert!(
                file.read_at(0, len + 1).await? == pattern(len, seed),
                "file {name}"
            );
            file.close().await?;
        }
        for (name, &(len, seed)) in &model.blobs {
            let read = ReadBlob {
                key: BlobKey::root(name.to_owned()),
                len_hint: len,
            };
            let blob = self.cache.read(&[read]).await.remove(0)?;
            let blob = blob.unwrap_or_else(|| panic!("blob {name} is gone"));
            assert!(blob.data == pattern(len, seed), "blob {name}");
        }
        Ok(())
    }

    async fn empty(&self, model: &mut Model) -> Result<()> {
        while let Some((name, _)) = model.files.pop_first() {
            self.remove_file(&name).await?;
        }
        while let Some((name, _)) = model.blobs.pop_first() {
            self.cache.remove(&[BlobKey::root(name)]).await.remove(0)?;
        }
        Ok(())
    }
}

async fn futures<T: Send + 'static>(calls: Vec<impl Future<Output = T>>) -> Vec<T> {
    let mut done = Vec::new();
    let mut calls: Vec<_> = calls.into_iter().map(|call| Some(Box::pin(call))).collect();
    std::future::poll_fn(|cx| {
        for slot in &mut calls {
            if let Some(call) = slot
                && let Poll::Ready(output) = call.as_mut().poll(cx)
            {
                done.push(output);
                *slot = None;
            }
        }
        if calls.iter().all(Option::is_none) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    done
}

/// Wait until the workers have cleaned up. On a full chain, the erasure coding
/// worker cannot make sure that a stripe stays unfinished, so its fragments may
/// wait until there is room.
async fn settled(cluster: &Cluster, full: bool) -> Result<Audit> {
    let deadline = Instant::now() + 3 * GRACE;
    loop {
        let mut found = audit(cluster).await?;
        if full {
            let waits = |problem: &String| problem.ends_with("fragment that no stripe names");
            found.problems.retain(|problem| !waits(problem));
        }
        if found.problems.is_empty() {
            return Ok(found);
        }
        assert!(Instant::now() < deadline, "{:#?}", found.problems);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The cache collector of `gc-worker`, which has no option for a shorter grace.
async fn collect(cache: Arc<KvCacheClient<Store>>) {
    let all: Vec<_> = chains().collect();
    let rules = CacheRules {
        recency: Recency::Created,
        ..CacheRules::default()
    };
    let collector = CacheCollector::new(cache, NotTracked, all, rules, 4, system_clock()).unwrap();
    loop {
        collector.run().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "takes 8 minutes and 4 GB of disk"]
async fn full_disks_give_all_their_space_back() -> Result<()> {
    let mut site = site("reclaim");
    let managers = site.managers.clone();
    let options = "--cold-after=2 --orphan-after=1 --convert-every=1 --maintain-every=1";
    let mut run = vec!["ec-worker", "run", &managers];
    run.extend(options.split(' '));
    site.serve(&run);
    let cluster = format!("cluster:{managers}");
    let options = ["--wait=2", "--max-share=1", "--every=1"];
    site.serve(&[&["gc-worker", "files", &cluster][..], &options].concat());
    site.serve(&["gc-worker", "cache", &cluster, "keep", "--every=1"]);

    let clients = Clients::new(&site).await?;
    tokio::spawn(collect(clients.cache.clone()));
    let before = free(&clients.cluster).await?;
    let (mut model, mut seed, mut first) = (Model::default(), 0, 0);
    for round in 0..3 {
        let start = Instant::now();
        let bytes = clients.fill(&mut model, &mut seed).await?;
        let least = free(&clients.cluster).await?.into_values().min();
        println!(
            "round {round}: {} MiB in {:?}, least {least:?}",
            bytes >> 20,
            start.elapsed()
        );
        if round == 0 {
            first = bytes;
        }
        assert!(bytes > first / 10 * 9, "only {bytes} of {first} bytes fit");
        clients.check(&model).await?;
        let found = settled(&clients.cluster, true).await?;
        println!("{:?}", found.owned);
        clients.check(&model).await?;
        clients.empty(&mut model).await?;
        let start = Instant::now();
        loop {
            let now = free(&clients.cluster).await?;
            let missing: u64 = before
                .iter()
                .map(|(at, &free)| free.saturating_sub(now[at]))
                .sum();
            println!("{} KiB missing after {:?}", missing >> 10, start.elapsed());
            if missing == 0 {
                break;
            }
            assert!(
                start.elapsed() < Duration::from_secs(240),
                "{:?}",
                audit(&clients.cluster).await?
            );
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        assert_eq!(settled(&clients.cluster, false).await?, Audit::default());
    }
    Ok(())
}
