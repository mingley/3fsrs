//! Large files that go straight to stripes, in a cluster of separate
//! processes. Storage servers get killed while clients write, writers give up
//! in the middle, and the erasure coding daemon works on the same chunks.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_client::OpenOptions;
use threefs_client::fs::{File, PutMode};
use threefs_core::{ChainId, Result};
use threefs_ec::{Chains, RemoteChains, RowState};
use threefs_proto::services::{Access, PathAt, RemoveKind};

mod stripe_site;
use stripe_site::{FRAGMENTS, Files, SERVERS, Site, Store, chains, root};

const CHUNK: usize = 64 << 10;
/// Chunks in the file of each writer.
const LENGTH: usize = 24;
const WRITERS: usize = 4;
const LIMIT: Duration = Duration::from_secs(90);

/// Different at every position and for every seed.
fn pattern(len: usize, seed: usize) -> Bytes {
    let word =
        |i: usize| ((i / 8 + 1) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ ((seed as u64) << 7);
    (0..len).map(|i| word(i).to_le_bytes()[i % 8]).collect()
}

async fn open(files: &Files, name: &str) -> Result<File<threefs_client::fs::RemoteMeta, Store>> {
    let options = OpenOptions::new(Access::ReadWrite).create(0o644);
    files
        .open(&root(), PathAt::root(name.to_owned()), options)
        .await
}

async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !done().await {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Keys and fragments in storage: replicated values, stripes, fragments.
async fn count(site: &Site) -> Result<[usize; 3]> {
    let (_, cluster) = site.connect(None).await?;
    let all = RemoteChains::connect(cluster.storage().clone(), cluster.routes().clone()).await?;
    let mut counts = [0; 3];
    let list = async |chain| {
        let (mut rows, mut after) = (Vec::new(), None);
        loop {
            let (more, next) = all.list(chain, &[], after.as_ref(), 256).await?;
            rows.extend(more);
            after = next;
            if after.is_none() {
                return Ok::<_, threefs_core::ThreeFsError>(rows);
            }
        }
    };
    for chain in chains() {
        for row in list(chain).await? {
            match row.state {
                RowState::Data(_) => counts[0] += 1,
                RowState::Sealed(_) => counts[1] += 1,
                state => panic!("unexpected {state:?}"),
            }
        }
    }
    for index in 0..SERVERS as u32 {
        counts[2] += list(ChainId(FRAGMENTS + index)).await?.len();
    }
    Ok(counts)
}

/// Rewrites a file again and again, mostly whole chunks, and checks it.
async fn work(
    files: Files,
    writer: usize,
    rounds: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
) -> Bytes {
    let file = open(&files, &format!("file-{writer}")).await.unwrap();
    let mut model = vec![0; LENGTH * CHUNK];
    let mut round = 0;
    while !stop.load(Ordering::Relaxed) {
        // Four chunks at once, from a different place each time.
        let at = (round * 5 % (LENGTH - 3)) * CHUNK;
        let data = pattern(4 * CHUNK, writer * 1000 + round);
        model[at..at + data.len()].copy_from_slice(&data);
        file.write_at(at as u64, data).await.unwrap();
        // Now and then a few bytes across the border of two chunks.
        if round % 4 == 3 {
            let at = at + CHUNK - 50;
            let data = pattern(100, round);
            model[at..at + 100].copy_from_slice(&data);
            file.write_at(at as u64, data).await.unwrap();
        }
        if round % 6 == 5 {
            // Start over with stripes, as chunks changed in place stay copies.
            file.truncate(0).await.unwrap();
            model.fill(0);
            file.truncate(model.len() as u64).await.unwrap();
        }
        let found = file.read_at(0, model.len()).await.unwrap();
        assert!(
            found[..] == model[..found.len()],
            "writer {writer} round {round}"
        );
        assert!(model[found.len()..].iter().all(|&byte| byte == 0));
        round += 1;
        rounds.fetch_add(1, Ordering::Relaxed);
    }
    file.truncate(0).await.unwrap();
    let last = pattern(LENGTH * CHUNK, writer);
    file.write_at(0, last.clone()).await.unwrap();
    file.close().await.unwrap();
    last
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripes_survive_lost_servers_and_lost_writers() -> Result<()> {
    let name = format!("stripes-{}", std::process::id());
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let mut site = Site::new(Path::new(env!("CARGO_BIN_EXE_threefs")), dir, CHUNK as u32);
    let (files, _cluster) = site.connect(Some(0)).await?;
    let empty = count(&site).await?;
    assert_eq!(empty[1..], [0, 0]);

    // A quiet cluster takes every full chunk as a stripe, and no other.
    let file = open(&files, "quiet").await?;
    let data = pattern(3 * CHUNK + 10, 7);
    file.write_at(0, data.clone()).await?;
    file.close().await?;
    assert_eq!(count(&site).await?, [empty[0] + 1, 3, 18]);
    // Without room for stripes, or below the size where they start.
    let (plain, _other) = site.connect(Some(2 * CHUNK as u64)).await?;
    let file = open(&plain, "small").await?;
    file.write_at(0, data.slice(..3 * CHUNK)).await?;
    file.close().await?;
    assert_eq!(count(&site).await?, [empty[0] + 3, 4, 24]);
    // A blob in small pieces. Its head and its end are no full chunks.
    let (user, path) = (root(), PathAt::root("blobs"));
    files
        .make_blob_directory(&user, path.clone(), 0o755, None)
        .await?;
    let blobs = files.blob_directory(&user, path).await?;
    let blob = pattern(6 * CHUNK, 9);
    for (mode, stripes) in [(PutMode::Create, 9), (PutMode::Replace, 9)] {
        let mut writer = blobs.begin(b"x", mode).await?;
        for piece in blob.chunks(9000) {
            let piece = blob.slice_ref(piece);
            writer.write_at(writer.length(), piece).await?;
        }
        writer.commit().await?;
        let [copies, sealed, _] = count(&site).await?;
        assert_eq!([copies, sealed], [empty[0] + 5, stripes]);
        assert_eq!(blobs.open(b"x").await?.read_at(0, blob.len()).await?, blob);
    }

    // Impatient, so that it gets in the way of the writers.
    let managers = site.managers.clone();
    let options = "--cold-after=2 --orphan-after=1 --convert-every=1 --maintain-every=1";
    let mut run = vec!["ec-worker", "run", &managers];
    run.extend(options.split(' '));
    site.serve(&run);

    let rounds = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = Vec::new();
    for writer in 0..WRITERS {
        let (rounds, stop) = (rounds.clone(), stop.clone());
        writers.push(tokio::spawn(work(files.clone(), writer, rounds, stop)));
    }
    let progress = async |more: usize| {
        let target = rounds.load(Ordering::Relaxed) + more;
        let what = format!("{more} more rounds");
        eventually(&what, async || rounds.load(Ordering::Relaxed) >= target).await;
    };
    progress(12).await;
    for server in [1, 4] {
        site.kill(server);
        progress(12).await;
        // Writers that disappear at any point leave fragments behind.
        for attempt in 0..10 {
            let file = open(&files, "abandoned").await?;
            let write = file.write_at(0, pattern(8 * CHUNK, attempt));
            let _ = tokio::time::timeout(Duration::from_millis(attempt as u64 * 2), write).await;
        }
        site.restart(server);
        progress(12).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut expected = Vec::new();
    for writer in writers {
        expected.push(writer.await.unwrap());
    }

    // Two clients that write the same chunks: each ends as one or the other.
    let (rival, _rivals) = site.connect(Some(0)).await?;
    let (ours, theirs) = (open(&files, "both").await?, open(&rival, "both").await?);
    let versions = [21, 22].map(|seed| pattern(8 * CHUNK, seed));
    for _ in 0..10 {
        let (a, b) = tokio::join!(
            ours.write_at(0, versions[0].clone()),
            theirs.write_at(0, versions[1].clone())
        );
        a.and(b)?;
        let found = ours.read_at(0, 8 * CHUNK).await?;
        for (index, chunk) in found.chunks(CHUNK).enumerate() {
            let at = index * CHUNK..(index + 1) * CHUNK;
            assert!(versions.iter().any(|v| v[at.clone()] == *chunk), "mixed");
        }
    }
    ours.close().await?;
    theirs.close().await?;

    // The worker removes what the lost writers and all rewrites left.
    for name in ["both", "abandoned"] {
        let at = PathAt::root(name.to_owned());
        files.remove(&root(), at, RemoveKind::Any).await?;
    }
    eventually("only fragments in use remain", async || {
        let [_, stripes, fragments] = count(&site).await.unwrap();
        println!("{stripes} stripes and {fragments} fragments");
        fragments == 6 * stripes && stripes >= WRITERS * LENGTH / 2
    })
    .await;
    // Any two servers can be lost for good.
    for server in [0, 3] {
        site.kill(server);
        for (writer, expected) in expected.iter().enumerate() {
            let file = open(&files, &format!("file-{writer}")).await?;
            assert!(file.read_at(0, expected.len()).await? == *expected);
        }
        let file = open(&files, "quiet").await?;
        assert_eq!(file.read_at(0, data.len()).await?, data);
        assert_eq!(blobs.open(b"x").await?.read_at(0, blob.len()).await?, blob);
    }
    Ok(())
}
