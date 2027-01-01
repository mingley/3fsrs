//! KVCache behaviour, including lost replies and racing writers.

mod support;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use support::{Flaky, Rng, chains, manual_clock, pattern, run};
use threefs_client::kvcache::{self, Blob, BlobKey, ReadBlob, WriteBlob, Written};
use threefs_client::{
    Attrs, ChunkStore, Expect, KvCacheClient, KvCacheConfig, Placement, Spread, WallClock,
};
use threefs_core::{ChainId, ChunkId, ChunkVer, ClientId, StatusCode};

const MIB: usize = 1 << 20;

fn client(store: &Flaky, id: u128, clock: &WallClock) -> KvCacheClient<Flaky> {
    let placement = Placement::new(chains(1..=5), 3, Spread::Key).unwrap();
    let mut config = KvCacheConfig::new("kv", placement);
    config.clock = clock.clone();
    config.orphan_grace = Duration::from_secs(60);
    KvCacheClient::new(store.clone(), ClientId(id), config).unwrap()
}

async fn get(client: &KvCacheClient<Flaky>, key: &BlobKey, hint: usize) -> Option<Blob> {
    let read = ReadBlob {
        key: key.clone(),
        len_hint: hint,
    };
    client.read(&[read]).await.remove(0).unwrap()
}

async fn put(client: &KvCacheClient<Flaky>, write: WriteBlob) -> Written {
    client.write(&[write]).await.remove(0).unwrap()
}

async fn collect_all(client: &KvCacheClient<Flaky>) -> usize {
    let mut removed = 0;
    for chain in chains(1..=5) {
        let mut after = None;
        loop {
            let page = client.collect(chain, after, 3).await.unwrap();
            assert_eq!(page.failures, []);
            removed += page.removed;
            after = page.next;
            if after.is_none() {
                break;
            }
        }
    }
    removed
}

#[test]
fn sizes_across_chunk_boundaries_round_trip_with_any_hint() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        for (i, len) in [0, 1, 4096, MIB - 16384 - 80, MIB, 3 * MIB + 17]
            .into_iter()
            .enumerate()
        {
            let key = BlobKey::new(vec![i as u8, 0, 255], &b"root"[..], 1);
            let mut write = WriteBlob::new(key.clone(), pattern(len, i as u64));
            write.parent = Some(Bytes::from_static(b"root"));
            write.attrs = Attrs::from([(b"a".to_vec(), vec![9; 700])]);
            let Written::Stored(stamp) = put(&client, write.clone()).await else {
                panic!("fresh key")
            };
            for hint in [0, len, usize::MAX] {
                let blob = get(&client, &key, hint).await.unwrap();
                assert_eq!(blob.data, write.data);
                assert_eq!(blob.meta.stamp, stamp);
                assert_eq!(blob.meta.parent, write.parent);
                assert_eq!(blob.meta.attrs, write.attrs);
            }
        }
    });
}

#[test]
fn an_ordinary_blob_costs_one_update_and_one_read() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let key = BlobKey::root(&b"k"[..]);
        put(&client, WriteBlob::new(key.clone(), pattern(512 << 10, 1))).await;
        assert_eq!(store.0.updates.load(Ordering::Relaxed), 1);
        assert_eq!(store.0.reads.load(Ordering::Relaxed), 0);
        get(&client, &key, 512 << 10).await.unwrap();
        assert_eq!(store.0.reads.load(Ordering::Relaxed), 1);
    });
}

#[test]
fn overwrite_and_remove_reclaim_every_chunk() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let key = BlobKey::root(&b"k"[..]);
        let mut write = WriteBlob::new(key.clone(), pattern(3 * MIB, 1));
        put(&client, write.clone()).await;
        assert_eq!(store.live(), 4);
        write.data = pattern(2 * MIB, 2);
        assert_eq!(put(&client, write.clone()).await, Written::Present);
        assert_eq!(get(&client, &key, 0).await.unwrap().data.len(), 3 * MIB);
        assert_eq!(store.live(), 4);
        write.overwrite = true;
        assert!(matches!(
            put(&client, write.clone()).await,
            Written::Stored(_)
        ));
        assert_eq!(get(&client, &key, 0).await.unwrap().data, write.data);
        assert_eq!(store.live(), 3);
        write.data = Bytes::from_static(b"small");
        put(&client, write).await;
        assert_eq!(store.live(), 1);
        let removed = client.remove(std::slice::from_ref(&key)).await.remove(0);
        assert_eq!(removed.unwrap().unwrap().len, 5);
        assert_eq!(client.remove(&[key]).await.remove(0), Ok(None));
        assert_eq!(store.live(), 0);
    });
}

#[test]
fn a_write_cut_at_any_step_is_invisible_and_collected_after_the_grace_period() {
    run(async {
        for cut in 1..=5 {
            let store = Flaky::default();
            let (time, clock) = manual_clock();
            let client = client(&store, 1, &clock);
            let key = BlobKey::root(&b"k"[..]);
            let mut write = WriteBlob::new(key.clone(), pattern(MIB, 1));
            put(&client, write.clone()).await;
            write.data = pattern(3 * MIB, 2);
            write.overwrite = true;
            store.0.cut.store(cut, Ordering::Relaxed);
            let outcome = client.write(&[write.clone()]).await.remove(0);
            store.0.cut.store(0, Ordering::Relaxed);
            // Three parts, the head, then the best-effort cleanup.
            assert_eq!(outcome.is_ok(), cut == 5);
            let expected = if cut == 5 {
                &write.data
            } else {
                &pattern(MIB, 1)
            };
            assert_eq!(&get(&client, &key, 0).await.unwrap().data, expected);
            assert_eq!(collect_all(&client).await, 0, "within the grace period");
            time.fetch_add(61_000_000, Ordering::Relaxed);
            collect_all(&client).await;
            assert_eq!(store.live(), if cut == 5 { 4 } else { 2 });
            assert_eq!(&get(&client, &key, 0).await.unwrap().data, expected);
        }
    });
}

#[test]
fn a_large_write_without_room_for_all_parts_leaves_none() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        // Two parts arrive, the others fail. Then storage works again.
        let (full, room) = (store.clone(), store.clone());
        store.before(false, 2, move || {
            full.0.cut.store(1, Ordering::Relaxed);
            full.before(true, 0, move || room.0.cut.store(0, Ordering::Relaxed));
        });
        let key = BlobKey::root("large");
        let write = WriteBlob::new(key.clone(), pattern(4 * MIB, 1));
        let refused = client.write(std::slice::from_ref(&write)).await.remove(0);
        assert_eq!(refused.unwrap_err().code(), StatusCode::TimedOut);
        assert_eq!(store.0.cut.load(Ordering::Relaxed), 0);
        assert_eq!(store.live(), 0);
        assert!(matches!(put(&client, write).await, Written::Stored(_)));
        assert!(get(&client, &key, 0).await.is_some());
    });
}

#[test]
fn a_large_write_that_outlives_its_parts_is_refused() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        store.before(false, 1, move || {
            time.fetch_add(3_600_000_000, Ordering::Relaxed);
        });
        let key = BlobKey::root(&b"k"[..]);
        let write = WriteBlob::new(key.clone(), pattern(3 * MIB, 1));
        let error = client.write(&[write]).await.remove(0).unwrap_err();
        assert_eq!(error.code(), StatusCode::TimedOut);
        assert_eq!(collect_all(&client).await, 3);
        assert_eq!(get(&client, &key, 0).await, None);
    });
}

#[test]
fn listing_pages_through_heads_and_conditional_removal_detects_change() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let keys: Vec<_> = (0..40_u8)
            .map(|i| BlobKey::new(vec![i], vec![i % 4 + 100], 1))
            .collect();
        let writes: Vec<_> = keys
            .iter()
            .map(|key| WriteBlob::new(key.clone(), key.key.clone()))
            .collect();
        assert!(client.write(&writes).await.iter().all(Result::is_ok));
        let mut found = Vec::new();
        for chain in chains(1..=5) {
            let mut after = None;
            loop {
                let page = client.list(chain, after, 3).await.unwrap();
                assert_eq!(page.failures, []);
                found.extend(page.items);
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
        }
        found.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(found.iter().map(|b| &b.key).collect::<Vec<_>>(), {
            keys.iter().collect::<Vec<_>>()
        });
        let mut write = writes[0].clone();
        write.overwrite = true;
        put(&client, write).await;
        assert_eq!(client.remove_listed(&found[0]).await, Ok(false));
        let again = client.find(&keys[..3]).await;
        let again: Vec<_> = again.into_iter().map(|blob| blob.unwrap()).collect();
        assert_ne!(again[0].as_ref(), Some(&found[0]), "replaced");
        assert_eq!(again[1].as_ref(), Some(&found[1]));
        assert_eq!(client.remove_listed(&found[1]).await, Ok(true));
        assert_eq!(client.find(&keys[1..2]).await, [Ok(None)]);
        assert_eq!(client.match_prefix(&keys).await, 1);
    });
}

fn table(store: &Flaky, name: &str, clock: &WallClock) -> KvCacheClient<Flaky> {
    let placement = Placement::new(chains(1..=5), 3, Spread::Key).unwrap();
    let config = KvCacheConfig {
        clock: clock.clone(),
        orphan_grace: Duration::from_secs(60),
        ..KvCacheConfig::new(name, placement)
    };
    KvCacheClient::new(store.clone(), ClientId(9), config).unwrap()
}

async fn all_tables(store: &Flaky) -> Vec<String> {
    let mut names = BTreeSet::new();
    for chain in chains(1..=5) {
        names.extend(kvcache::tables(store, chain).await.unwrap());
    }
    names.into_iter().collect()
}

#[test]
fn tables_are_found_whatever_their_names_and_keys() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        assert_eq!(all_tables(&store).await, [""; 0]);
        // Around the separator and its successor, and each other's prefixes.
        let mut names = [
            "a",
            "a!",
            "a9",
            "a;",
            "a;b",
            "a<",
            "aa",
            "b",
            "\u{e9}",
            "sixteen-bytes-16",
            "\0",
            "~",
        ];
        for name in names {
            let client = table(&store, name, &clock);
            for key in ["k", ":", ";", "a:", "\u{10ffff}"] {
                let write = WriteBlob::new(BlobKey::root(key), key);
                assert!(matches!(put(&client, write).await, Written::Stored(_)));
            }
        }
        names.sort_unstable();
        assert_eq!(all_tables(&store).await, names);

        // Only as long as something is left of it.
        let client = table(&store, "a;", &clock);
        for chain in chains(1..=5) {
            let done = client.clear(chain, b"", None, 100).await.unwrap();
            assert_eq!((done.changed, done.failures, done.next), (0, vec![], None));
        }
        names = names.map(|name| if name == "a;" { "" } else { name });
        let left: Vec<_> = names.into_iter().filter(|name| !name.is_empty()).collect();
        assert_eq!(all_tables(&store).await, left);

        // Parts without a head, as an interrupted write leaves them.
        let client = table(&store, "parts", &clock);
        store.0.cut.store(3, Ordering::Relaxed);
        let write = WriteBlob::new(BlobKey::root("k"), pattern(3 * MIB, 1));
        assert!(client.write(&[write]).await.remove(0).is_err());
        store.0.cut.store(0, Ordering::Relaxed);
        assert!(all_tables(&store).await.contains(&"parts".to_owned()));
    });
}

#[test]
fn clearing_removes_exactly_the_blobs_with_the_prefix() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let (mine, other) = (table(&store, "t", &clock), table(&store, "t2", &clock));
        let mut live = Vec::new();
        for i in 0..60_u8 {
            // One of them has parts.
            let data = pattern(if i == 7 { 3 * MIB } else { 10 }, i.into());
            let key = BlobKey::root(vec![b'a' + i % 3, b'/', i]);
            put(&mine, WriteBlob::new(key.clone(), data.clone())).await;
            put(&other, WriteBlob::new(key.clone(), data)).await;
            live.push(key);
        }
        let clear = async |prefix: &[u8]| {
            let (mut removed, mut bytes) = (0, 0);
            for chain in chains(1..=5) {
                let mut after = None;
                loop {
                    let done = mine.clear(chain, prefix, after, 3).await.unwrap();
                    assert_eq!((done.changed, done.failures), (0, vec![]));
                    removed += done.removed;
                    bytes += done.bytes;
                    after = done.next;
                    if after.is_none() {
                        break;
                    }
                }
            }
            (removed, bytes)
        };
        let before = store.live();
        assert_eq!(clear(b"b/").await, (20, 19 * 10 + 3 * MIB as u64));
        assert!(store.live() < before - 20, "parts went with their head");
        assert_eq!(clear(b"b/").await, (0, 0));
        for (i, key) in live.iter().enumerate() {
            assert_eq!(get(&mine, key, 0).await.is_some(), i % 3 != 1);
            assert!(get(&other, key, 0).await.is_some());
        }
        assert_eq!(clear(b"").await, (40, 400));
        assert_eq!(all_tables(&store).await, ["t2"]);
    });
}

#[test]
fn clearing_leaves_a_blob_that_was_just_replaced() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = table(&store, "t", &clock);
        let key = BlobKey::root("k");
        put(&client, WriteBlob::new(key.clone(), "old")).await;
        let chain = {
            let mut found = chains(1..=5).into_iter();
            loop {
                let chain = found.next().unwrap();
                if !(kvcache::tables(&store, chain).await.unwrap()).is_empty() {
                    break chain;
                }
            }
        };
        let (writer, again) = (table(&store, "t", &clock), key.clone());
        store.before(false, 0, move || {
            let write = WriteBlob {
                overwrite: true,
                ..WriteBlob::new(again, "new")
            };
            support::immediately(put(&writer, write));
        });
        let done = client.clear(chain, b"", None, 10).await.unwrap();
        assert_eq!((done.removed, done.changed), (0, 1));
        assert_eq!(get(&client, &key, 0).await.unwrap().data, "new");
    });
}

#[test]
fn a_damaged_chunk_is_reported_and_hides_nothing_else() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let placement = Placement::new(chains(1..=1), 1, Spread::Key).unwrap();
        let config = KvCacheConfig {
            clock,
            orphan_grace: Duration::from_secs(60),
            ..KvCacheConfig::new("t", placement)
        };
        let client = KvCacheClient::new(store.clone(), ClientId(1), config).unwrap();
        let chain = ChainId(1);
        for i in 0..5_u8 {
            let write = WriteBlob::new(BlobKey::root(vec![i]), pattern(MIB, i.into()));
            put(&client, write).await;
        }
        let page = client.list(chain, None, 3).await.unwrap();
        let bad = page.items[1].head().clone();
        *store.0.damaged.lock().unwrap() = Some(bad.clone());
        let junk = ChunkId::new(b"\x11t:short");
        let data = Bytes::from_static(b"?");
        let memory = &store.0.memory;
        memory
            .put(chain, junk.clone(), data, Expect::Absent)
            .await
            .unwrap();
        time.fetch_add(61_000_000, Ordering::Relaxed);

        let page = client.list(chain, None, 3).await.unwrap();
        let keys: Vec<_> = page.items.iter().map(|blob| blob.key.key[0]).collect();
        assert_eq!(keys, [0, 2]);
        assert_eq!(page.failures.len(), 1);
        assert_eq!(page.failures[0].0, bad);
        let rest = client.list(chain, page.next, 3).await.unwrap();
        assert_eq!((rest.items.len(), rest.failures.len()), (2, 0));

        // Lose another head, so that there is something to collect.
        let gone = page.items[0].head().clone();
        memory.remove(chain, gone, ChunkVer(1)).await.unwrap();
        let live = store.live();
        let found = client.collect(chain, None, 100).await.unwrap();
        assert_eq!((found.scanned, found.removed), (6, 1));
        assert_eq!(store.live(), live - 1);
        let failed: Vec<_> = found.failures.iter().map(|(id, _)| id).collect();
        assert_eq!(failed.len(), 2, "the damaged blob's part and the bad key");
        assert!(failed.contains(&&junk));
    });
}

#[test]
fn invalid_requests_fail_alone_within_a_batch() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let good = BlobKey::root(&b"good"[..]);
        let writes = [
            WriteBlob::new(BlobKey::new(&b"x"[..], &b"y"[..], 0), &b""[..]),
            WriteBlob::new(good.clone(), &b"data"[..]),
            WriteBlob::new(BlobKey::root(vec![0; 1025]), &b""[..]),
        ];
        let codes: Vec<_> = client
            .write(&writes)
            .await
            .into_iter()
            .map(|r| r.err().map(|e| e.code()))
            .collect();
        let bad = Some(StatusCode::InvalidArgument);
        assert_eq!(codes, [bad, None, bad]);
        assert_eq!(get(&client, &good, 4).await.unwrap().data, &b"data"[..]);
    });
}

/// Every observed blob must be one that somebody wrote, whole. After healing,
/// collection leaves exactly the chunks that live heads refer to.
#[test]
fn racing_clients_never_expose_mixed_blobs_or_leak_chunks() {
    static COLLECTED: AtomicUsize = AtomicUsize::new(0);
    let race = |seed: u64| {
        run(async {
            let store = Flaky::seeded(seed, 120);
            let (time, clock) = manual_clock();
            let mut tasks = tokio::task::JoinSet::new();
            for id in 0..4_u64 {
                let client = Arc::new(client(&store, u128::from(id) + 1, &clock));
                let time = time.clone();
                tasks.spawn(async move {
                    let mut rng = Rng(seed << 8 | id);
                    for _ in 0..12 {
                        if id == 3 {
                            // Parts expire during the race. Slow writes give up.
                            time.fetch_add(7_500_000, Ordering::Relaxed);
                            for chain in chains(1..=5) {
                                if let Ok(page) = client.collect(chain, None, 100).await {
                                    COLLECTED.fetch_add(page.removed, Ordering::Relaxed);
                                }
                            }
                            continue;
                        }
                        let name = rng.below(2) as u8;
                        let key = BlobKey::root(vec![name]);
                        match rng.below(6) {
                            0 => {
                                let _ = client.remove(&[key]).await;
                            }
                            1..=3 => {
                                let tag = rng.next();
                                let len = [10, 2 * MIB + 5][rng.below(2) as usize];
                                let mut write = WriteBlob::new(key, pattern(len, tag));
                                write.attrs =
                                    Attrs::from([(b"tag".to_vec(), tag.to_be_bytes().to_vec())]);
                                write.overwrite = rng.below(3) > 0;
                                let _ = client.write(&[write]).await;
                            }
                            _ => {
                                let read = ReadBlob { key, len_hint: 10 };
                                match client.read(&[read]).await.remove(0) {
                                    Ok(Some(blob)) => {
                                        let tag = &blob.meta.attrs[&b"tag"[..]];
                                        let tag = u64::from_be_bytes(tag[..].try_into().unwrap());
                                        assert_eq!(blob.data, pattern(blob.data.len(), tag));
                                    }
                                    Ok(None) => {}
                                    Err(e) => assert_eq!(e.code(), StatusCode::Unavailable, "{e}"),
                                }
                            }
                        }
                    }
                });
            }
            while let Some(done) = tasks.join_next().await {
                done.unwrap();
            }
            store.heal();
            time.fetch_add(61_000_000, Ordering::Relaxed);
            let client = client(&store, 9, &clock);
            collect_all(&client).await;
            let mut expected = 0;
            for name in 0..2_u8 {
                if let Some(blob) = get(&client, &BlobKey::root(vec![name]), 0).await {
                    expected += if blob.data.len() > MIB { 3 } else { 1 };
                }
            }
            assert_eq!(store.live(), expected, "seed {seed}");
        });
    };
    std::thread::scope(|scope| {
        for lane in 0..4 {
            scope.spawn(move || (lane..60).step_by(4).for_each(race));
        }
    });
    // The race is only meaningful if collection acted while it ran.
    assert!(COLLECTED.load(Ordering::Relaxed) > 20);
}
