//! BlobKV behaviour: ordering by timestamp, packing, faults and compaction.

mod support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use support::{Flaky, Rng, chains, immediately, manual_clock, pattern, run};
use threefs_client::blobkv::{MIN_CHUNK, MaintainOptions, PutValue, Settled, ValueReader};
use threefs_client::{Attrs, BlobKvClient, BlobKvConfig, WallClock};
use threefs_core::{ClientId, Result, StatusCode};

type Client = BlobKvClient<Flaky>;

const NEW: Settled = Settled::Written { replaced: false };
const REPLACED: Settled = Settled::Written { replaced: true };
const HOUR: u64 = 3_600_000_000;

fn client(store: &Flaky, id: u128, clock: &WallClock) -> Client {
    let mut config = BlobKvConfig::new([7; 16], chains(1..=3), chains(11..=13));
    config.chunk_size = MIN_CHUNK;
    config.inline_max = 100;
    config.max_value = 1 << 20;
    config.stream_chunks = 4;
    config.write_grace = Duration::from_secs(60);
    config.clock = clock.clone();
    BlobKvClient::new(store.clone(), ClientId(id), config).unwrap()
}

fn key(name: &str) -> Bytes {
    Bytes::copy_from_slice(name.as_bytes())
}

async fn get(client: &Client, name: &str) -> Option<Bytes> {
    let value = client.get(&[key(name)]).await.remove(0).unwrap();
    value.map(|value| value.data)
}

async fn put(client: &Client, name: &str, data: Bytes, at: u64) -> Settled {
    let value = [PutValue::new(key(name), data)];
    client.put_at(&value, true, at).await.remove(0).unwrap()
}

/// One full pass. Returns chunks removed and values moved.
async fn maintain(client: &Client, min_live: f64) -> (usize, usize) {
    let (mut removed, mut relocated) = (0, 0);
    for chain in chains(11..=13) {
        let mut after = None;
        loop {
            let options = MaintainOptions { min_live };
            let page = client.maintain(chain, after, 5, options).await.unwrap();
            assert_eq!(page.failures, []);
            removed += page.removed;
            relocated += page.relocated;
            after = page.next;
            if after.is_none() {
                break;
            }
        }
    }
    (removed, relocated)
}

#[test]
fn inline_packed_and_multipart_values_round_trip_in_one_batch() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let sizes = [0, 1, 100, 101, 5000, 30_000, 40_000, MIN_CHUNK, 1 << 20];
        let mut values: Vec<_> = sizes
            .iter()
            .map(|&n| PutValue::new(n.to_string(), pattern(n, n as u64)))
            .collect();
        values[3].attrs = Attrs::from([(b"a".to_vec(), b"b".to_vec())]);
        values.push(PutValue::new("", "empty key"));
        for outcome in client.put(&values, true).await {
            assert_eq!(outcome, Ok(NEW));
        }
        let keys: Vec<_> = values.iter().map(|value| value.key.clone()).collect();
        for (found, value) in client.get(&keys).await.into_iter().zip(&values) {
            let found = found.unwrap().unwrap();
            assert_eq!(found.data, value.data);
            assert_eq!(found.meta.attrs, value.attrs);
        }
        for (found, value) in client.stat(&keys).await.into_iter().zip(&values) {
            assert_eq!(found.unwrap().unwrap().len, value.data.len() as u64);
        }
        assert_eq!(get(&client, "absent").await, None);
        let mut listed = Vec::new();
        for chain in chains(1..=3) {
            let mut after = None;
            loop {
                let page = client.list(chain, after, 2).await.unwrap();
                listed.extend(page.keys.into_iter().map(|(key, _)| key));
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
        }
        listed.sort();
        let mut keys = keys;
        keys.sort();
        assert_eq!(listed, keys);
    });
}

#[test]
fn small_values_share_chunks_and_a_batch_read_shares_calls() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let values: Vec<_> = (0..100)
            .map(|i| PutValue::new(format!("k{i}"), pattern(1000, i)))
            .collect();
        client.put(&values, true).await;
        // 100 records, and 100 KB of values in two 64 KiB chunks.
        assert_eq!(store.0.updates.load(Ordering::Relaxed), 102);
        let keys: Vec<_> = values.iter().map(|value| value.key.clone()).collect();
        store.0.reads.store(0, Ordering::Relaxed);
        assert!(
            client
                .get(&keys)
                .await
                .iter()
                .all(|v| matches!(v, Ok(Some(_))))
        );
        // One call per key chain, then one per chunk chain involved.
        assert!(store.0.reads.load(Ordering::Relaxed) <= 5);
    });
}

#[test]
fn the_newest_timestamp_wins_and_deletions_are_not_undone() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let data = |byte: u8| Bytes::from(vec![byte; 500]);
        assert_eq!(put(&client, "k", data(1), 10).await, NEW);
        assert_eq!(put(&client, "k", data(2), 10).await, Settled::NewerValue);
        assert_eq!(put(&client, "k", data(3), 9).await, Settled::NewerValue);
        assert_eq!(put(&client, "k", data(4), 11).await, REPLACED);
        assert_eq!(get(&client, "k").await, Some(data(4)));

        let delete = async |at| client.delete_at(&[key("k")], at).await.remove(0).unwrap();
        assert_eq!(delete(11).await, Settled::NewerValue);
        assert_eq!(delete(20).await, REPLACED);
        assert_eq!(get(&client, "k").await, None);
        assert_eq!(
            put(&client, "k", data(5), 20).await,
            Settled::NewerTombstone
        );
        assert_eq!(delete(21).await, NEW);

        let absent = async |byte, at| {
            let value = [PutValue::new("k", data(byte))];
            client.put_at(&value, false, at).await.remove(0).unwrap()
        };
        assert_eq!(absent(6, 21).await, Settled::NewerTombstone);
        assert_eq!(absent(6, 22).await, NEW);
        assert_eq!(absent(7, 23).await, Settled::Exists);
        // A deletion of a key nobody has seen still blocks older puts.
        let ghost = client.delete_at(&[key("ghost")], 50).await.remove(0);
        assert_eq!(ghost, Ok(NEW));
        assert_eq!(
            put(&client, "ghost", data(1), 49).await,
            Settled::NewerTombstone
        );
    });
}

#[test]
fn repeated_keys_use_the_last_value_and_bad_items_fail_alone() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let values = [
            PutValue::new("a", "first"),
            PutValue::new(vec![0; 129], "long key"),
            PutValue::new("b", vec![0; (1 << 20) + 1]),
            PutValue::new("a", "last"),
        ];
        let outcomes = client.put(&values, false).await;
        assert_eq!(outcomes[0], Ok(NEW));
        assert_eq!(outcomes[3], Ok(NEW));
        for bad in [&outcomes[1], &outcomes[2]] {
            let code = bad.as_ref().unwrap_err().code();
            assert_eq!(code, StatusCode::InvalidArgument);
        }
        assert_eq!(get(&client, "a").await, Some(key("last")));
        assert_eq!(store.live(), 1);
        // Calls by one client are ordered even if its clock stands still.
        for i in 0..5_u8 {
            let value = [PutValue::new("a", vec![i])];
            assert_eq!(client.put(&value, true).await, [Ok(REPLACED)]);
        }
        assert_eq!(get(&client, "a").await, Some(Bytes::from(vec![4])));
    });
}

#[test]
fn a_put_cut_at_any_step_keeps_the_old_value_and_leaks_nothing() {
    run(async {
        let old = pattern(150_000, 1);
        let new = pattern(150_000, 2);
        // Three chunks. A cut repeats until it is healed, so this reaches
        // every state that a dying client can leave.
        for cut in 1..=4 {
            let store = Flaky::default();
            let (time, clock) = manual_clock();
            let writer = client(&store, 1, &clock);
            assert_eq!(put(&writer, "k", old.clone(), 1).await, NEW);
            store.0.cut.store(cut, Ordering::Relaxed);
            let value = [PutValue::new("k", new.clone())];
            assert!(writer.put_at(&value, true, 2).await[0].is_err());
            store.0.cut.store(0, Ordering::Relaxed);
            let other = client(&store, 2, &clock);
            assert_eq!(maintain(&other, 0.5).await, (0, 0), "within the grace");
            time.fetch_add(HOUR, Ordering::Relaxed);
            // The first cut dispatches no chunk successfully, and so on.
            assert_eq!(maintain(&other, 0.5).await, (cut - 1, 0));
            assert_eq!(store.live(), 4);
            assert_eq!(get(&other, "k").await, Some(old.clone()));
        }
    });
}

#[test]
fn a_put_that_outlives_its_chunks_is_refused() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        // The machine sleeps between storing the chunk and its record.
        store.before(false, 0, move || {
            time.fetch_add(HOUR, Ordering::Relaxed);
        });
        let value = [PutValue::new("k", pattern(5000, 1))];
        let error = client.put(&value, true).await.remove(0).unwrap_err();
        assert_eq!(error.code(), StatusCode::TimedOut);
        assert_eq!(maintain(&client, 0.5).await, (1, 0));
        assert_eq!(get(&client, "k").await, None);
    });
}

#[test]
fn a_reader_follows_a_value_that_moves_or_changes_under_it() {
    run(async {
        for change in ["move", "replace", "delete"] {
            let store = Flaky::default();
            let (time, clock) = manual_clock();
            let reader = client(&store, 1, &clock);
            let values = [
                PutValue::new("k", pattern(5000, 1)),
                PutValue::new("dead", pattern(9000, 2)),
            ];
            reader.put(&values, true).await;
            reader.delete(&[key("dead")]).await;
            time.fetch_add(HOUR, Ordering::Relaxed);
            let other = client(&store, 2, &clock);
            // Between reading the record and reading the chunk.
            store.before(true, 1, move || {
                immediately(async {
                    match change {
                        "replace" => {
                            let value = [PutValue::new("k", pattern(5000, 3))];
                            assert_eq!(other.put(&value, true).await, [Ok(REPLACED)]);
                        }
                        "delete" => {
                            assert_eq!(other.delete(&[key("k")]).await, [Ok(REPLACED)]);
                        }
                        _ => {}
                    }
                    assert_eq!(maintain(&other, 0.5).await.0, 1);
                });
            });
            let expected = match change {
                "move" => Some(pattern(5000, 1)),
                "replace" => Some(pattern(5000, 3)),
                _ => None,
            };
            assert_eq!(get(&reader, "k").await, expected, "{change}");
        }
    });
}

#[test]
fn compaction_moves_live_values_and_keeps_their_order_against_writers() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let values: Vec<_> = (0..120)
            .map(|i| PutValue::new(format!("k{i}"), pattern(2000, i)))
            .collect();
        client.put_at(&values, true, 100).await;
        let before = store.live();
        // Keep every fifth value.
        let dead: Vec<_> = (0..120)
            .filter(|i| i % 5 != 0)
            .map(|i| key(&format!("k{i}")))
            .collect();
        client.delete_at(&dead, 200).await;
        time.fetch_add(HOUR, Ordering::Relaxed);
        let chunks = before - 120;
        assert_eq!(maintain(&client, 0.0).await, (0, 0));
        assert_eq!(maintain(&client, 0.5).await, (chunks, 24));
        // Compacting page by page may leave several partly filled chunks.
        assert!(store.live() - 120 < chunks);
        for i in 0..120 {
            let expected = (i % 5 == 0).then(|| pattern(2000, i));
            assert_eq!(get(&client, &format!("k{i}")).await, expected);
        }
        // Moving a value does not make it look newer.
        assert_eq!(put(&client, "k0", key("x"), 100).await, Settled::NewerValue);
        assert_eq!(put(&client, "k0", key("x"), 101).await, REPLACED);

        // Tombstones go only after their own retention period.
        let hour = Duration::from_micros(HOUR);
        let mut purged = 0;
        for chain in chains(1..=3) {
            let page = client.purge_tombstones(chain, None, 1000, hour * 2);
            assert_eq!(page.await.unwrap().removed, 0);
            let page = client.purge_tombstones(chain, None, 1000, hour / 2);
            purged += page.await.unwrap().removed;
        }
        assert_eq!(purged, 96);
    });
}

#[test]
fn damaged_values_are_reported_and_never_compacted_away() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let values = [
            PutValue::new("a", pattern(500, 1)),
            PutValue::new("b", pattern(5000, 2)),
        ];
        client.put(&values, true).await;
        client.delete(&[key("b")]).await;
        store.corrupt_last_match(b"\x21", &values[0].data).await;
        let error = client.get(&[key("a")]).await.remove(0).unwrap_err();
        assert_eq!(error.code(), StatusCode::ChecksumMismatch);
        time.fetch_add(HOUR, Ordering::Relaxed);
        let mut failures = 0;
        for chain in chains(11..=13) {
            let options = MaintainOptions::default();
            let page = client.maintain(chain, None, 100, options).await.unwrap();
            assert_eq!((page.removed, page.relocated), (0, 0));
            failures += page.failures.len();
        }
        assert_eq!(failures, 1);
    });
}

async fn stream(client: &Client, name: &str, data: &Bytes, piece: usize) -> Settled {
    let mut writer = client.writer(key(name), Attrs::new(), true).unwrap();
    for start in (0..data.len()).step_by(piece) {
        let end = data.len().min(start + piece);
        writer.write(data.slice(start..end)).await.unwrap();
    }
    assert_eq!(writer.written(), data.len() as u64);
    writer.commit().await.unwrap()
}

async fn read_all(reader: &mut ValueReader<'_, Flaky>) -> Result<Vec<u8>> {
    let mut all = Vec::new();
    while let Some(piece) = reader.next().await? {
        assert!(!piece.is_empty());
        all.extend_from_slice(&piece);
        assert_eq!(reader.position(), all.len() as u64);
    }
    Ok(all)
}

#[test]
fn streamed_values_are_the_same_as_others() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        // Room for a part under a key of one byte.
        let room = MIN_CHUNK - 35;
        let mut rng = Rng(7);
        for (i, len) in [0, 1, 100, 101, room - 1, room, room + 1, 5 * room, 900_000]
            .into_iter()
            .enumerate()
        {
            let data = pattern(len, i as u64);
            for piece in [7777, room - 1, room, room + 1, 400_000] {
                stream(&client, "s", &data, piece).await;
                assert_eq!(
                    get(&client, "s").await.as_ref(),
                    Some(&data),
                    "{len} {piece}"
                );
            }
            put(&client, "p", data.clone(), i as u64 + 1).await;
            for name in ["s", "p"] {
                let mut reader = client.reader(key(name)).await.unwrap().unwrap();
                assert_eq!(reader.meta().len, len as u64);
                assert_eq!(read_all(&mut reader).await.unwrap(), data);
                assert_eq!(reader.next().await, Ok(None));
                for _ in 0..20 {
                    let from = rng.below(len as u64 + 1) as usize;
                    let count = rng.below((len - from) as u64 + 1) as usize;
                    let found = reader.read_at(from as u64, count).await.unwrap();
                    assert_eq!(found, data.slice(from..from + count));
                }
                for (from, count) in [(0, len + 1), (len as u64 + 1, 0), (u64::MAX, 2)] {
                    assert!(reader.read_at(from, count).await.is_err());
                }
            }
        }
        // Maintenance understands chunks of an unknown number of parts.
        time.fetch_add(HOUR, Ordering::Relaxed);
        maintain(&client, 0.5).await;
        assert_eq!(get(&client, "s").await, Some(pattern(900_000, 8)));
        client.delete(&[key("s"), key("p")]).await;
        maintain(&client, 0.5).await;
        assert_eq!(store.live(), 2, "only the two deletions");
    });
}

#[test]
fn a_stream_is_invisible_until_its_commit_and_can_be_taken_back() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let old = pattern(150_000, 1);
        put(&client, "k", old.clone(), 1).await;
        let before = store.live();

        let mut writer = client.writer("k", Attrs::new(), true).unwrap();
        writer.write(pattern(300_000, 2)).await.unwrap();
        assert!(store.live() > before, "chunks are stored early");
        assert_eq!(get(&client, "k").await, Some(old.clone()));
        // Too much is refused, but harms nothing.
        assert!(writer.write(pattern(800_000, 3)).await.is_err());
        writer.abort().await.unwrap();
        assert_eq!(store.live(), before);

        // Only the commit looks for a value that is there.
        let mut writer = client.writer("k", Attrs::new(), false).unwrap();
        writer.write(pattern(200_000, 2)).await.unwrap();
        assert_eq!(writer.commit().await, Ok(Settled::Exists));
        assert_eq!(get(&client, "k").await, Some(old.clone()));

        // A dropped one is left to maintenance.
        let mut writer = client.writer("k", Attrs::new(), true).unwrap();
        writer.write(pattern(200_000, 2)).await.unwrap();
        drop(writer);
        time.fetch_add(HOUR, Ordering::Relaxed);
        maintain(&client, 0.5).await;
        assert_eq!(store.live(), before);

        // One that takes too long stops, and cleans up after itself.
        let mut writer = client.writer("k", Attrs::new(), true).unwrap();
        writer.write(pattern(100_000, 2)).await.unwrap();
        time.fetch_add(HOUR, Ordering::Relaxed);
        let late = writer.write(pattern(100_000, 2)).await.unwrap_err();
        assert_eq!(late.code(), StatusCode::TimedOut);
        assert_eq!(writer.write(Bytes::new()).await, Err(late.clone()));
        assert_eq!(writer.commit().await, Err(late));
        assert_eq!(store.live(), before);
        assert_eq!(get(&client, "k").await, Some(old));
    });
}

#[test]
fn a_stream_cut_at_any_step_changes_nothing() {
    run(async {
        let (old, new) = (pattern(150_000, 1), pattern(300_000, 2));
        // Five chunks, and the record once it is known what it replaces.
        for cut in 1..=8 {
            let store = Flaky::default();
            let (time, clock) = manual_clock();
            let client = client(&store, 1, &clock);
            put(&client, "k", old.clone(), 1).await;
            let before = store.live();
            store.0.cut.store(cut, Ordering::Relaxed);
            let mut writer = client.writer("k", Attrs::new(), true).unwrap();
            let mut outcome = Ok(());
            for start in (0..new.len()).step_by(50_000) {
                outcome = outcome.and(writer.write(new.slice(start..start + 50_000)).await);
            }
            let committed = writer.commit().await;
            store.0.cut.store(0, Ordering::Relaxed);
            assert_eq!(committed.is_ok(), cut == 8, "{cut}");
            assert!(outcome.is_ok() || committed.is_err());
            time.fetch_add(HOUR, Ordering::Relaxed);
            maintain(&client, 0.5).await;
            let expected = if cut == 8 { &new } else { &old };
            assert_eq!(get(&client, "k").await.as_ref(), Some(expected));
            assert_eq!(store.live(), if cut == 8 { 6 } else { before });
        }
    });
}

#[test]
fn a_dropped_write_cannot_publish_a_value_with_a_gap() {
    run(async {
        // Seeded stores wait now and then.
        let store = Flaky::seeded(3, 0);
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let mut cut = 0;
        for polls in 0..40 {
            let mut writer = client.writer("k", Attrs::new(), true).unwrap();
            let waker = std::task::Waker::noop();
            let mut context = std::task::Context::from_waker(waker);
            let data = pattern(MIN_CHUNK * 15, 4);
            writer.write(data.slice(..data.len() / 2)).await.unwrap();
            let done = {
                let mut write = std::pin::pin!(writer.write(data.slice(data.len() / 2..)));
                (0..polls).any(|_| write.as_mut().poll(&mut context).is_ready())
            };
            cut += usize::from(!done);
            assert_eq!(writer.commit().await.is_ok(), done || polls == 0);
        }
        assert!(cut > 1, "nothing was interrupted");
    });
}

#[test]
fn a_stream_follows_a_moved_value_and_notices_a_replaced_one() {
    run(async {
        for change in ["move", "replace", "delete"] {
            let store = Flaky::default();
            let (time, clock) = manual_clock();
            let client = client(&store, 1, &clock);
            let len = if change == "move" { 5000 } else { 1_000_000 };
            let data = pattern(len, 1);
            let values = [
                PutValue::new("k", data.clone()),
                PutValue::new("dead", pattern(9000, 2)),
            ];
            client.put(&values, true).await;
            client.delete(&[key("dead")]).await;
            let mut reader = client.reader("k").await.unwrap().unwrap();
            let mut position = 0;
            if change != "move" {
                position = reader.next().await.unwrap().unwrap().len();
            }
            time.fetch_add(HOUR, Ordering::Relaxed);
            match change {
                "replace" => {
                    let value = [PutValue::new("k", pattern(len, 3))];
                    assert_eq!(client.put(&value, true).await, [Ok(REPLACED)]);
                }
                "delete" => {
                    client.delete(&[key("k")]).await;
                }
                _ => {}
            }
            assert!(maintain(&client, 0.5).await.0 > 0);
            let ranged = reader.read_at(100, 200).await;
            let rest = read_all_from(&mut reader, position).await;
            if change == "move" {
                assert_eq!(rest.unwrap(), data);
                assert_eq!(ranged.unwrap(), data.slice(100..300));
                continue;
            }
            // What was read ahead may still arrive.
            assert_eq!(ranged.unwrap_err().code(), StatusCode::PreconditionFailed);
            assert_eq!(rest.unwrap_err().code(), StatusCode::PreconditionFailed);
        }
    });
}

async fn read_all_from(reader: &mut ValueReader<'_, Flaky>, start: usize) -> Result<Vec<u8>> {
    assert_eq!(reader.position(), start as u64);
    let mut all = Vec::new();
    while let Some(piece) = reader.next().await? {
        all.extend_from_slice(&piece);
    }
    Ok(all)
}

#[test]
fn a_damaged_stream_never_ends_well() {
    run(async {
        let store = Flaky::default();
        let (_, clock) = manual_clock();
        let client = client(&store, 1, &clock);
        let data = pattern(400_000, 1);
        stream(&client, "k", &data, 50_000).await;
        store
            .corrupt_last_match(b"\x21", &data[200_000..200_100])
            .await;
        let mut reader = client.reader("k").await.unwrap().unwrap();
        let error = read_all(&mut reader).await.unwrap_err();
        assert_eq!(error.code(), StatusCode::ChecksumMismatch);
        assert!(reader.position() < 400_000);
        // Trying again does not get past it either.
        assert!(reader.next().await.is_err());
    });
}

/// Racing writers, readers and maintainers with lost requests and replies.
/// Every confirmed write happened, reads never go back in time, the highest
/// timestamp that surely applied survives, and maintenance frees the rest.
#[test]
fn seeded_races_converge_to_the_newest_write_without_leaks() {
    const KEYS: u64 = 8;
    #[derive(Default)]
    struct Model {
        /// Per key: timestamp to value, `None` for deletions.
        attempts: BTreeMap<(u8, u64), Option<Bytes>>,
        /// Highest timestamp known to be decided.
        decided: [u64; KEYS as usize],
    }
    static FREED: AtomicU64 = AtomicU64::new(0);
    static MOVED: AtomicU64 = AtomicU64::new(0);
    let race = |seed: u64| {
        run(async {
            let store = Flaky::seeded(seed, 100);
            let (time, clock) = manual_clock();
            let model = Arc::new(Mutex::new(Model::default()));
            let ticket = Arc::new(AtomicU64::new(1));
            let mut tasks = tokio::task::JoinSet::new();
            for id in 0..5_u64 {
                let client = client(&store, u128::from(id) + 1, &clock);
                let (model, ticket, time) = (model.clone(), ticket.clone(), time.clone());
                tasks.spawn(async move {
                    let mut rng = Rng(seed << 8 | id);
                    for _ in 0..if id == 4 { 60 } else { 25 } {
                        let k = rng.below(KEYS) as u8;
                        let name = Bytes::from(vec![k]);
                        if id == 4 {
                            // An eighth of the grace period per step. Chunks
                            // expire during the race, and slow puts give up.
                            time.fetch_add(7_500_000, Ordering::Relaxed);
                            for chain in chains(11..=13) {
                                let options = MaintainOptions { min_live: 0.9 };
                                if let Ok(page) = client.maintain(chain, None, 9, options).await {
                                    FREED.fetch_add(page.removed as u64, Ordering::Relaxed);
                                    MOVED.fetch_add(page.relocated as u64, Ordering::Relaxed);
                                }
                            }
                            continue;
                        }
                        if rng.below(2) == 0 {
                            let floor = model.lock().unwrap().decided[usize::from(k)];
                            let found = if rng.below(2) == 0 {
                                let found = client.get(&[name]).await.remove(0);
                                found.map(|value| value.map(|it| (it.meta.timestamp, it.data)))
                            } else {
                                match client.reader(name).await {
                                    Ok(Some(mut reader)) => {
                                        let at = reader.meta().timestamp;
                                        let all = read_all(&mut reader).await;
                                        all.map(|data| Some((at, data.into())))
                                    }
                                    Ok(None) => Ok(None),
                                    Err(error) => Err(error),
                                }
                            };
                            if let Err(error) = &found {
                                assert_ne!(error.code(), StatusCode::ChecksumMismatch);
                            }
                            let Ok(found) = found else { continue };
                            let model = model.lock().unwrap();
                            match found {
                                Some((at, data)) => {
                                    assert!(at >= floor, "seed {seed}: went back in time");
                                    assert_eq!(model.attempts[&(k, at)], Some(data));
                                }
                                None => assert!(
                                    floor == 0
                                        || model
                                            .attempts
                                            .range((k, floor)..=(k, u64::MAX))
                                            .any(|(_, value)| value.is_none()),
                                    "seed {seed}: lost a value"
                                ),
                            }
                            continue;
                        }
                        // Pairs share a chunk, which later is only half dead.
                        let at = ticket.fetch_add(1, Ordering::Relaxed);
                        let targets = [k, (k + 1) % KEYS as u8];
                        let targets = &targets[..1 + rng.below(2) as usize];
                        let len = [50, 900, 70_000][rng.below(3) as usize];
                        let delete = rng.below(4) == 0;
                        for &k in targets {
                            let data = (!delete).then(|| pattern(len, at << 2 | u64::from(k)));
                            let mut model = model.lock().unwrap();
                            assert!(model.attempts.insert((k, at), data).is_none());
                        }
                        let outcomes = if delete {
                            let names: Vec<_> =
                                targets.iter().map(|&k| Bytes::from(vec![k])).collect();
                            client.delete_at(&names, at).await
                        } else if targets.len() == 1 && rng.below(2) == 0 {
                            let data = pattern(len, at << 2 | u64::from(k));
                            let mut writer = client.writer(name, Attrs::new(), true).unwrap();
                            let half = data.len() / 2;
                            // The commit repeats what went wrong before it.
                            let _ = writer.write(data.slice(..half)).await;
                            let _ = writer.write(data.slice(half..)).await;
                            vec![writer.commit_at(at).await]
                        } else {
                            let values: Vec<_> = targets
                                .iter()
                                .map(|&k| {
                                    PutValue::new(vec![k], pattern(len, at << 2 | u64::from(k)))
                                })
                                .collect();
                            client.put_at(&values, true, at).await
                        };
                        // Losing also proves that something newer is there.
                        for (&k, outcome) in targets.iter().zip(outcomes) {
                            if outcome.is_ok() {
                                let decided = &mut model.lock().unwrap().decided[usize::from(k)];
                                *decided = (*decided).max(at);
                            }
                        }
                    }
                });
            }
            while let Some(done) = tasks.join_next().await {
                done.unwrap();
            }
            store.heal();
            time.fetch_add(HOUR, Ordering::Relaxed);
            let client = client(&store, 9, &clock);
            maintain(&client, 0.0).await;
            let model = std::mem::take(&mut *model.lock().unwrap());
            for k in 0..KEYS as u8 {
                let found = client.get(&[Bytes::from(vec![k])]).await.remove(0).unwrap();
                if let Some(value) = found {
                    let at = value.meta.timestamp;
                    assert!(at >= model.decided[usize::from(k)]);
                    assert_eq!(model.attempts[&(k, at)], Some(value.data));
                }
            }
            // Compacted completely, no dead byte may remain anywhere.
            maintain(&client, 1.0).await;
            time.fetch_add(HOUR, Ordering::Relaxed);
            for chain in chains(11..=13) {
                let options = MaintainOptions::default();
                let page = client.maintain(chain, None, 1000, options).await.unwrap();
                assert_eq!((page.dead_bytes, page.removed), (0, 0), "seed {seed}");
            }
        });
    };
    std::thread::scope(|scope| {
        for lane in 0..4 {
            scope.spawn(move || (lane..200).step_by(4).for_each(race));
        }
    });
    // The race is only meaningful if maintenance acted while it ran.
    assert!(FREED.load(Ordering::Relaxed) > 100);
    let moved = MOVED.load(Ordering::Relaxed);
    assert!(moved > 100, "moved {moved}");
}
