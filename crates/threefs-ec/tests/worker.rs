//! Conversion, upkeep and reads under crashes, losses and concurrent updates.

mod support;

use std::time::Duration;

use bytes::Bytes;
use support::{Cluster, Fault};
use threefs_core::{ChainId, ChunkId, ChunkVer, StatusCode};
use threefs_ec::{
    Chains, Change, Config, Descriptor, EcStore, EcWorker, EncodingArgs, Group, Layout, MatrixKind,
    Report, Sealed, State,
};

const SOURCE: ChainId = ChainId(1);
const K: u32 = 3;
const M: u32 = 2;
const TOTAL: usize = (K + M) as usize;
const COLD: Duration = Duration::from_secs(10);
const ORPHAN: Duration = Duration::from_secs(5);
const FAULTS: [Fault; 4] = [
    Fault::CrashBefore,
    Fault::CrashAfter,
    Fault::LoseRequest,
    Fault::LoseReply,
];

fn layout() -> Layout {
    let encoding = EncodingArgs {
        matrix: MatrixKind::Cauchy,
        data_fragments: K,
        parity_fragments: M,
    };
    Layout::new(encoding, (100..100 + K + M).map(ChainId).collect()).unwrap()
}

fn worker(cluster: &Cluster) -> EcWorker<&Cluster> {
    let group = Group {
        sources: vec![SOURCE, ChainId(2)],
        layout: layout(),
    };
    let config = Config {
        min_len: 16,
        cold_after: COLD,
        orphan_after: ORPHAN,
        concurrency: 2,
        max_bytes: u64::MAX,
    };
    EcWorker::new(EcStore::new(cluster), vec![group], config)
}

fn value(seed: u8, len: usize) -> Bytes {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(37) ^ seed)
        .collect()
}

fn id(name: &str) -> ChunkId {
    ChunkId::new(name.as_bytes())
}

fn put(cluster: &Cluster, id: &ChunkId, data: &Bytes) {
    cluster.edit(|inner| inner.set(SOURCE, id, State::Data(data.clone())));
}

/// Convert everything, as a worker that has been up for a while would.
async fn convert(cluster: &Cluster) -> Report {
    let mut worker = worker(cluster);
    let first = worker.convert(Duration::ZERO).await;
    assert_eq!(first.converted, 0);
    worker.convert(COLD).await
}

/// Two passes far enough apart to cancel whatever was unfinished.
async fn maintain(cluster: &Cluster) -> Report {
    let mut worker = worker(cluster);
    worker.maintain(Duration::ZERO, false).await;
    worker.maintain(ORPHAN, false).await
}

async fn read(cluster: &Cluster, id: &ChunkId) -> Option<Bytes> {
    EcStore::new(cluster).read(SOURCE, id).await.unwrap().data
}

fn assert_full_strength(cluster: &Cluster) {
    cluster.edit(|inner| {
        for (_, state) in inner.tables[&SOURCE].values() {
            let State::Sealed(bytes) = state else {
                continue;
            };
            for placed in Descriptor::decode(bytes).unwrap().fragments {
                let mut stored = inner.tables[&placed.chain].values();
                assert!(stored.any(|(_, state)| match state {
                    State::Data(data) => threefs_core::crc32c(data) == placed.crc32c,
                    _ => false,
                }));
            }
        }
    });
}

/// Every live stripe is whole and nothing else is stored.
fn assert_tidy(cluster: &Cluster) {
    cluster.edit(|inner| {
        let live = |state: &State| *state != State::Absent;
        let stripes: usize = [SOURCE, ChainId(2)]
            .iter()
            .filter_map(|chain| inner.tables.get(chain))
            .flat_map(|table| table.values())
            .filter(|(_, state)| matches!(state, State::Sealed(_)))
            .count();
        for chain in layout().chains {
            let table = inner.tables.get(&chain);
            let count = table.map_or(0, |t| t.values().filter(|(_, s)| live(s)).count());
            assert_eq!(count, stripes, "fragments on {chain}");
        }
    });
}

/// A daemon must be able to spawn all of this on a multi-threaded runtime.
#[test]
fn every_future_can_move_between_threads() {
    fn movable(_: impl Send) {}
    let cluster = Cluster::default();
    let (key, layout) = (id("key"), layout());
    let mut worker = worker(&cluster);
    movable(worker.convert(COLD));
    movable(worker.maintain(COLD, true));
    let store = worker.store();
    movable(store.read(SOURCE, &key));
    movable(store.replicate(SOURCE, &key));
    movable(store.write_striped(SOURCE, &key, ChunkVer(0), &Bytes::new(), &layout, 0));
}

#[tokio::test]
async fn cold_keys_become_stripes_and_every_range_still_reads_the_same() {
    let cluster = Cluster::default();
    let (cold, small, hot) = (id("cold"), id("small"), id("hot"));
    let data = value(1, 100);
    put(&cluster, &cold, &data);
    put(&cluster, &small, &value(2, 15));
    put(&cluster, &hot, &data);
    let mut worker = worker(&cluster);
    assert_eq!(worker.convert(Duration::ZERO).await, Report::default());
    let early = COLD - Duration::from_nanos(1);
    assert_eq!(worker.convert(early).await, Report::default());
    put(&cluster, &hot, &value(3, 100));
    let report = worker.convert(COLD).await;
    assert_eq!((report.converted, report.converted_bytes), (1, 100));
    assert_eq!((report.failed, report.superseded), (0, 0));
    // The overwritten key starts to age again.
    assert_eq!(worker.convert(COLD * 2 - early / 2).await.converted, 0);
    assert_eq!(worker.convert(COLD * 2).await.converted, 1);

    let state = (&cluster)
        .read(SOURCE, &cold, 0, u32::MAX)
        .await
        .unwrap()
        .state;
    let State::Sealed(descriptor) = state else {
        panic!("not sealed: {state:?}")
    };
    assert_eq!(Descriptor::decode(&descriptor).unwrap().len, 100);
    assert_tidy(&cluster);
    assert_eq!(read(&cluster, &small).await, Some(value(2, 15)));
    assert_eq!(read(&cluster, &hot).await, Some(value(3, 100)));
    let store = EcStore::new(&cluster);
    for start in 0..=101_u32 {
        for len in 0..=101 {
            let got = store.read_range(SOURCE, &cold, start, len).await.unwrap();
            let (from, to) = (start.min(100) as usize, (start + len).min(100) as usize);
            assert_eq!(got.data.unwrap(), data[from..to.max(from)]);
        }
    }
}

#[tokio::test]
async fn reads_survive_every_loss_the_code_allows_and_refuse_one_more() {
    let cluster = Cluster::default();
    let key = id("key");
    let data = value(9, 1000);
    put(&cluster, &key, &data);
    assert_eq!(convert(&cluster).await.converted, 1);
    let store = EcStore::new(&cluster);
    for lost in 0_u32..1 << TOTAL {
        let chains = layout().chains.into_iter().enumerate();
        let down = chains.filter(|(i, _)| lost >> i & 1 == 1).map(|(_, c)| c);
        cluster.edit(|inner| inner.down = down.collect());
        let whole = store.read(SOURCE, &key).await;
        if lost.count_ones() <= M {
            assert_eq!(whole.unwrap().data.as_ref(), Some(&data));
            for (start, len) in [(0, 1), (300, 100), (333, 335), (1, 998), (999, 5)] {
                let part = store.read_range(SOURCE, &key, start, len).await.unwrap();
                let end = 1000.min((start + len) as usize);
                assert_eq!(part.data.unwrap(), data[start as usize..end]);
            }
        } else {
            // Some parity-only losses would still leave all data in place.
            let error = whole.map(|v| assert_eq!(v.data.as_ref(), Some(&data)));
            assert!(error.is_ok() || error.unwrap_err().code() == StatusCode::Unavailable);
        }
    }
}

#[tokio::test]
async fn conversion_survives_a_fault_at_every_operation() {
    for fault in FAULTS {
        for at in 0.. {
            let cluster = Cluster::default();
            let (key, other) = (id("key"), id("other"));
            put(&cluster, &key, &value(1, 100));
            put(&cluster, &other, &value(2, 64));
            let mut first = worker(&cluster);
            first.convert(Duration::ZERO).await;
            cluster.arm(at, fault);
            first.convert(COLD).await;
            let reached = cluster.revive();
            // Nothing is lost at any moment, only possibly untidy. A key is
            // never sealed before all of its fragments are stored.
            assert_full_strength(&cluster);
            assert_eq!(read(&cluster, &key).await, Some(value(1, 100)));
            assert_eq!(read(&cluster, &other).await, Some(value(2, 64)));
            // A new worker with no memory of the old one cleans up.
            let report = maintain(&cluster).await;
            assert_eq!(report.failed, 0, "{fault:?} at {at}: {report:?}");
            assert_tidy(&cluster);
            convert(&cluster).await;
            maintain(&cluster).await;
            assert_tidy(&cluster);
            assert_eq!(read(&cluster, &key).await, Some(value(1, 100)));
            assert_eq!(read(&cluster, &other).await, Some(value(2, 64)));
            if !reached {
                assert!(at > 2 * TOTAL, "only {at} operations");
                break;
            }
        }
    }
}

#[tokio::test]
async fn an_update_at_any_point_of_a_conversion_wins() {
    let newer = value(7, 90);
    for change in [State::Data(newer.clone()), State::Absent] {
        for at in 0.. {
            let cluster = Cluster::default();
            let key = id("key");
            put(&cluster, &key, &value(1, 100));
            let mut worker = worker(&cluster);
            worker.convert(Duration::ZERO).await;
            let (target, state) = (key.clone(), change.clone());
            cluster.interrupt(at, move |inner| inner.set(SOURCE, &target, state));
            let report = worker.convert(COLD).await;
            if !cluster.revive() {
                assert!(at > TOTAL);
                break;
            }
            assert_eq!(report.failed, 0, "at {at}: {report:?}");
            let expected = (change != State::Absent).then(|| newer.clone());
            assert_eq!(read(&cluster, &key).await, expected);
            assert_eq!(maintain(&cluster).await.failed, 0);
            assert_tidy(&cluster);
            assert_eq!(read(&cluster, &key).await, expected);
        }
    }
}

#[tokio::test]
async fn a_read_that_races_with_replacement_returns_one_whole_version() {
    let (old, new) = (value(1, 100), value(7, 130));
    for at in 0.. {
        let cluster = Cluster::default();
        let key = id("key");
        put(&cluster, &key, &old);
        convert(&cluster).await;
        let (target, data) = (key.clone(), new.clone());
        // The key moves on and its fragments vanish between two operations.
        cluster.interrupt(at, move |inner| {
            inner.set(SOURCE, &target, State::Data(data));
            for chain in layout().chains {
                let keys: Vec<_> = inner.tables[&chain].keys().cloned().collect();
                for fragment in keys {
                    inner.set(chain, &fragment, State::Absent);
                }
            }
        });
        let got = read(&cluster, &key).await.unwrap();
        if !cluster.revive() {
            break;
        }
        assert!(got == old || got == new, "at {at}");
    }
}

#[tokio::test]
async fn lost_fragments_are_rebuilt_despite_a_fault_at_every_operation() {
    for fault in FAULTS {
        for at in 0.. {
            let cluster = Cluster::default();
            let keys: Vec<_> = (0..4).map(|i| id(&format!("key{i}"))).collect();
            for (i, key) in keys.iter().enumerate() {
                put(&cluster, key, &value(i as u8, 100 + i));
            }
            assert_eq!(convert(&cluster).await.converted, 4);
            // Two replaced disks come back empty.
            cluster.edit(|inner| {
                inner.tables.remove(&ChainId(101));
                inner.tables.remove(&ChainId(104));
            });
            cluster.arm(at, fault);
            let report = worker(&cluster).maintain(Duration::ZERO, false).await;
            let reached = cluster.revive();
            if !reached {
                assert_eq!((report.repaired, report.failed), (8, 0));
            }
            let report = worker(&cluster).maintain(Duration::ZERO, false).await;
            assert_eq!(report.failed, 0, "{fault:?} at {at}: {report:?}");
            assert_tidy(&cluster);
            // The rebuilt fragments alone must carry the lost redundancy.
            cluster.edit(|inner| inner.down = [ChainId(100), ChainId(102)].into());
            for (i, key) in keys.iter().enumerate() {
                assert_eq!(read(&cluster, key).await, Some(value(i as u8, 100 + i)));
            }
            if !reached {
                break;
            }
        }
    }
}

#[tokio::test]
async fn losses_beyond_parity_are_reported_and_survivors_are_kept() {
    let cluster = Cluster::default();
    let key = id("key");
    put(&cluster, &key, &value(1, 100));
    convert(&cluster).await;
    let taken = cluster.edit(|inner| {
        let chains = [100, 101, 102].map(ChainId);
        chains.map(|chain| (chain, inner.tables.remove(&chain).unwrap()))
    });
    let report = maintain(&cluster).await;
    assert_eq!((report.unrecoverable, report.failed), (1, 1));
    assert_eq!((report.removed, report.repaired), (0, 0));
    let error = EcStore::new(&cluster).read(SOURCE, &key).await.unwrap_err();
    assert_eq!(error.code(), StatusCode::Unavailable);
    // One disk returns, and the stripe heals.
    let [(chain, table), ..] = taken;
    cluster.edit(|inner| inner.tables.insert(chain, table));
    assert_eq!(maintain(&cluster).await.failed, 0);
    assert_tidy(&cluster);
    assert_eq!(read(&cluster, &key).await, Some(value(1, 100)));
}

#[tokio::test]
async fn an_unreachable_chain_is_neither_repaired_nor_judged() {
    let cluster = Cluster::default();
    let key = id("key");
    put(&cluster, &key, &value(1, 100));
    convert(&cluster).await;
    cluster.edit(|inner| inner.down = [ChainId(103)].into());
    let report = maintain(&cluster).await;
    let quiet = Report {
        skipped: 2, // Once for each source chain.
        ..Report::default()
    };
    assert_eq!(report, quiet);
    put(&cluster, &id("new"), &value(1, 100));
    let report = convert(&cluster).await;
    assert_eq!((report.converted, report.failed, report.skipped), (0, 0, 2));
    cluster.edit(|inner| inner.down.clear());
    assert_eq!(maintain(&cluster).await, Report::default());
}

#[tokio::test]
async fn stripes_with_damaged_fragments_are_replaced_and_removed() {
    let cluster = Cluster::default();
    let key = id("key");
    let data = value(1, 100);
    put(&cluster, &key, &data);
    convert(&cluster).await;
    let fragment = |chain: ChainId| {
        cluster.edit(|inner| {
            let live = |(_, (_, state)): &(&ChunkId, &(ChunkVer, State))| *state != State::Absent;
            inner.tables[&chain].iter().find(live).unwrap().0.clone()
        })
    };
    let mut worker = worker(&cluster);
    // Wrong bytes with a valid checksum are only found by reading them.
    let altered = fragment(ChainId(103));
    cluster.edit(|inner| inner.set(ChainId(103), &altered, State::Data(value(8, 34))));
    assert_eq!(read(&cluster, &key).await, Some(data.clone()));
    assert_eq!(
        worker.maintain(Duration::ZERO, false).await,
        Report::default()
    );
    let report = worker.maintain(Duration::ZERO, true).await;
    assert_eq!((report.rewritten, report.failed), (1, 0));
    let report = worker.maintain(Duration::ZERO, false).await;
    assert_eq!((report.removed, report.failed), (TOTAL as u64, 0));
    assert_tidy(&cluster);

    // An unreadable record already shows in the listing.
    let unreadable = fragment(ChainId(100));
    cluster.edit(|inner| inner.damaged.insert((ChainId(100), unreadable)));
    let report = worker.maintain(Duration::ZERO, false).await;
    assert_eq!((report.rewritten, report.failed), (1, 0));
    let report = worker.maintain(Duration::ZERO, false).await;
    assert_eq!((report.removed, report.failed), (TOTAL as u64, 0));
    assert_tidy(&cluster);
    assert_eq!(worker.maintain(ORPHAN, true).await, Report::default());
    assert_eq!(read(&cluster, &key).await, Some(data));
}

#[tokio::test]
async fn stripes_leave_a_lost_chain_once_the_layout_replaces_it() {
    let cluster = Cluster::default();
    let (key, data) = (id("key"), value(1, 100));
    put(&cluster, &key, &data);
    convert(&cluster).await;
    let mut worker = worker(&cluster);
    let mut replaced = layout();
    replaced.chains[1] = ChainId(200);
    replaced.chains[2] = ChainId(201);
    let group = Group {
        sources: vec![SOURCE],
        layout: replaced,
    };
    // A new layout alone moves nothing.
    worker.set_groups(vec![group.clone()]);
    assert_eq!(
        worker.maintain(Duration::ZERO, true).await,
        Report::default()
    );
    // One old chain is lost, the other only left the layout.
    cluster.edit(|inner| inner.down.insert(ChainId(101)));
    let report = worker.maintain(Duration::ZERO, false).await;
    assert_eq!((report.rewritten, report.removed, report.failed), (1, 1, 0));
    let report = worker.maintain(Duration::ZERO, false).await;
    assert_eq!((report.removed, report.failed), (TOTAL as u64 - 2, 0));
    assert_eq!(
        worker.maintain(Duration::ZERO, true).await,
        Report::default()
    );
    cluster.edit(|inner| {
        for (chain, count) in [(100, 1), (102, 0), (103, 1), (200, 1), (201, 1)] {
            let rows = inner.tables[&ChainId(chain)].values();
            let live = rows.filter(|(_, state)| *state != State::Absent).count();
            assert_eq!(live, count, "chain {chain}");
        }
        inner.down.extend([ChainId(100), ChainId(103)]);
    });
    assert_eq!(read(&cluster, &key).await, Some(data));
}

#[tokio::test]
async fn a_cancelled_writer_can_never_seal_its_stripe() {
    let store_data = value(5, 100);
    let bases = [
        None,
        Some(State::Absent),
        Some(State::Data(value(1, 40))),
        Some(State::Data(value(1, 100))),
    ];
    let cases = bases.iter().flat_map(|base| [(base, false), (base, true)]);
    for (base, forget) in cases {
        let cluster = Cluster::default();
        let key = id("key");
        if let Some(state) = base {
            cluster.edit(|inner| inner.set(SOURCE, &key, state.clone()));
        }
        let before = (&cluster).read(SOURCE, &key, 0, u32::MAX).await.unwrap();
        let (store, layout) = (EcStore::new(&cluster), layout());
        let write = || store.write_striped(SOURCE, &key, before.version, &store_data, &layout, 77);
        cluster.arm(TOTAL, Fault::LoseRequest);
        write().await.unwrap_err();
        assert!(cluster.revive());
        // The seal is still in flight while the worker gives up on it.
        let mut worker = worker(&cluster);
        worker.maintain(Duration::ZERO, false).await;
        let early = worker.maintain(ORPHAN / 2, false).await;
        assert_eq!(early.removed, 0);
        assert_eq!(worker.maintain(ORPHAN, false).await.removed, TOTAL as u64);
        assert_tidy(&cluster);
        if forget {
            cluster.edit(|inner| {
                inner.forget(SOURCE);
                layout.chains.iter().for_each(|&chain| inner.forget(chain));
            });
        }
        let late = store.chains().update(
            SOURCE,
            &key,
            before.version,
            Change::Seal(Bytes::from_static(b"late")),
        );
        assert_eq!(
            late.await.unwrap_err().code(),
            StatusCode::PreconditionFailed
        );
        let after = (&cluster).read(SOURCE, &key, 0, u32::MAX).await.unwrap();
        assert_eq!(after.state, before.state);
        assert_eq!(write().await.unwrap(), Sealed::Superseded);
        assert_tidy(&cluster);
    }
}

#[tokio::test]
async fn a_direct_write_is_all_or_nothing_despite_a_fault_at_every_operation() {
    let (old, new) = (value(1, 80), value(2, 100));
    for fault in FAULTS {
        for at in 0.. {
            let cluster = Cluster::default();
            let key = id("key");
            put(&cluster, &key, &old);
            let (store, layout) = (EcStore::new(&cluster), layout());
            cluster.arm(at, fault);
            let write = store.write_striped(SOURCE, &key, ChunkVer(1), &new, &layout, 4);
            let result = write.await;
            let reached = cluster.revive();
            assert_full_strength(&cluster);
            let got = read(&cluster, &key).await;
            if result.is_ok() {
                assert_eq!(got.as_ref(), Some(&new), "{fault:?} at {at}");
            } else {
                assert!(got.as_ref() == Some(&old) || got.as_ref() == Some(&new));
            }
            assert_eq!(maintain(&cluster).await.failed, 0);
            assert_tidy(&cluster);
            assert_eq!(read(&cluster, &key).await, got);
            if !reached {
                assert_eq!(at, TOTAL + 1);
                break;
            }
        }
    }
}

#[tokio::test]
async fn new_data_can_be_striped_directly_and_replicated_again() {
    let cluster = Cluster::default();
    let key = id("key");
    let store = EcStore::new(&cluster);
    let data = value(5, 1000);
    let write = async |version, data: &Bytes, unique| {
        let expected = ChunkVer(version);
        let layout = layout();
        let write = store.write_striped(SOURCE, &key, expected, data, &layout, unique);
        write.await.unwrap()
    };
    assert_eq!(write(0, &data, 1).await, Sealed::Yes);
    // A retry of the same write is recognized. A different one is refused.
    assert_eq!(write(0, &data, 1).await, Sealed::Yes);
    assert_eq!(write(0, &value(6, 1000), 2).await, Sealed::Superseded);
    assert_tidy(&cluster);
    assert_eq!(write(1, &value(6, 1000), 3).await, Sealed::Yes);
    assert_eq!(read(&cluster, &key).await, Some(value(6, 1000)));
    assert_eq!(store.replicate(SOURCE, &key).await.unwrap(), ChunkVer(3));
    assert_eq!(store.replicate(SOURCE, &key).await.unwrap(), ChunkVer(3));
    assert_eq!(read(&cluster, &key).await, Some(value(6, 1000)));
    // Both replaced stripes are garbage and need no waiting period.
    let report = worker(&cluster).maintain(Duration::ZERO, false).await;
    assert_eq!((report.removed, report.failed), (2 * TOTAL as u64, 0));
    assert_tidy(&cluster);
}

#[tokio::test]
async fn random_schedules_of_two_workers_and_a_writer_lose_nothing() {
    for seed in 1..=300_u64 {
        let cluster = Cluster::default();
        let keys: Vec<_> = (0..5).map(|i| ChunkId::new([0, i, 0])).collect();
        for (i, key) in keys.iter().enumerate() {
            put(&cluster, key, &value(i as u8, 60 + i));
        }
        cluster.edit(|inner| inner.forgetful = seed % 2 == 0);
        cluster.shuffle(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let (mut a, mut b) = (worker(&cluster), worker(&cluster));
        a.convert(Duration::ZERO).await;
        b.convert(Duration::ZERO).await;
        a.maintain(Duration::ZERO, false).await;
        let store = EcStore::new(&cluster);
        let writer = async {
            let mut last = Vec::new();
            for round in 0..6_u64 {
                let key = &keys[(seed + round) as usize % 3];
                let data = value(100 + round as u8, 70 + round as usize);
                loop {
                    let now = store.read(SOURCE, key).await.unwrap();
                    let done = if round % 2 == 0 {
                        let put = Change::Put(data.clone());
                        store
                            .chains()
                            .update(SOURCE, key, now.version, put)
                            .await
                            .is_ok()
                    } else {
                        let (at, to) = (now.version, layout());
                        let write = store.write_striped(SOURCE, key, at, &data, &to, round);
                        write.await.unwrap() == Sealed::Yes
                    };
                    if done {
                        break;
                    }
                }
                assert_eq!(
                    store.read(SOURCE, key).await.unwrap().data.as_ref(),
                    Some(&data)
                );
                last.retain(|(k, _)| k != key);
                last.push((key.clone(), data));
            }
            last
        };
        let first = async {
            a.convert(COLD).await;
            // Old enough to cancel stripes that are still being written.
            a.maintain(ORPHAN, false).await
        };
        let second = async {
            b.maintain(ORPHAN, true).await;
            b.convert(COLD).await
        };
        let (last, one, two) = tokio::join!(writer, first, second);
        assert_eq!(
            (one.unrecoverable, two.unrecoverable),
            (0, 0),
            "seed {seed}"
        );
        assert_eq!(maintain(&cluster).await.failed, 0, "seed {seed}");
        assert_tidy(&cluster);
        for (i, key) in keys.iter().enumerate() {
            let written = last.iter().find(|(k, _)| k == key).map(|(_, d)| d.clone());
            let expected = written.unwrap_or_else(|| value(i as u8, 60 + i));
            assert_eq!(read(&cluster, key).await, Some(expected), "seed {seed}");
        }
    }
}

/// Keys that never existed start above zero once a chain forgot removals. Only
/// the first new fragment there may cost a failed attempt, with all its bytes.
#[tokio::test]
async fn new_stripes_cost_no_extra_attempts_after_removals_are_forgotten() {
    let cluster = Cluster::default();
    let (store, layout) = (EcStore::new(&cluster), layout());
    for &chain in &layout.chains {
        cluster.edit(|inner| {
            inner.set(chain, &id("old"), State::Data(value(0, 9)));
            inner.set(chain, &id("old"), State::Absent);
            inner.forget(chain);
        });
    }
    let data = value(3, 500);
    let mut costs = Vec::new();
    for n in 0..4 {
        let key = id(&format!("new-{n}"));
        let before = cluster.edit(|inner| inner.operations);
        let write = store.write_striped(SOURCE, &key, ChunkVer(0), &data, &layout, n);
        assert_eq!(write.await.unwrap(), Sealed::Yes);
        costs.push(cluster.edit(|inner| inner.operations) - before);
        assert_eq!(read(&cluster, &key).await.as_ref(), Some(&data));
    }
    assert_eq!(costs, [3 * TOTAL + 1, TOTAL + 1, TOTAL + 1, TOTAL + 1]);
    assert_tidy(&cluster);
}

#[tokio::test]
async fn a_full_chain_postpones_conversions_and_does_not_fill_the_others() {
    let cluster = Cluster::default();
    let full = layout().chains[1];
    cluster.edit(|inner| inner.full.insert(full));
    let data: Vec<_> = (0..20).map(|n| value(n, 100)).collect();
    let key = |n: usize| id(&format!("key-{n:02}"));
    for (n, data) in data.iter().enumerate() {
        put(&cluster, &key(n), data);
    }
    let fragments = || {
        cluster.edit(|inner| {
            let chains = layout().chains.into_iter();
            let tables = chains.filter_map(|chain| inner.tables.get(&chain));
            let rows = tables.flat_map(|table| table.values());
            rows.filter(|(_, state)| *state != State::Absent).count()
        })
    };
    let mut worker = worker(&cluster);
    worker.convert(Duration::ZERO).await;
    for pass in 1..=3 {
        let report = worker.convert(COLD * pass).await;
        assert_eq!((report.converted, report.failed), (0, 0));
        assert_eq!((report.postponed, report.errors.len()), (20, 1));
        // Two attempts at once, always with the same names.
        assert!((1..=2 * (TOTAL - 1)).contains(&fragments()));
    }
    // A client gives up at once and takes its fragments along.
    let store = EcStore::new(&cluster);
    let layout = layout();
    let (first, before) = (key(0), fragments());
    let write = store.write_striped(SOURCE, &first, ChunkVer(1), &data[1], &layout, 9);
    assert_eq!(write.await.unwrap_err().code(), StatusCode::NoSpace);
    assert_eq!(fragments(), before);

    cluster.edit(|inner| inner.full.clear());
    // Postponed keys need not become cold again.
    let report = worker.convert(COLD * 3).await;
    assert_eq!((report.converted, report.postponed), (20, 0));
    assert_tidy(&cluster);
    for (n, data) in data.iter().enumerate() {
        assert_eq!(read(&cluster, &key(n)).await.as_ref(), Some(data));
    }
}
