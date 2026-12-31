use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

use super::*;

/// What a write and sync of one batch leaves on disk before it fails.
#[derive(Debug, Clone)]
pub(super) enum Fault {
    /// Everything, but the sync reports an error.
    Sync,
    /// Only the 4 KiB pages whose bit is set in this mask, repeated.
    Pages(u64),
    /// A prefix of this many bytes.
    Prefix(usize),
}

impl Fault {
    pub(super) fn strike(self, file: &std::fs::File, offset: u64, frame: &[u8]) -> ThreeFsError {
        match self {
            Self::Sync => file.write_all_at(frame, offset).unwrap(),
            Self::Pages(mask) => {
                for (page, bytes) in frame.chunks(4096).enumerate() {
                    if mask >> (page % 64) & 1 == 1 {
                        file.write_all_at(bytes, offset + page as u64 * 4096)
                            .unwrap();
                    }
                }
            }
            Self::Prefix(length) => {
                let length = length % (frame.len() + 1);
                file.write_all_at(&frame[..length], offset).unwrap();
            }
        }
        ThreeFsError::new(StatusCode::Internal, "injected power loss")
    }
}

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn wait<T>(future: impl Future<Output = T>) -> T {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    loop {
        match future.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(value) => return value,
            Poll::Pending => thread::park(),
        }
    }
}

pub(super) struct Directory(pub(super) PathBuf);

impl Directory {
    pub(super) fn new() -> Self {
        static SERIAL: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "threefs-meta-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn open(&self) -> Result<PartitionedKv> {
        self.open_with(4, 1 << 30)
    }

    fn open_with(&self, partitions: usize, checkpoint_bytes: u64) -> Result<PartitionedKv> {
        let options = LogOptions {
            checkpoint_bytes,
            preallocate_bytes: 64 << 10,
        };
        PartitionedKv::open(&self.0, partitions, options)
    }

    fn logs(&self) -> Vec<PathBuf> {
        let logs = log::numbered(&self.0, "log").unwrap();
        logs.into_iter().map(|(_, path)| path).collect()
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        // A replica that just stopped may still close its files.
        for _ in 0..100 {
            if std::fs::remove_dir_all(&self.0).is_ok() {
                return;
            }
            thread::sleep(std::time::Duration::from_millis(5));
        }
        eprintln!("left {} behind", self.0.display());
    }
}

pub(super) struct Random(pub(super) u64);

impl Random {
    pub(super) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(super) fn below(&mut self, end: u64) -> u64 {
        self.next() % end
    }
}

fn put(kv: &PartitionedKv, pairs: &[(&[u8], &[u8])]) -> Result<()> {
    wait(async {
        let mut txn = kv.begin().await?;
        for (key, value) in pairs {
            txn.set(key, Bytes::copy_from_slice(value))?;
        }
        txn.commit().await
    })
}

#[test]
fn transactions_match_a_sorted_map() {
    for partitions in [1, 4, 256] {
        let kv = PartitionedKv::in_memory(partitions).unwrap();
        let mut random = Random(partitions as u64);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for _ in 0..400 {
            let mut txn = wait(kv.begin()).unwrap();
            let mut next = model.clone();
            for _ in 0..random.below(12) {
                let key =
                    |random: &mut Random| vec![random.below(8) as u8 * 32, random.below(6) as u8];
                let at = key(&mut random);
                let value = vec![random.next() as u8; 1 + random.below(3) as usize];
                match random.below(6) {
                    0 => assert_eq!(
                        wait(txn.get(&at)).unwrap().as_deref(),
                        next.get(&at).map(Vec::as_slice)
                    ),
                    1 => {
                        txn.clear(&at).unwrap();
                        next.remove(&at);
                    }
                    2 => {
                        txn.max(&at, value.clone().into()).unwrap();
                        let old = next.remove(&at).unwrap_or_default();
                        next.insert(at, old.max(value));
                    }
                    3 => {
                        let end = key(&mut random);
                        let limit = 1 + random.below(20) as usize;
                        let found = wait(txn.scan(&at..&end, limit)).unwrap();
                        let expected: Vec<KeyValue> = next
                            .iter()
                            .filter(|(key, _)| at <= **key && **key < end)
                            .take(limit)
                            .map(|(key, value)| (key.clone().into(), value.clone().into()))
                            .collect();
                        assert_eq!(found, expected);
                    }
                    _ => {
                        txn.set(&at, value.clone().into()).unwrap();
                        next.insert(at, value);
                    }
                }
            }
            if random.below(4) > 0 {
                wait(txn.commit()).unwrap();
                model = next;
            }
            assert_eq!(kv.dump(), model.clone().into_iter().collect::<Vec<_>>());
        }
    }
}

#[test]
fn only_stale_tracked_reads_conflict() {
    let kv = PartitionedKv::in_memory(4).unwrap();
    put(&kv, &[(b"a", b"1"), (b"c", b"1"), (b"\xf0", b"1")]).unwrap();
    let run = |read: &dyn Fn(&mut PartitionedTransaction), other: &[u8]| {
        let mut txn = wait(kv.begin()).unwrap();
        read(&mut txn);
        txn.set(b"own", Bytes::new()).unwrap();
        put(&kv, &[(other, b"2")]).unwrap();
        wait(txn.validate()).err().map(|error| error.code())
    };
    let stale = Some(StatusCode::TransactionConflict);
    let get = |key: &'static [u8]| {
        move |txn: &mut PartitionedTransaction| {
            wait(txn.get(key)).unwrap();
        }
    };
    assert_eq!(run(&get(b"a"), b"a"), stale);
    assert_eq!(run(&get(b"a"), b"c"), None);
    assert_eq!(run(&get(b"b"), b"b"), stale);
    assert_eq!(
        run(
            &|txn| {
                wait(txn.peek(b"a")).unwrap();
            },
            b"a"
        ),
        None
    );
    let scan = |range: Range<&'static [u8]>, limit| {
        move |txn: &mut PartitionedTransaction| {
            wait(txn.scan(range.clone(), limit)).unwrap();
        }
    };
    // A new key inside the range, across partitions, and past a full page.
    assert_eq!(run(&scan(b"a"..b"z", 100), b"d"), stale);
    assert_eq!(run(&scan(b"a"..b"\xff", 100), b"\xf1"), stale);
    assert_eq!(run(&scan(b"a"..b"z", 1), b"aa"), None);
    assert_eq!(run(&scan(b"a"..b"z", 1), b"a"), stale);

    let mut left = wait(kv.begin()).unwrap();
    let mut right = wait(kv.begin()).unwrap();
    left.max(b"t", Bytes::from_static(b"5")).unwrap();
    right.max(b"t", Bytes::from_static(b"3")).unwrap();
    wait(left.commit()).unwrap();
    wait(right.commit()).unwrap();
    let mut txn = wait(kv.begin()).unwrap();
    assert_eq!(wait(txn.get(b"t")).unwrap().unwrap(), "5");
    assert!(txn.set(b"", Bytes::new()).is_err());
    assert!(txn.set(&[1; MAX_KEY + 1], Bytes::new()).is_err());
}

#[test]
fn a_store_reopens_with_any_partition_count_and_only_once() {
    let directory = Directory::new();
    let kv = directory.open().unwrap();
    assert_eq!(
        directory.open().err().unwrap().code(),
        StatusCode::Unavailable
    );
    for round in 0..40_u8 {
        put(&kv, &[(&[round * 6], &[round]), (b"last", &[round])]).unwrap();
        if round == 10 {
            kv.checkpoint().unwrap();
        }
    }
    let expected = kv.dump();
    drop(kv);
    for partitions in [1, 256, 2] {
        let kv = directory.open_with(partitions, 1 << 30).unwrap();
        assert_eq!(kv.dump(), expected);
        kv.checkpoint().unwrap();
        assert_eq!(directory.logs().len(), 1);
        drop(kv);
    }
}

#[test]
fn checkpoints_during_commits_lose_nothing() {
    let directory = Directory::new();
    let kv = directory.open_with(4, 200 << 10).unwrap();
    thread::scope(|scope| {
        for writer in 0..4_u8 {
            let kv = &kv;
            scope.spawn(move || {
                let mut random = Random(u64::from(writer));
                for round in 0..300_u32 {
                    let mut txn = wait(kv.begin()).unwrap();
                    for _ in 0..3 {
                        let key = [random.next() as u8, writer, random.below(4) as u8];
                        match random.below(3) {
                            0 => txn.clear(&key).unwrap(),
                            1 => txn.max(&key, vec![random.next() as u8].into()).unwrap(),
                            _ => txn.set(&key, round.to_be_bytes().to_vec().into()).unwrap(),
                        }
                    }
                    wait(txn.commit()).unwrap();
                }
            });
        }
        for _ in 0..5 {
            kv.checkpoint().unwrap();
        }
    });
    let expected = kv.dump();
    drop(kv);
    assert!(
        !log::numbered(&directory.0, "checkpoint")
            .unwrap()
            .is_empty()
    );
    assert_eq!(directory.open().unwrap().dump(), expected);
}

#[test]
fn damage_before_the_last_batch_is_never_skipped() {
    let directory = Directory::new();
    let kv = directory.open().unwrap();
    for round in 0..4_u8 {
        put(&kv, &[(b"key", &[round])]).unwrap();
    }
    drop(kv);
    let path = directory.logs()[0].clone();
    let original = std::fs::read(&path).unwrap();
    for at in (0..3 * 4096_usize).filter(|at| at % 4096 < 80) {
        // Padding is not covered, it carries nothing.
        let used = 56 + 4 + 7 + 3 + 1;
        if at % 4096 >= used {
            continue;
        }
        let mut damaged = original.clone();
        damaged[at] ^= 1;
        std::fs::write(&path, &damaged).unwrap();
        assert_eq!(
            directory.open().err().unwrap().code(),
            StatusCode::ChecksumMismatch,
            "byte {at}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), damaged);
    }
    std::fs::write(&path, &original).unwrap();
    drop(directory.open().unwrap());
    // The first segment is complete now, so its end is no longer negotiable.
    assert_eq!(directory.logs().len(), 2);
    let mut damaged = original;
    damaged[3 * 4096 + 58] ^= 1;
    std::fs::write(&path, &damaged).unwrap();
    assert!(directory.open().is_err());
}

#[test]
fn missing_files_are_detected() {
    let directory = Directory::new();
    let kv = directory.open().unwrap();
    put(&kv, &[(b"a", b"1")]).unwrap();
    kv.checkpoint().unwrap();
    put(&kv, &[(b"b", b"1")]).unwrap();
    drop(kv);
    drop(directory.open().unwrap());
    let logs = directory.logs();
    assert_eq!(logs.len(), 2);
    let checkpoint = log::numbered(&directory.0, "checkpoint").unwrap()[0]
        .1
        .clone();
    for path in [&logs[0], &checkpoint, &directory.0.join("identity")] {
        let aside = directory.0.join("aside");
        std::fs::rename(path, &aside).unwrap();
        assert!(directory.open().is_err(), "{path:?}");
        std::fs::rename(&aside, path).unwrap();
    }
    let kv = directory.open().unwrap();
    assert_eq!(kv.dump().len(), 2);
}

/// One attempted transaction on lists. Every write appends the transaction's
/// own number to the list it read, so a list names all its writers in order.
#[derive(Debug, Clone)]
pub(super) struct Attempt {
    pub(super) reads: Vec<(u8, Vec<u32>)>,
    pub(super) writes: BTreeSet<u8>,
    pub(super) begun: u64,
    /// Time of a definite success. `None` if the outcome is unknown.
    pub(super) ended: Option<u64>,
}

pub(super) fn list(value: Option<Bytes>) -> Vec<u32> {
    value
        .unwrap_or_default()
        .chunks(4)
        .map(|id| u32::from_be_bytes(id.try_into().unwrap()))
        .collect()
}

/// Panics unless the history is strictly serializable and `last` holds every
/// acknowledged write. All attempts read each key before they write it.
pub(super) fn verify(history: &HashMap<u32, Attempt>, last: &BTreeMap<u8, Vec<u32>>) {
    let mut present: HashMap<u32, BTreeSet<u8>> = HashMap::new();
    for (key, writers) in last {
        for writer in writers {
            assert!(present.entry(*writer).or_default().insert(*key));
        }
    }
    let happened = |id: &u32| history[id].ended.is_some() || present.contains_key(id);
    let mut after: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut edge = |from: u32, to: u32| {
        if from != to {
            after.entry(from).or_default().push(to);
        }
    };
    for (id, attempt) in history {
        if !happened(id) {
            continue;
        }
        if !attempt.writes.is_empty() {
            // All of the writes or none, and never lost once acknowledged.
            assert_eq!(present.get(id), Some(&attempt.writes), "torn or lost {id}");
        }
        for (key, seen) in &attempt.reads {
            let writers = last.get(key).map_or(&[][..], Vec::as_slice);
            assert!(writers.starts_with(seen), "read a state that never was");
            if let Some(writer) = seen.last() {
                edge(*writer, *id);
            }
            if let Some(next) = writers.get(seen.len()) {
                edge(*id, *next);
            }
        }
    }
    // Real time: anything acknowledged before another began comes first. A
    // chain of time markers keeps this linear in the number of attempts.
    let mut times: Vec<(u64, bool, u32)> = Vec::new();
    for (id, attempt) in history.iter().filter(|(id, _)| happened(id)) {
        times.push((attempt.begun, false, *id));
        times.extend(attempt.ended.map(|time| (time, true, *id)));
    }
    times.sort_unstable();
    let mut marker = u32::MAX;
    for (_, end, id) in times {
        if end {
            edge(id, marker - 1);
            edge(marker, marker - 1);
            marker -= 1;
        } else {
            edge(marker, id);
        }
    }
    // Every node leaves once all its predecessors did, unless on a cycle.
    let mut before: HashMap<u32, usize> = HashMap::new();
    for (from, successors) in &after {
        before.entry(*from).or_default();
        for to in successors {
            *before.entry(*to).or_default() += 1;
        }
    }
    let total = before.len();
    let mut ready: Vec<u32> = before
        .iter()
        .filter_map(|(id, n)| (*n == 0).then_some(*id))
        .collect();
    let mut left = 0;
    while let Some(id) = ready.pop() {
        left += 1;
        for to in after.get(&id).into_iter().flatten() {
            let n = before.get_mut(to).unwrap();
            *n -= 1;
            if *n == 0 {
                ready.push(*to);
            }
        }
    }
    assert_eq!(left, total, "the history has a cycle");
}

#[test]
fn the_checker_rejects_known_anomalies() {
    let attempt = |reads: &[(u8, &[u32])], writes: &[u8], begun, ended| Attempt {
        reads: reads.iter().map(|(k, l)| (*k, l.to_vec())).collect(),
        writes: writes.iter().copied().collect(),
        begun,
        ended,
    };
    let rejects = |history: Vec<Attempt>, last: &[(u8, &[u32])]| {
        let history = (0..).zip(history).collect();
        let last = last.iter().map(|(k, l)| (*k, l.to_vec())).collect();
        std::panic::catch_unwind(|| verify(&history, &last)).is_err()
    };
    // Two concurrent transactions each miss the other's write.
    let skew = vec![
        attempt(&[(1, &[]), (2, &[])], &[1], 0, Some(9)),
        attempt(&[(1, &[]), (2, &[])], &[2], 0, Some(9)),
    ];
    assert!(rejects(skew, &[(1, &[0]), (2, &[1])]));
    let stale = |begun| {
        vec![
            attempt(&[(1, &[])], &[1], 0, Some(1)),
            attempt(&[(1, &[])], &[], begun, Some(9)),
        ]
    };
    assert!(rejects(stale(2), &[(1, &[0])]));
    assert!(!rejects(stale(0), &[(1, &[0])]));
    let write = |ended| vec![attempt(&[(1, &[]), (2, &[])], &[1, 2], 0, ended)];
    assert!(rejects(write(Some(1)), &[]));
    assert!(!rejects(write(None), &[]));
    assert!(rejects(write(None), &[(1, &[0])]));
    assert!(!rejects(write(None), &[(1, &[0]), (2, &[0])]));
}

/// Run clients until the log fails or they are done, and record what they saw.
fn clients(
    kv: &PartitionedKv,
    seed: u64,
    rounds: u32,
    clock: &AtomicU64,
    serial: &AtomicU64,
    keys: u64,
) -> Vec<(u32, Attempt)> {
    let run = |client: u64| {
        let mut random = Random(seed ^ client << 32);
        let mut done = Vec::new();
        for _ in 0..rounds {
            let id = serial.fetch_add(1, Ordering::SeqCst) as u32;
            let begun = clock.fetch_add(1, Ordering::SeqCst);
            let Ok(mut txn) = wait(kv.begin()) else { break };
            let mut attempt = Attempt {
                reads: Vec::new(),
                writes: BTreeSet::new(),
                begun,
                ended: None,
            };
            let picked: BTreeSet<u8> = (0..1 + random.below(4))
                .map(|_| (random.below(keys) * 256 / keys) as u8)
                .collect();
            for key in picked {
                // Values from a scan and a get must follow the same rules.
                let value = if random.below(4) == 0 {
                    let page = wait(txn.scan(&[key]..&[key, 1], 5)).unwrap();
                    page.into_iter().next().map(|(_, value)| value)
                } else {
                    wait(txn.get(&[key])).unwrap()
                };
                let mut writers = list(value);
                attempt.reads.push((key, writers.clone()));
                if random.below(2) == 0 {
                    writers.push(id);
                    let bytes: Vec<u8> = writers.iter().flat_map(|w| w.to_be_bytes()).collect();
                    txn.set(&[key], bytes.into()).unwrap();
                    attempt.writes.insert(key);
                }
                if random.below(8) == 0 {
                    thread::yield_now();
                }
            }
            match wait(txn.commit()) {
                Ok(()) => {
                    attempt.ended = Some(clock.fetch_add(1, Ordering::SeqCst));
                    done.push((id, attempt));
                }
                Err(error) if error.code() == StatusCode::TransactionConflict => {}
                Err(_) => {
                    // A failed read-only transaction has no effect at all.
                    if !attempt.writes.is_empty() {
                        done.push((id, attempt));
                    }
                    break;
                }
            }
        }
        done
    };
    thread::scope(|scope| {
        let run = &run;
        let clients: Vec<_> = (0..6).map(|c| scope.spawn(move || run(c))).collect();
        clients
            .into_iter()
            .flat_map(|c| c.join().unwrap())
            .collect()
    })
}

pub(super) fn lists_of(dump: Vec<(Vec<u8>, Vec<u8>)>) -> BTreeMap<u8, Vec<u32>> {
    dump.into_iter()
        .map(|(key, value)| (key[0], list(Some(value.into()))))
        .collect()
}

fn lists(kv: &PartitionedKv) -> BTreeMap<u8, Vec<u32>> {
    lists_of(kv.dump())
}

#[test]
fn concurrent_histories_are_strictly_serializable() {
    for (partitions, keys) in [(1, 6), (8, 6), (256, 40)] {
        let kv = PartitionedKv::in_memory(partitions).unwrap();
        let (clock, serial) = (AtomicU64::new(0), AtomicU64::new(0));
        let history = clients(&kv, 7, 1500, &clock, &serial, keys);
        assert!(history.len() > 1000);
        verify(&history.into_iter().collect(), &lists(&kv));
    }
}

#[test]
fn histories_stay_serializable_across_power_loss() {
    let mut torn = 0;
    for seed in 0..12_u64 {
        let directory = Directory::new();
        let mut random = Random(seed);
        let (clock, serial) = (AtomicU64::new(0), AtomicU64::new(0));
        let mut history = HashMap::new();
        let mut unknown = HashSet::new();
        for incarnation in 0..6 {
            // Small enough that snapshots also run on their own.
            let kv = directory
                .open_with(1 << random.below(5), 40 << 10 << random.below(4))
                .unwrap();
            let found = thread::scope(|scope| {
                let (clock, serial, kv) = (&clock, &serial, &kv);
                let seed = seed * 100 + incarnation;
                let work = scope.spawn(move || clients(kv, seed, 60, clock, serial, 12));
                thread::sleep(std::time::Duration::from_micros(random.below(20_000)));
                kv.log.as_ref().unwrap().inject(match random.below(4) {
                    0 => Fault::Sync,
                    1 => Fault::Prefix(random.next() as usize >> 8),
                    _ => Fault::Pages(random.next()),
                });
                work.join().unwrap()
            });
            unknown.extend(found.iter().filter(|(_, a)| a.ended.is_none()).map(|f| f.0));
            history.extend(found);
        }
        let last = lists(&directory.open().unwrap());
        let survived: HashSet<u32> = last.values().flatten().copied().collect();
        torn += unknown.difference(&survived).count();
        verify(&history, &last);
    }
    assert!(torn > 0, "no injected fault lost an unacknowledged commit");
}
