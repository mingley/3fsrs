use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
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
        self.open_small(partitions, checkpoint_bytes, u64::MAX)
    }

    /// With a limit for the data in memory.
    fn open_small(
        &self,
        partitions: usize,
        checkpoint_bytes: u64,
        memory_bytes: u64,
    ) -> Result<PartitionedKv> {
        let options = LogOptions {
            checkpoint_bytes,
            preallocate_bytes: 64 << 10,
            memory_bytes,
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
    for memory in [0, 100_000, u64::MAX] {
        commit_during_checkpoints(memory);
    }
}

fn commit_during_checkpoints(memory: u64) {
    let directory = Directory::new();
    let kv = directory.open_small(4, 200 << 10, memory).unwrap();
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
    same(&directory.open().unwrap().dump(), &expected);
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
    let run = log::numbered(&directory.0, "run").unwrap()[0].1.clone();
    for path in [&logs[0], &checkpoint, &run, &directory.0.join("identity")] {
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
            let real = writers.starts_with(seen);
            assert!(
                real,
                "{id} read a state that never was: {attempt:?}, {writers:?}"
            );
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
    if left == total {
        return;
    }
    // Follow nodes that never left until one repeats.
    let stuck = |id: &u32| before[id] > 0;
    let mut from: HashMap<u32, u32> = HashMap::new();
    for (id, successors) in after.iter().filter(|(id, _)| stuck(id)) {
        from.extend(
            successors
                .iter()
                .filter(|to| stuck(to))
                .map(|to| (*to, *id)),
        );
    }
    let mut id = *before.keys().find(|id| stuck(id)).expect("a cycle");
    for _ in 0..total {
        id = from[&id];
    }
    let mut cycle = vec![id];
    while from[&id] != cycle[0] {
        id = from[&id];
        cycle.push(id);
    }
    let cycle: Vec<_> = cycle.iter().map(|id| (id, history.get(id))).collect();
    panic!("the history has a cycle: {cycle:?}");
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
            let memory = [0, 3000, u64::MAX][random.below(3) as usize];
            let kv = directory
                .open_small(1 << random.below(5), 40 << 10 << random.below(4), memory)
                .unwrap();
            let done = AtomicBool::new(false);
            let found = thread::scope(|scope| {
                let (clock, serial, kv) = (&clock, &serial, &kv);
                let seed = seed * 100 + incarnation;
                let work = scope.spawn(move || clients(kv, seed, 60, clock, serial, 12));
                if incarnation % 2 == 0 {
                    // Often has changes that the log has not.
                    let done = &done;
                    scope.spawn(move || {
                        // The clients can end before they meet the fault.
                        while !done.load(Ordering::Relaxed) && kv.checkpoint().is_ok() {}
                    });
                }
                thread::sleep(std::time::Duration::from_micros(random.below(20_000)));
                kv.log.as_ref().unwrap().inject(match random.below(4) {
                    0 => Fault::Sync,
                    1 => Fault::Prefix(random.next() as usize >> 8),
                    _ => Fault::Pages(random.next()),
                });
                let found = work.join().unwrap();
                done.store(true, Ordering::Relaxed);
                found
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

/// Every snapshot moves entries out of memory while transactions run.
#[test]
fn histories_stay_serializable_while_entries_move_to_disk() {
    for seed in 0..10 {
        let directory = Directory::new();
        let kv = directory.open_small(4, 1 << 30, 0).unwrap();
        let (clock, serial) = (AtomicU64::new(0), AtomicU64::new(0));
        let history = thread::scope(|scope| {
            let (clock, serial, kv) = (&clock, &serial, &kv);
            let work = scope.spawn(move || clients(kv, seed, 100, clock, serial, 12));
            let mut count = 0;
            while !work.is_finished() {
                kv.checkpoint().unwrap();
                count += 1;
            }
            assert!(count > 3, "{count}");
            work.join().unwrap()
        });
        verify(&history.into_iter().collect(), &lists(&kv));
    }
}

/// Names the first difference only.
#[track_caller]
fn same<T: AsRef<[u8]>>(found: &[(T, T)], expected: &[(T, T)]) {
    let short = |entry: Option<&(T, T)>| {
        entry.map(|(key, value)| {
            let value = value.as_ref();
            (key.as_ref().to_vec(), value.first().copied(), value.len())
        })
    };
    for at in 0..found.len().max(expected.len()) {
        let (left, right) = (found.get(at), expected.get(at));
        let equal = left.zip(right).is_some_and(|(left, right)| {
            left.0.as_ref() == right.0.as_ref() && left.1.as_ref() == right.1.as_ref()
        });
        assert!(
            equal,
            "entry {at} of {} and {}: {:?} instead of {:?}",
            found.len(),
            expected.len(),
            short(left),
            short(right)
        );
    }
}

/// One random transaction on a store and a model. Keys are dense enough for
/// every kind of overlap.
fn step(kv: &PartitionedKv, model: &mut BTreeMap<Vec<u8>, Vec<u8>>, random: &mut Random) -> bool {
    let key = |random: &mut Random| {
        let mut key = vec![random.below(8) as u8 * 32, random.below(40) as u8];
        key.resize(2 + random.below(2) as usize * 30, 7);
        key
    };
    let mut txn = wait(kv.begin()).unwrap();
    let mut next = model.clone();
    for _ in 0..random.below(12) {
        let at = key(random);
        let value = vec![random.next() as u8; 1 + random.below(300) as usize];
        match random.below(7) {
            0 | 1 => assert_eq!(
                wait(txn.get(&at)).unwrap().as_deref(),
                next.get(&at).map(Vec::as_slice)
            ),
            2 => {
                txn.clear(&at).unwrap();
                next.remove(&at);
            }
            3 => {
                txn.max(&at, value.clone().into()).unwrap();
                let old = next.remove(&at).unwrap_or_default();
                next.insert(at, old.max(value));
            }
            4 => {
                let end = key(random);
                let limit = 1 + random.below(60) as usize;
                let found = wait(txn.scan(&at..&end, limit)).unwrap();
                let expected: Vec<KeyValue> = next
                    .iter()
                    .filter(|(key, _)| at <= **key && **key < end)
                    .take(limit)
                    .map(|(key, value)| (key.clone().into(), value.clone().into()))
                    .collect();
                same(&found, &expected);
            }
            _ => {
                txn.set(&at, value.clone().into()).unwrap();
                next.insert(at, value);
            }
        }
    }
    let done = wait(txn.commit()).is_ok();
    if done {
        *model = next;
    }
    done
}

#[test]
fn a_store_larger_than_memory_matches_a_sorted_map() {
    let mut cold = 0;
    for seed in 0..30 {
        let directory = Directory::new();
        let mut random = Random(seed);
        let mut model = BTreeMap::new();
        for _ in 0..4 {
            let memory = [0, 20_000, 60_000, u64::MAX][random.below(4) as usize];
            let partitions = 1 << random.below(4);
            let kv = directory.open_small(partitions, 1 << 30, memory).unwrap();
            same(&kv.dump(), &model.clone().into_iter().collect::<Vec<_>>());
            for _ in 0..150 {
                assert!(step(&kv, &mut model, &mut random));
                if random.below(10) == 0 {
                    kv.checkpoint().unwrap();
                }
            }
            cold += kv.status().cold_partitions;
            same(&kv.dump(), &model.clone().into_iter().collect::<Vec<_>>());
        }
    }
    assert!(cold > 50, "{cold}");
}

/// The process can end before and after each change of a file.
#[test]
fn an_interrupted_snapshot_or_merge_loses_nothing() {
    for seed in 0..60 {
        let directory = Directory::new();
        let mut random = Random(seed);
        let mut model = BTreeMap::new();
        for _ in 0..6 {
            let memory = [0, 20_000, u64::MAX][random.below(3) as usize];
            let kv = directory.open_small(4, 1 << 30, memory).unwrap();
            same(&kv.dump(), &model.clone().into_iter().collect::<Vec<_>>());
            let levels = Arc::clone(kv.tables.levels().unwrap());
            let files = log::numbered(&directory.0, "run").unwrap();
            assert_eq!(files.len(), levels.runs().len());
            // Goes on after a failure, as with a full disk, and ends after one.
            for _ in 0..60 {
                if random.below(10) == 0 {
                    let steps = random.below(12) as usize;
                    levels.steps.store(steps, Ordering::SeqCst);
                }
                assert!(step(&kv, &mut model, &mut random));
                if random.below(4) == 0 {
                    let _ = kv.checkpoint();
                }
                if random.below(8) == 0 && !levels.runs().is_empty() {
                    levels.pause();
                    let count = 1 + random.below(levels.runs().len() as u64) as usize;
                    let _ = levels.merge(count);
                }
            }
            same(&kv.dump(), &model.clone().into_iter().collect::<Vec<_>>());
        }
    }
}

#[test]
fn a_change_is_noticed_after_it_left_the_memory() {
    let directory = Directory::new();
    let kv = directory.open_small(4, 1 << 30, 0).unwrap();
    put(&kv, &[(b"a", b"1"), (b"c", b"1")]).unwrap();
    kv.checkpoint().unwrap();
    let clear = |key: &[u8]| {
        let mut txn = wait(kv.begin()).unwrap();
        txn.clear(key).unwrap();
        wait(txn.commit()).unwrap();
    };
    for scan in [false, true] {
        for change in 0..3 {
            put(&kv, &[(b"a", b"1")]).unwrap();
            let mut txn = wait(kv.begin()).unwrap();
            if scan {
                wait(txn.scan(b"a"..b"c", 9)).unwrap();
            } else {
                wait(txn.get(b"a")).unwrap();
            }
            txn.set(b"own", Bytes::new()).unwrap();
            match change {
                0 => put(&kv, &[(b"a", b"2")]).unwrap(),
                1 => clear(b"a"),
                _ => {}
            }
            kv.checkpoint().unwrap();
            if change < 2 {
                let error = wait(txn.commit()).unwrap_err();
                assert_eq!(error.code(), StatusCode::TransactionConflict);
            }
        }
    }
    // The partition leaves the memory for the first time.
    for scan in [false, true] {
        let directory = Directory::new();
        let kv = directory.open_small(1, 1 << 30, 0).unwrap();
        put(&kv, &[(b"a", b"1")]).unwrap();
        let mut txn = wait(kv.begin()).unwrap();
        if scan {
            wait(txn.scan(b"a"..b"c", 9)).unwrap();
        } else {
            wait(txn.get(b"a")).unwrap();
        }
        txn.set(b"own", Bytes::new()).unwrap();
        put(&kv, &[(b"a", b"2")]).unwrap();
        // Not among the changes of the second snapshot, so only the eviction
        // can hide it.
        kv.tables.write(0).forget(b"a");
        kv.checkpoint().unwrap();
        assert_eq!(kv.status().cold_partitions, 1);
        assert!(wait(txn.commit()).is_err());
    }
    // A snapshot does not disturb what began after the last change.
    put(&kv, &[(b"a", b"3")]).unwrap();
    let mut txn = wait(kv.begin()).unwrap();
    assert_eq!(wait(txn.get(b"a")).unwrap().unwrap(), "3");
    txn.set(b"own", Bytes::new()).unwrap();
    kv.checkpoint().unwrap();
    wait(txn.commit()).unwrap();
}

#[test]
fn a_scan_goes_past_many_entries_that_are_not_on_disk() {
    let directory = Directory::new();
    let kv = directory.open_small(1, 1 << 30, 0).unwrap();
    let key = |i: u32| i.to_be_bytes();
    let change = |from: u32, step: usize, value: Option<&'static [u8]>| {
        let mut txn = wait(kv.begin()).unwrap();
        for i in (from..3000).step_by(step) {
            match value {
                Some(value) => txn.set(&key(i), value.into()).unwrap(),
                None => txn.clear(&key(i)).unwrap(),
            }
        }
        wait(txn.commit()).unwrap();
    };
    change(0, 3, Some(b"disk"));
    kv.checkpoint().unwrap();
    change(1, 3, Some(b"memory"));
    change(2, 3, None);
    let mut txn = wait(kv.begin()).unwrap();
    for limit in [1, 2, 700, 5000] {
        let found = wait(txn.scan(&key(0)..&key(9999), limit)).unwrap();
        let expected = (0..3000_u32).filter(|i| i % 3 < 2).take(limit);
        let found: Vec<_> = found.into_iter().map(|(key, _)| key.to_vec()).collect();
        assert!(
            found.into_iter().eq(expected.map(|i| key(i).to_vec())),
            "{limit}"
        );
    }
}

/// The tables run ahead of the log, so a snapshot can contain commits that do
/// not survive. It must not count before they do.
#[test]
fn a_snapshot_waits_for_the_commits_in_it() {
    let directory = Directory::new();
    let kv = directory.open().unwrap();
    put(&kv, &[(b"a", b"1")]).unwrap();
    let levels = kv.tables.levels().unwrap();
    let mut reads = Vec::new();
    for last in [false, true] {
        let view = tables::View::Changing(&kv.tables);
        let result = kv.tables.snapshot(view, 1, 0, |read| {
            if last {
                assert!(levels.runs().is_empty());
            }
            if read == last {
                Err(conflict())
            } else {
                Ok(())
            }
        });
        reads.push(result.is_err());
        assert!(levels.runs().is_empty());
    }
    assert_eq!(reads, [true, true]);
    assert_eq!(kv.status().files, 0);

    // A backup can only tell how far it is from being confirmed.
    put(&kv, &[(b"b", b"1")]).unwrap();
    let view = tables::View::Changing(&kv.tables);
    kv.tables.snapshot(view, 1, 0, |_| Ok(())).unwrap();
    assert_eq!(levels.archive().unwrap().last, 2);
    drop(kv);
    let kv = directory.open().unwrap();
    let levels = kv.tables.levels().unwrap();
    assert_eq!(levels.archive().unwrap().last, 2);
}

#[test]
fn a_damaged_run_is_an_error_and_not_an_answer() {
    let directory = Directory::new();
    let kv = directory.open_small(4, 1 << 30, 0).unwrap();
    for round in 0..40_u8 {
        put(&kv, &[(&[round, 1], &[round; 900])]).unwrap();
    }
    kv.checkpoint().unwrap();
    let expected = kv.dump();
    drop(kv);
    let run = log::numbered(&directory.0, "run").unwrap()[0].1.clone();
    let original = std::fs::read(&run).unwrap();
    for at in (0..original.len()).step_by(97).chain([original.len() - 1]) {
        let mut damaged = original.clone();
        damaged[at] ^= 4;
        std::fs::write(&run, &damaged).unwrap();
        // With too little memory for everything it can also open, and fail later.
        let opened = directory.open_small(4, 1 << 30, 0);
        let error = match opened {
            Err(error) => error,
            Ok(kv) => (0..40_u8)
                .find_map(|round| {
                    let read = wait(async { kv.begin().await?.get(&[round, 1]).await });
                    match read {
                        Ok(value) => {
                            assert_eq!(value.unwrap(), vec![round; 900]);
                            None
                        }
                        Err(error) => Some(error),
                    }
                })
                .expect("damage was not noticed"),
        };
        assert_eq!(error.code(), StatusCode::ChecksumMismatch, "byte {at}");
    }
    std::fs::write(&run, &original).unwrap();
    assert_eq!(directory.open().unwrap().dump(), expected);
}

/// Stores from before there were runs.
#[test]
fn a_snapshot_in_the_old_format_still_opens() {
    let directory = Directory::new();
    let kv = directory.open().unwrap();
    put(&kv, &[(b"a", b"1"), (b"b", b"2")]).unwrap();
    kv.checkpoint().unwrap();
    put(&kv, &[(b"b", b"3")]).unwrap();
    drop(kv);
    let (position, path) = log::numbered(&directory.0, "checkpoint").unwrap().remove(0);
    let identity = std::fs::read(directory.0.join("identity")).unwrap();
    let mut out = Vec::new();
    let mut block = |body: &[u8]| {
        out.extend_from_slice(&(body.len() as u32).to_le_bytes());
        out.extend_from_slice(&threefs_core::crc32c(body).to_le_bytes());
        out.extend_from_slice(body);
    };
    let position = position.to_le_bytes();
    block(&[b"3FMSNP\0\x02", &identity[..8], &position, &[0; 8]].concat());
    let entry = |key: &[u8], value: &[u8]| {
        [&[1, 0, 1, 0, 0, 0][..], &1_u64.to_le_bytes(), key, value].concat()
    };
    block(&[entry(b"a", b"1"), entry(b"b", b"2")].concat());
    block(&[]);
    block(&2_u64.to_le_bytes());
    std::fs::write(&path, out).unwrap();
    for (_, run) in log::numbered(&directory.0, "run").unwrap() {
        std::fs::remove_file(run).unwrap();
    }
    let expected = [
        (b"a".to_vec(), b"1".to_vec()),
        (b"b".to_vec(), b"3".to_vec()),
    ];
    for memory in [0, u64::MAX] {
        let kv = directory.open_small(4, 1 << 30, memory).unwrap();
        assert_eq!(kv.dump(), expected);
        kv.checkpoint().unwrap();
        assert_eq!(kv.dump(), expected);
    }
}

/// A snapshot holds parts of later commits. A replica that got one must not
/// answer, or become primary, before it has the rest of them.
#[tokio::test]
async fn a_copy_answers_once_its_snapshot_is_complete() {
    let (source, target) = (Directory::new(), Directory::new());
    let mut identity = 7_u64.to_le_bytes().to_vec();
    identity.extend(threefs_core::crc32c(&identity).to_le_bytes());
    std::fs::create_dir_all(&source.0).unwrap();
    std::fs::write(source.0.join("identity"), identity).unwrap();
    let kv = source.open_small(2, 1 << 30, 0).unwrap();
    put(&kv, &[(b"a", b"1"), (b"z", b"1")]).unwrap();
    put(&kv, &[(b"a", b"2"), (b"z", b"2")]).unwrap();
    // As if the second commit came while the first partition was read.
    kv.tables.write(1).forget(b"z");
    let view = tables::View::Changing(&kv.tables);
    kv.tables.snapshot(view, 1, 0, |_| Ok(())).unwrap();
    let archive = kv.tables.levels().unwrap().archive().unwrap();
    let mut data = vec![0; archive.length as usize];
    archive.read_at(&mut data, 0).unwrap();

    let options = LogOptions {
        memory_bytes: 0,
        ..LogOptions::default()
    };
    let mut copy = follower::Follower::open(&target.0, 7, 2, options).unwrap();
    copy.install(1, 0, &data, true).unwrap();
    let ask = |copy: &follower::Follower, position| {
        let backup = copy.reader().backup.unwrap();
        let limit = std::time::Duration::from_millis(50);
        async move { tokio::time::timeout(limit, backup.include(position, 0)).await }
    };
    assert!(ask(&copy, 1).await.is_err());
    drop(copy);
    let error = replica::log_end(&target.0, Some(7)).unwrap_err();
    assert_eq!(error.code(), StatusCode::Unavailable);

    let mut copy = follower::Follower::open(&target.0, 7, 2, options).unwrap();
    assert!(ask(&copy, 1).await.is_err());
    let batch = |first, value: &'static [u8]| {
        let mut writes = BTreeMap::new();
        for key in [b"a", b"z"] {
            let write = Write::Set(Bytes::from_static(value));
            writes.insert(Key::from(&key[..]), write);
        }
        log::Batch {
            epoch: 0,
            first,
            records: 1,
            body: log::encode(&writes, 100).into(),
        }
    };
    assert!(copy.accept(1, 0, &[batch(2, b"2")]).unwrap());
    ask(&copy, 2).await.unwrap().unwrap();
    drop(copy);
    assert_eq!(replica::log_end(&target.0, Some(7)).unwrap().position, 2);

    // Now with everything in memory. A key that the snapshot had early must
    // not miss the next one.
    let target = Directory::new();
    let options = LogOptions::default();
    let mut copy = follower::Follower::open(&target.0, 7, 2, options).unwrap();
    copy.install(1, 0, &data, true).unwrap();
    assert!(
        copy.accept(1, 0, &[batch(2, b"2"), batch(3, b"3")])
            .unwrap()
    );
    let tables = copy.reader().tables;
    let view = tables::View::Changing(&tables);
    tables.snapshot(view, 3, 0, |_| Ok(())).unwrap();
    let runs = tables.levels().unwrap().runs();
    let mut saved = run::Merge::all(&runs, true);
    while let Some((key, entry)) = levels::done(saved.next()).unwrap() {
        assert_eq!(entry.version, 3, "{key:?}");
    }
}
