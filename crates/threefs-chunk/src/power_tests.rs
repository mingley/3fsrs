//! Power-loss model. Record every write and sync of a concurrent workload,
//! then rebuild what a disk could hold at chosen instants. Only writes that
//! finished before a successful sync began are certain. Any others may be
//! missing, complete or torn, in any combination.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;

use threefs_core::{ChunkId, ChunkVer, Result, StatusCode};

use crate::allocator::Allocator;
use crate::checkpoint::{LOG, NEXT_LOG};
use crate::chunk::ExtentFile;
use crate::{ChunkEngine, EngineConfig, Patch};

const CONFIG: EngineConfig = EngineConfig {
    max_chunk: 64 << 10,
    regions: 7,
};
/// Slots of the smallest class in a region.
const SLOTS: usize = 256;
const BLOCK: usize = 512;

pub(crate) enum Op {
    Write(u64, Vec<u8>),
    Len(u64),
    Punch(u64, u64),
    Sync,
    LogWrite(u64),
    LogSync(u64),
    /// A rewritten log took the place of the old one. Its first `synced` of
    /// `len` bytes were durable by then.
    LogSwap {
        old: Vec<u8>,
        len: u64,
        synced: u64,
        reserved: u64,
    },
    /// Durable zeros now fill the log up to this length.
    LogReserve(u64),
    DirSync,
}

struct Event {
    begin: usize,
    end: usize,
    op: Op,
}

#[derive(Default)]
pub(crate) struct Trace {
    clock: AtomicUsize,
    events: Mutex<Vec<Event>>,
}

impl std::fmt::Debug for Trace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Trace")
    }
}

impl Trace {
    pub(crate) fn tick(&self) -> usize {
        self.clock.fetch_add(1, Ordering::SeqCst)
    }

    pub(crate) fn push(&self, begin: usize, op: Op) {
        let end = self.tick();
        self.events.lock().unwrap().push(Event { begin, end, op });
    }

    pub(crate) fn swap_begin(&self, log: &Path) -> (usize, Vec<u8>) {
        (self.tick(), fs::read(log).unwrap())
    }

    pub(crate) fn swap_end(
        &self,
        (begin, old): (usize, Vec<u8>),
        len: u64,
        synced: u64,
        reserved: u64,
    ) {
        let op = Op::LogSwap {
            old,
            len,
            synced,
            reserved,
        };
        self.push(begin, op);
    }

    pub(crate) fn log_write(&self, len: u64) -> usize {
        let begin = self.tick();
        self.push(begin, Op::LogWrite(len));
        self.tick()
    }
}

/// Faults and tracing for one extent file.
#[derive(Debug, Default)]
pub(crate) struct Disk {
    trace: OnceLock<Arc<Trace>>,
    // Fail the nth sync from now. Linux reports a writeback error only once
    // per descriptor, so later syncs succeed without the lost pages.
    fail_sync: AtomicU32,
    /// Chunks that cannot be read, by their offset.
    pub(crate) unreadable: Mutex<Vec<u64>>,
}

// These shadow the methods that `ExtentFile` derefs to.
impl ExtentFile {
    fn traced(&self, op: Op, run: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
        let Some(trace) = self.disk.trace.get() else {
            return run();
        };
        let begin = trace.tick();
        run()?;
        trace.push(begin, op);
        Ok(())
    }

    pub(crate) fn write_all_at(&self, data: &[u8], offset: u64) -> io::Result<()> {
        self.traced(Op::Write(offset, data.to_vec()), || {
            (**self).write_all_at(data, offset)
        })
    }

    pub(crate) fn set_len(&self, len: u64) -> io::Result<()> {
        self.traced(Op::Len(len), || (**self).set_len(len))
    }

    pub(crate) fn punch(&self, offset: u64, len: u64) -> io::Result<()> {
        self.traced(Op::Punch(offset, len), || self.punch_hole(offset, len))
    }

    pub(crate) fn sync_data(&self) -> io::Result<()> {
        self.traced(Op::Sync, || {
            let due = self
                .disk
                .fail_sync
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
            if due == Ok(1) {
                return Err(io::Error::other("injected writeback failure"));
            }
            (**self).sync_data()
        })
    }

    #[allow(dead_code, reason = "catches syncs that bypass the shared group")]
    pub(crate) fn sync_all(&self) -> io::Result<()> {
        self.sync_data()
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        // SplitMix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("3fsrs-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn id(n: usize) -> ChunkId {
    ChunkId::new((n as u32).to_be_bytes())
}

fn value(key: usize, version: u32) -> Vec<u8> {
    let word = ((key as u64) << 32 | u64::from(version)).to_be_bytes();
    word.repeat(8)
}

/// The same, in slots of four classes.
fn mixed(key: usize, version: u32) -> Vec<u8> {
    let pages = [0, 1, 3, 15][(key + version as usize) % 4];
    value(key, version).repeat(pages * 64 + 1)
}

/// Committed and pending versions of one key.
type State = (Option<u32>, Option<u32>);

/// Each step with its start, its acknowledgement if that promised durability,
/// and the state it leads to. Then the deferred steps with their returns.
#[derive(Default)]
struct History(
    Vec<(usize, Option<usize>, State)>,
    Vec<(usize, usize)>,
    Patched,
);

/// The content of versions that patches made. All others are `mixed`.
type Patched = BTreeMap<u32, Vec<u8>>;

/// Run one mutation, noting when it started and when it was acknowledged.
fn step<T>(
    trace: &Trace,
    history: &mut History,
    after: State,
    run: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let begin = trace.tick();
    let result = run();
    let end = result.is_ok().then(|| trace.tick());
    history.0.push((begin, end, after));
    result
}

/// A deferred commit is certain once any change of any key that began after it
/// was acknowledged. Until then either state may remain.
fn settle_deferred(histories: &mut BTreeMap<usize, History>) {
    let durable: Vec<_> = histories
        .values()
        .flat_map(|h| {
            h.0.iter()
                .filter_map(|&(begin, end, _)| Some((begin, end?)))
        })
        .collect();
    for History(steps, deferred, _) in histories.values_mut() {
        for (step, returned) in deferred.drain(..) {
            let later = durable.iter().filter(|(begin, _)| *begin > returned);
            steps[step].1 = later.map(|(_, end)| *end).min();
        }
    }
}

/// Write one version in a batch, or alone if the batch refuses it.
fn write(
    db: &ChunkEngine,
    id: ChunkId,
    version: ChunkVer,
    data: &[u8],
    pending: bool,
    rng: &mut Rng,
) -> Result<()> {
    if rng.below(2) == 0 {
        let mut batch = db.batch();
        if batch.write(&id, version, data, pending, false) {
            assert_eq!(batch.publish()?.len(), 1);
            return Ok(());
        }
    }
    match pending {
        true => db.stage(id, version, data),
        false => db.put(id, version, data),
    }
    .map(drop)
}

fn mutate(
    db: &ChunkEngine,
    trace: &Trace,
    history: &mut History,
    key: usize,
    rng: &mut Rng,
) -> Result<()> {
    let mut live = None;
    for v in 1..=16 {
        let version = ChunkVer(v);
        let old = db.get(&id(key)).ok();
        match rng.below(7) {
            4.. if live.is_some() => {
                let current = old.as_ref().unwrap();
                let mut data = current.read().unwrap();
                let sums = current.block_sums(&data).unwrap();
                let at = rng.below(data.len());
                let size = 1 + rng.below(2000);
                let word = [key as u8 + 1, v as u8].repeat(1000);
                let mut changes = vec![(at as u32, &word[..size])];
                if at > 20 && rng.below(2) == 0 {
                    changes.insert(0, (3, &word[..9]));
                }
                let end = data.len().max(at + size);
                if end > CONFIG.max_chunk as usize {
                    continue;
                }
                data.resize(end, 0);
                for (at, change) in &changes {
                    let at = *at as usize;
                    data[at..at + change.len()].copy_from_slice(change);
                }
                let sums = current.patched_sums(&sums, &changes)?;
                let patch = Patch {
                    base: current.meta().version,
                    base_checksum: current.meta().checksum,
                    version,
                    len: end as u32,
                    checksum: sums.checksum(),
                    changes: &changes,
                };
                history.2.insert(v, data);
                let ahead = match rng.below(2) {
                    0 => match db.prepare_patch(&id(key), &patch) {
                        Err(e) if e.code() == StatusCode::NoSpace => None,
                        result => Some(result?),
                    },
                    _ => None,
                };
                if rng.below(2) == 0 {
                    step(trace, history, (Some(v), None), || match ahead {
                        Some(ahead) => db.put_prepared(ahead),
                        None => db.put_patch(id(key), &patch),
                    })?;
                    live = Some(v);
                } else {
                    step(trace, history, (live, Some(v)), || match ahead {
                        Some(ahead) => db.stage_prepared(ahead),
                        None => db.stage_patch(id(key), &patch),
                    })?;
                    if rng.below(4) == 0 {
                        let discard = || db.discard(&id(key), version);
                        step(trace, history, (live, None), discard)?;
                    } else {
                        live = Some(v);
                        step(trace, history, (live, None), || {
                            db.commit_deferred(&id(key), version)
                        })?;
                        let last = history.0.len() - 1;
                        let returned = history.0[last].1.take().unwrap();
                        history.1.push((last, returned));
                    }
                }
            }
            0 if live.is_some() => {
                let listed = (id(key), ChunkVer(live.unwrap()));
                step(trace, history, (None, None), || match rng.below(2) {
                    0 => db.remove(&id(key)),
                    _ => db.forget(&[listed]).map(|count| assert_eq!(count, 1)),
                })?;
                live = None;
            }
            1 | 2 => {
                step(trace, history, (live, Some(v)), || {
                    write(db, id(key), version, &mixed(key, v), true, rng)
                })?;
                if rng.below(3) == 0 {
                    step(trace, history, (live, None), || {
                        db.discard(&id(key), version)
                    })?;
                } else {
                    live = Some(v);
                    let deferred = rng.below(3) != 0;
                    step(trace, history, (live, None), || match deferred {
                        true => db.commit_deferred(&id(key), version),
                        false => db.commit(&id(key), version),
                    })?;
                    if deferred {
                        let last = history.0.len() - 1;
                        let returned = history.0[last].1.take().unwrap();
                        history.1.push((last, returned));
                    }
                    if rng.below(8) == 0 {
                        step(trace, history, (live, None), || db.flush())?;
                    }
                }
            }
            _ => {
                live = Some(v);
                // Data without a record shows nowhere, so it is no step. It gets
                // no room if that would take work.
                let prepare = |v| match db.prepare(id(key), version, &mixed(key, v)) {
                    Err(e) if e.code() == StatusCode::NoSpace => Ok(None),
                    result => result.map(Some),
                };
                let ahead = match rng.below(3) {
                    0 => {
                        drop(prepare(v + 100)?);
                        prepare(v)?
                    }
                    _ => None,
                };
                step(trace, history, (live, None), || match ahead {
                    Some(prepared) => db.put_prepared(prepared).map(drop),
                    None => write(db, id(key), version, &mixed(key, v), false, rng),
                })?;
            }
        }
        if let Some(old) = old {
            let version = old.meta().version.get();
            assert_eq!(old.read().unwrap(), content(&history.2, key, version));
        }
    }
    Ok(())
}

fn content(patched: &Patched, key: usize, version: u32) -> Vec<u8> {
    let patched = patched.get(&version).cloned();
    patched.unwrap_or_else(|| mixed(key, version))
}

/// Write the files that could remain if power failed at time `at`.
fn lose_power(
    root: &Path,
    base: &[u8],
    log: &[u8],
    (log_base, reserved_base): (usize, usize),
    events: &[Event],
    at: usize,
    rng: &mut Rng,
) {
    let certain = |end: usize| {
        events
            .iter()
            .any(|s| matches!(s.op, Op::Sync) && s.begin > end && s.end <= at)
    };
    let renamed = |end: usize| {
        events
            .iter()
            .any(|s| matches!(s.op, Op::DirSync) && s.begin > end && s.end <= at)
    };
    // Every log that ever had the name, with its final contents.
    let mut logs = events
        .iter()
        .filter_map(|e| match &e.op {
            Op::LogSwap { old, .. } => Some(old.as_slice()),
            _ => None,
        })
        .chain([log]);
    let mut log = logs.next().unwrap();
    let mut lost_rename = false;
    let mut data = base.to_vec();
    let (mut synced, mut written) = (log_base, log_base);
    let (mut reserved, mut reserving) = (reserved_base, reserved_base);
    for event in events.iter().filter(|e| e.begin <= at) {
        match &event.op {
            Op::Write(offset, bytes) => {
                let offset = *offset as usize;
                let kept = match rng.below(3) {
                    _ if certain(event.end) => 0..bytes.len(),
                    0 => 0..0,
                    1 => 0..bytes.len(),
                    _ => rng.below(bytes.len())..bytes.len(),
                };
                if data.len() < offset + kept.end {
                    data.resize(offset + kept.end, 0);
                }
                data[offset + kept.start..offset + kept.end].copy_from_slice(&bytes[kept]);
            }
            Op::Len(len) if certain(event.end) || rng.below(2) == 0 => {
                data.resize(*len as usize, 0);
            }
            Op::Punch(offset, len) if certain(event.end) || rng.below(2) == 0 => {
                let end = data.len().min((offset + len) as usize);
                data[*offset as usize..end].fill(0);
            }
            // The directory still names the log from before the rename.
            Op::LogWrite(_) | Op::LogSync(_) | Op::LogReserve(_) | Op::LogSwap { .. }
                if lost_rename => {}
            Op::LogSwap {
                len,
                synced: kept,
                reserved: zeros,
                ..
            } => {
                if renamed(event.end) || rng.below(2) == 0 {
                    log = logs.next().unwrap();
                    (synced, written) = (*kept as usize, *len as usize);
                    (reserved, reserving) = (*zeros as usize, *zeros as usize);
                } else {
                    lost_rename = true;
                }
            }
            Op::LogReserve(len) => {
                reserving = *len as usize;
                if event.end <= at {
                    reserved = reserving;
                }
            }
            Op::LogWrite(len) => written = written.max(*len as usize),
            Op::LogSync(len) if event.end <= at => synced = synced.max(*len as usize),
            _ => {}
        }
    }
    let mut kept = synced + rng.below(written - synced + 1);
    if reserved > synced && kept < written {
        // Overwriting durable zeros. A disk writes whole sectors.
        kept = synced.max(kept / BLOCK * BLOCK);
    }
    let mut log = log[..kept].to_vec();
    // The new length can reach the disk before the bytes do, for example when
    // another file's sync commits the same journal transaction.
    if rng.below(2) == 0 {
        let lost = match rng.below(2) {
            0 => synced,
            _ => synced.next_multiple_of(BLOCK),
        };
        if let Some(lost) = log.get_mut(lost..) {
            lost.fill(0);
        }
    }
    let zeros = reserved + rng.below(reserving - reserved + 1);
    log.resize(log.len().max(zeros), 0);
    fs::create_dir(root).unwrap();
    fs::write(root.join("extents.bin"), data).unwrap();
    if rng.below(2) == 0 {
        let unfinished = &log[..rng.below(log.len() + 1)];
        fs::write(root.join(NEXT_LOG), unfinished).unwrap();
    }
    fs::write(root.join(LOG), log).unwrap();
}

fn check(root: &Path, histories: &BTreeMap<usize, History>, at: usize, context: &str) {
    let db = ChunkEngine::open_with_config(root, CONFIG)
        .unwrap_or_else(|e| panic!("{context}: recovery failed: {e}"));
    for (&key, History(history, _, patched)) in histories {
        // An acknowledged state, or that of a later operation in progress.
        let acked = history
            .iter()
            .rposition(|(_, end, _)| end.is_some_and(|end| end <= at))
            .unwrap();
        let allowed: Vec<_> = history[acked..]
            .iter()
            .filter(|(begin, ..)| *begin <= at)
            .map(|(.., state)| *state)
            .collect();
        let (committed, pending) = (db.get(&id(key)).ok(), db.pending(&id(key)));
        let state = [&committed, &pending].map(|c| c.as_ref().map(|c| c.meta().version.get()));
        assert!(
            allowed.contains(&(state[0], state[1])),
            "{context}: key {key} recovered {state:?}, allowed {allowed:?}"
        );
        for chunk in [committed, pending].into_iter().flatten() {
            let version = chunk.meta().version.get();
            let bytes = chunk
                .read()
                .unwrap_or_else(|e| panic!("{context}: key {key} version {version}: {e}"));
            let expected = content(patched, key, version);
            assert_eq!(bytes, expected, "{context}: key {key}");
        }
    }
}

/// Counts a writer out, even one that panics. Others wait for that.
struct Done<'a>(&'a AtomicUsize);

impl Drop for Done<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[test]
fn acknowledged_state_survives_power_loss_at_any_instant() {
    const WRITERS: usize = 8;
    const FILLER: usize = 1000;
    const FILLERS: usize = 144;
    let runs: u64 = std::env::var("THREEFS_POWER_RUNS").map_or(8, |n| n.parse().unwrap());
    let scratch = Scratch::new("power");
    let (mut swaps, mut punches) = (0, 0);
    for seed in 0..runs {
        let mut rng = Rng(seed);
        let root = scratch.0.join(format!("live-{seed}"));
        let db = ChunkEngine::open_with_config(&root, CONFIG).unwrap();
        // The largest class fills several regions, and there are few of them.
        // So they change hands, and some writes have to make room first.
        let mut histories = BTreeMap::new();
        thread::scope(|scope| {
            let db = &db;
            for part in 0..16 {
                scope.spawn(move || {
                    for n in (part..FILLERS).step_by(16) {
                        let key = FILLER + n;
                        db.put(id(key), ChunkVer(1), &mixed(key, 1)).unwrap();
                    }
                });
            }
        });
        for n in 0..FILLERS {
            histories.insert(
                FILLER + n,
                History(vec![(0, Some(0), (Some(1), None))], vec![], Patched::new()),
            );
        }
        for key in 0..WRITERS {
            histories.insert(
                key,
                History(vec![(0, Some(0), (None, None))], vec![], Patched::new()),
            );
        }
        let base = fs::read(root.join("extents.bin")).unwrap();
        let log_base = fs::metadata(root.join("metadata.wal")).unwrap().len() as usize;
        let trace = Arc::new(Trace::default());
        trace.tick();
        db.storage.file.disk.trace.set(trace.clone()).unwrap();
        let reserved_base = {
            let mut wal = db.metadata.writer.lock().unwrap();
            wal.trace = Some(trace.clone());
            wal.reserves = seed % 4 != 0;
            wal.reserved as usize
        };
        let log_base = (log_base, reserved_base);
        if seed % 3 == 1 {
            let nth = 1 + rng.below(60) as u32;
            db.storage.file.disk.fail_sync.store(nth, Ordering::SeqCst);
        }

        let writing = AtomicUsize::new(WRITERS);
        let log_fault = (seed % 3 == 2).then(|| rng.below(12));
        thread::scope(|scope| {
            let (db, trace, writing) = (&db, &*trace, &writing);
            let mut keys = histories.iter_mut().map(|(&key, history)| (key, history));
            for (key, history) in keys.by_ref().take(WRITERS) {
                let mut rng = Rng(seed << 8 | key as u64);
                scope.spawn(move || {
                    // An injected failure ends the run early.
                    let _done = Done(writing);
                    let result = mutate(db, trace, history, key, &mut rng);
                    // There was always room.
                    assert!(result.is_ok() || db.ensure_healthy().is_err(), "{result:?}");
                });
            }
            scope.spawn(move || {
                while writing.load(Ordering::SeqCst) > 0 && db.tidy().is_ok() {
                    thread::yield_now();
                }
            });
            scope.spawn(
                move || {
                    while writing.load(Ordering::SeqCst) > 0 && db.compact_log().is_ok() {}
                },
            );
            scope.spawn(move || {
                for (n, (key, history)) in keys.enumerate() {
                    if log_fault == Some(n) {
                        db.metadata.writer.lock().unwrap().fail_next_sync();
                    }
                    let removed = step(trace, history, (None, None), || db.remove(&id(key)));
                    if removed.is_err() || (n % 2 == 0 && db.compact_once().is_err()) {
                        break;
                    }
                }
            });
        });
        drop(db);
        settle_deferred(&mut histories);
        let log = fs::read(root.join("metadata.wal")).unwrap();
        let mut events = std::mem::take(&mut *trace.events.lock().unwrap());
        events.sort_by_key(|e| e.begin);
        let end = trace.tick();
        let count = |kind: fn(&Op) -> bool| events.iter().filter(|e| kind(&e.op)).count();
        swaps += count(|op| matches!(op, Op::LogSwap { .. }));
        punches += count(|op| matches!(op, Op::Punch(..)));
        for n in 0..48 {
            let at = if n == 0 { end } else { rng.below(end) };
            let root = scratch.0.join(format!("cut-{seed}-{n}"));
            lose_power(&root, &base, &log, log_base, &events, at, &mut rng);
            check(&root, &histories, at, &format!("seed {seed}, time {at}"));
            fs::remove_dir_all(&root).unwrap();
        }
        fs::remove_dir_all(&root).unwrap();
    }
    assert!(
        swaps as u64 > runs && 2 * punches as u64 > runs,
        "{swaps} swaps, {punches} punches"
    );
}

#[test]
fn a_failed_truncation_sync_is_not_hidden_from_writers() {
    let scratch = Scratch::new("truncate-sync");
    let db = ChunkEngine::open_with_config(&scratch.0, CONFIG).unwrap();
    for n in 0..=SLOTS {
        db.put(id(n), ChunkVer(1), &value(n, 1)).unwrap();
    }
    db.remove(&id(SLOTS)).unwrap();
    // Another writer has dirtied its slot but not yet synced it.
    db.remove(&id(0)).unwrap();
    let lease = db
        .storage
        .claim(|slots: &Allocator| slots.allocate(64))
        .unwrap();
    let _dirty = db
        .storage
        .write(id(0), ChunkVer(2), &value(0, 2), lease)
        .unwrap();
    db.storage.file.disk.fail_sync.store(1, Ordering::SeqCst);
    db.compact_once().unwrap_err();
    // The kernel has already reported the loss of that slot's page. Its
    // writer must not mistake the next clean sync for durability.
    let error = db.sync_data().unwrap_err();
    assert_eq!(error.code(), StatusCode::Unavailable);
}

#[test]
fn the_log_never_has_two_unsynced_pages() {
    let scratch = Scratch::new("pages");
    let trace = Arc::new(Trace::default());
    let mut wal = crate::wal::Wal::open(&scratch.0, CONFIG, |_| Ok(())).unwrap();
    let mut end = crate::wal::FILE_HEADER as u64;
    wal.trace = Some(trace.clone());
    let records = |count: usize, len: usize| -> Vec<_> {
        (0..count)
            .map(|n| crate::wal::Record::Remove(ChunkId::new(vec![n as u8 + 1; len])))
            .collect()
    };
    // Many small records, then single records wider than a page.
    for batch in [records(1, 8), records(200, 30), records(3, 9000)] {
        wal.append(&batch).unwrap();
    }
    drop(wal);
    let mut writes = 0;
    let mut unsynced = false;
    for event in trace.events.lock().unwrap().iter() {
        match event.op {
            Op::LogWrite(next) => {
                assert!(!unsynced, "wrote past an unsynced page");
                assert!(end < next && end / 4096 == (next - 1) / 4096);
                end = next;
                unsynced = true;
                writes += 1;
            }
            Op::LogSync(synced) => {
                assert_eq!(synced, end);
                unsynced = false;
            }
            _ => unreachable!(),
        }
    }
    assert!(!unsynced && writes > 9);
    let mut replayed = 0;
    crate::wal::Wal::open(&scratch.0, CONFIG, |_| {
        replayed += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(replayed, 204);
}

/// Every slot is in use, and one of them only by a version that a deferred
/// commit replaced.
#[test]
fn a_full_store_writes_deferred_commits_before_giving_up() {
    let config = EngineConfig {
        regions: 2,
        ..CONFIG
    };
    let scratch = Scratch::new("full");
    let db = ChunkEngine::open_with_config(&scratch.0, config).unwrap();
    for n in 0..SLOTS - 1 {
        db.put(id(n), ChunkVer(1), &value(n, 1)).unwrap();
    }
    let reader = db.get(&id(0)).unwrap();
    db.stage(id(0), ChunkVer(2), &value(0, 2)).unwrap();
    db.commit_deferred(&id(0), ChunkVer(2)).unwrap();
    // A reader keeps the slot after the flush, so the store really is full.
    let error = db.stage(id(1), ChunkVer(2), &value(1, 2)).unwrap_err();
    assert_eq!(error.code(), StatusCode::NoSpace);
    assert_eq!(reader.read().unwrap(), value(0, 1));
    drop(reader);
    db.stage(id(1), ChunkVer(2), &value(1, 2)).unwrap();
    db.commit_deferred(&id(1), ChunkVer(2)).unwrap();
    db.put(id(2), ChunkVer(2), &value(2, 2)).unwrap();
    for n in 0..3 {
        assert_eq!(db.get(&id(n)).unwrap().read().unwrap(), value(n, 2));
    }
}

/// Copy the files of a running engine, as an exit without a flush leaves them.
fn copy(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir(to).unwrap();
    for name in ["extents.bin", LOG] {
        fs::copy(from.join(name), to.join(name)).unwrap();
    }
}

fn versions(db: &ChunkEngine, key: usize) -> State {
    let version = |chunk: Arc<crate::Chunk>| {
        let version = chunk.meta().version.get();
        assert_eq!(chunk.read().unwrap(), value(key, version));
        version
    };
    (
        db.get(&id(key)).ok().map(version),
        db.pending(&id(key)).map(version),
    )
}

#[test]
fn deferred_commits_are_bounded_and_survive_a_log_rewrite_as_pending() {
    let scratch = Scratch::new("deferred");
    let (live, dead) = (scratch.0.join("live"), scratch.0.join("dead"));
    let db = ChunkEngine::open_with_config(&live, CONFIG).unwrap();
    let count = crate::MAX_DEFERRED;
    for n in 0..=count {
        // Even keys replace an older version.
        if n.is_multiple_of(2) {
            db.put(id(n), ChunkVer(1), &value(n, 1)).unwrap();
        }
        db.stage(id(n), ChunkVer(2), &value(n, 2)).unwrap();
    }
    let old = |n: usize| n.is_multiple_of(2).then_some(1);
    let recovered = || {
        copy(&live, &dead);
        ChunkEngine::open_with_config(&dead, CONFIG).unwrap()
    };
    for n in 0..count {
        db.commit_deferred(&id(n), ChunkVer(2)).unwrap();
        assert_eq!(versions(&db, n), (Some(2), None));
    }
    for _ in 0..2 {
        let copy = recovered();
        for n in 0..=count {
            assert_eq!(versions(&copy, n), (old(n), Some(2)), "key {n}");
        }
        db.compact_log().unwrap();
    }
    // One more than fits is durable at once, together with all others.
    db.commit_deferred(&id(count), ChunkVer(2)).unwrap();
    assert_eq!(db.used_slots(), count + 1);
    db.compact_log().unwrap();
    let copy = recovered();
    for n in 0..=count {
        assert_eq!(versions(&copy, n), (Some(2), None), "key {n}");
    }
    drop(copy);
    // Closing writes what is left.
    db.stage(id(0), ChunkVer(3), &value(0, 3)).unwrap();
    db.commit_deferred(&id(0), ChunkVer(3)).unwrap();
    assert_eq!(versions(&recovered(), 0), (Some(2), Some(3)));
    drop(db);
    assert_eq!(versions(&recovered(), 0), (Some(3), None));
}

#[test]
fn a_failed_flush_fences_the_engine_and_keeps_replaced_versions() {
    let scratch = Scratch::new("flush-fault");
    let db = ChunkEngine::open_with_config(&scratch.0, CONFIG).unwrap();
    db.put(id(0), ChunkVer(1), &value(0, 1)).unwrap();
    db.stage(id(0), ChunkVer(2), &value(0, 2)).unwrap();
    db.commit_deferred(&id(0), ChunkVer(2)).unwrap();
    db.metadata.writer.lock().unwrap().fail_next_sync();
    db.flush().unwrap_err();
    assert_eq!(db.used_slots(), 2);
    for error in [
        db.flush().unwrap_err(),
        db.compact_once().unwrap_err(),
        db.put(id(1), ChunkVer(1), &value(1, 1)).unwrap_err(),
        db.commit_deferred(&id(0), ChunkVer(2)).unwrap_err(),
    ] {
        assert_eq!(error.code(), StatusCode::Unavailable);
    }
    assert_eq!(db.used_slots(), 2);
}

/// Both records of a restoration are written on their own, so a crash can also
/// leave the committed version damaged. Doing it again then helps.
#[test]
fn a_damaged_version_is_committed_from_a_copy_of_its_bytes() {
    let scratch = Scratch::new("restore");
    let (live, dead) = (scratch.0.join("live"), scratch.0.join("dead"));
    let mut db = ChunkEngine::open_with_config(&live, CONFIG).unwrap();
    db.put(id(0), ChunkVer(1), &value(0, 1)).unwrap();
    db.stage(id(0), ChunkVer(2), &value(0, 2)).unwrap();
    drop(db);
    db = ChunkEngine::open_with_config(&live, CONFIG).unwrap();
    let staged = db.pending(&id(0)).unwrap();
    let file = &db.storage.file;
    file.write_all_at(b"rot", staged.base.offset).unwrap();
    let refused = [
        db.commit(&id(0), ChunkVer(2)).map(drop),
        db.commit_from(&id(0), ChunkVer(2), &value(0, 3)).map(drop),
        db.commit_from(&id(0), ChunkVer(1), &value(0, 1)).map(drop),
    ];
    assert_eq!(
        refused.map(|result| result.unwrap_err().code()),
        [
            StatusCode::ChecksumMismatch,
            StatusCode::ChecksumMismatch,
            StatusCode::VersionMismatch
        ]
    );
    assert_eq!(db.used_slots(), 2);
    let begin = fs::read(live.join(LOG)).unwrap().len();
    db.commit_from(&id(0), ChunkVer(2), &value(0, 2)).unwrap();
    assert_eq!(versions(&db, 0), (Some(2), None));
    drop(staged);
    assert_eq!(db.used_slots(), 1);
    // Cut the log after every byte of the two records.
    copy(&live, &dead);
    let log = fs::read(live.join(LOG)).unwrap();
    for end in begin..=log.len() {
        fs::write(dead.join(LOG), &log[..end]).unwrap();
        let db = ChunkEngine::open_with_config(&dead, CONFIG).unwrap();
        db.commit_from(&id(0), ChunkVer(2), &value(0, 2)).unwrap();
        assert_eq!(versions(&db, 0), (Some(2), None), "cut at {end}");
        // Repeating it changes nothing.
        let before = db.log_stats().bytes;
        db.commit_from(&id(0), ChunkVer(2), &value(0, 2)).unwrap();
        assert_eq!(db.log_stats().bytes, before);
        drop(db);
        fs::copy(live.join("extents.bin"), dead.join("extents.bin")).unwrap();
    }
}

#[test]
fn small_chunks_in_large_slots_can_use_the_reserve_to_move_together() {
    let scratch = Scratch::new("exchange");
    let config = EngineConfig {
        max_chunk: 64 << 10,
        regions: 4,
    };
    let mut db = ChunkEngine::open_with_config(&scratch.0, config).unwrap();
    let large = vec![5; 64 << 10];
    for n in 0..48 {
        db.put(id(n), ChunkVer(1), &large).unwrap();
    }
    let remove = |db: &ChunkEngine, n| {
        let tombstone = value(n, 2);
        db.put_from_reserve(id(n), ChunkVer(2), &tombstone).unwrap();
    };
    for n in 0..16 {
        remove(&db, n);
    }
    // They fill a region of 16 KiB slots, and only the reserve is free.
    let region = db.get(&id(0)).unwrap().meta().position.region;
    assert_eq!(db.storage.allocator.stuck().unwrap().region, region);
    assert_eq!(db.active_regions(), 3);
    {
        let key = id(8);
        let _busy = db.keys.lock(&key);
        db.tidy().unwrap();
        // Only some have moved, so both regions are in use.
        assert_eq!(db.active_regions(), 4);
        assert!(db.is_untidy());
        assert_eq!(db.get(&id(8)).unwrap().meta().position.region, region);
        assert_ne!(db.get(&id(0)).unwrap().meta().position.region, region);
        // The reserve still works.
        remove(&db, 16);
    }
    for reopen in [false, true] {
        if reopen {
            drop(db);
            db = ChunkEngine::open_with_config(&scratch.0, config).unwrap();
        }
        while db.is_untidy() {
            db.tidy().unwrap();
        }
        assert_eq!(db.active_regions(), 3);
    }
    for n in 17..48 {
        remove(&db, n);
    }
    for n in 48..80 {
        db.put(id(n), ChunkVer(1), &large).unwrap();
    }
    assert!(db.put(id(80), ChunkVer(1), &large).is_err());
    for n in 0..48 {
        assert_eq!(db.get(&id(n)).unwrap().read().unwrap(), value(n, 2));
    }
}

#[test]
fn an_unreadable_version_is_restored_and_stops_no_other_write() {
    let scratch = Scratch::new("unreadable");
    let config = EngineConfig {
        max_chunk: 64 << 10,
        regions: 3,
    };
    let db = ChunkEngine::open_with_config(&scratch.0, config).unwrap();
    // Both regions are half full of small chunks, so a large one needs a move.
    for n in 0..512 {
        db.put(id(n), ChunkVer(1), &value(n, 1)).unwrap();
    }
    for n in (0..512).filter(|n| n % 2 == 0) {
        db.remove(&id(n)).unwrap();
    }
    assert_eq!(db.active_regions(), 2);
    let bad = [1, 257].map(|n| db.get(&id(n)).unwrap());
    let unreadable = || db.storage.file.disk.unreadable.lock().unwrap();
    unreadable().extend(bad.iter().map(|chunk| chunk.base.offset));
    let large = vec![5; 64 << 10];
    let error = db.put(id(600), ChunkVer(1), &large).unwrap_err();
    assert_eq!(error.code(), StatusCode::NoSpace);
    assert_eq!(bad[0].read().unwrap_err().code(), StatusCode::Internal);
    for n in [1, 257] {
        let data = value(n, 1);
        assert!(db.commit_from(&id(n), ChunkVer(1), &value(n, 2)).is_err());
        let new = db.commit_from(&id(n), ChunkVer(1), &data).unwrap();
        assert_eq!(new.read().unwrap(), data);
        assert_eq!(db.get(&id(n)).unwrap().read().unwrap(), data);
    }
    // The bad places are free now, and the disk may have replaced them.
    drop(bad);
    unreadable().clear();
    db.put(id(600), ChunkVer(1), &large).unwrap();
}

#[test]
fn prepared_data_is_invisible_until_it_is_entered_and_checked_like_a_write() {
    let scratch = Scratch::new("prepared");
    let root = scratch.0.join("db");
    let db = ChunkEngine::open_with_config(&root, CONFIG).unwrap();
    let key = id(1);
    db.put(key.clone(), ChunkVer(1), b"old").unwrap();
    let used = db.used_slots();
    let prepare = |v, data: &[u8]| db.prepare(key.clone(), ChunkVer(v), data).unwrap();
    let (first, second, third) = (prepare(2, b"a"), prepare(2, b"b"), prepare(3, b"c"));
    assert_eq!(db.used_slots(), used + 3);
    assert_eq!(db.get(&key).unwrap().read().unwrap(), b"old");
    assert!(db.pending(&key).is_none());

    let staged = db.stage_prepared(second).unwrap();
    assert_eq!(staged.read().unwrap(), b"b");
    let error = db.put_prepared(third).unwrap_err();
    assert_eq!(error.code(), StatusCode::TransactionConflict);
    db.commit(&key, ChunkVer(2)).unwrap();
    let error = db.put_prepared(first).unwrap_err();
    assert_eq!(error.code(), StatusCode::VersionMismatch);
    drop(staged);
    assert_eq!(db.used_slots(), used);

    let left = prepare(3, b"lost");
    let other = ChunkEngine::open_with_config(&scratch.0.join("other"), CONFIG).unwrap();
    let error = other.put_prepared(left).unwrap_err();
    assert_eq!(error.code(), StatusCode::InvalidArgument);
    let left = prepare(3, b"lost");
    drop((db, left));
    let db = ChunkEngine::open_with_config(&root, CONFIG).unwrap();
    assert_eq!(db.get(&key).unwrap().read().unwrap(), b"b");
    assert!(db.pending(&key).is_none());
    assert_eq!(db.used_slots(), used);
}

#[test]
fn a_batch_syncs_all_data_before_it_logs_anything() {
    let scratch = Scratch::new("batch-order");
    let db = ChunkEngine::open_with_config(&scratch.0, CONFIG).unwrap();
    let trace = Arc::new(Trace::default());
    db.storage.file.disk.trace.set(trace.clone()).unwrap();
    db.metadata.writer.lock().unwrap().trace = Some(trace.clone());
    let ids: Vec<_> = (0..5).map(id).collect();
    let mut batch = db.batch();
    for (n, id) in ids[..4].iter().enumerate() {
        let data = value(n, 1);
        assert!(batch.write(id, ChunkVer(1), &data, n % 2 == 0, false));
    }
    assert!(batch.prepare(&ids[4], ChunkVer(1), b"ahead"));
    assert_eq!(batch.sync().unwrap().len(), 1);
    assert_eq!(batch.publish().unwrap().len(), 4);
    drop(batch);
    let mut steps = String::new();
    for event in trace.events.lock().unwrap().iter() {
        steps.push(match event.op {
            Op::Write(..) => 'w',
            Op::Sync => 's',
            Op::LogWrite(_) => 'W',
            Op::LogSync(_) => 'S',
            _ => continue,
        });
    }
    assert_eq!(steps, "wwwwwsWS");
}

#[test]
fn a_failed_sync_fails_the_whole_batch_and_publishes_nothing() {
    for in_log in [false, true] {
        let scratch = Scratch::new("batch-sync");
        let db = ChunkEngine::open_with_config(&scratch.0, CONFIG).unwrap();
        let ids = [id(1), id(2)];
        db.put(id(1), ChunkVer(1), b"old").unwrap();
        match in_log {
            true => db.metadata.writer.lock().unwrap().fail_next_sync(),
            false => db.storage.file.disk.fail_sync.store(1, Ordering::SeqCst),
        }
        let mut batch = db.batch();
        assert!(batch.write(&ids[0], ChunkVer(2), b"new", false, false));
        assert!(batch.write(&ids[1], ChunkVer(1), b"new", false, false));
        assert_eq!(batch.sync().is_ok(), in_log);
        assert!(batch.publish().is_err());
        drop(batch);
        assert_eq!(db.get(&ids[0]).unwrap().read().unwrap(), b"old");
        assert!(db.get(&ids[1]).is_err());
        let mut batch = db.batch();
        assert!(!batch.write(&ids[1], ChunkVer(1), b"new", false, false));
        drop(batch);
        // The log may hold what it failed to sync, so those slots stay taken.
        assert_eq!(db.used_slots(), if in_log { 3 } else { 1 });
        drop(db);
        let db = ChunkEngine::open_with_config(&scratch.0, CONFIG).unwrap();
        assert_eq!(db.get(&ids[1]).is_ok(), in_log);
    }
}
