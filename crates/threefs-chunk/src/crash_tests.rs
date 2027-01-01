//! Process crashes leave the kernel's page cache intact. These tests exercise
//! reopen and WAL replay without destructors, including a torn final record.
//! They cannot simulate a power cut that loses unsynced writes.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{self, Command};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use threefs_core::{ChunkId, ChunkVer, StatusCode, crc32c};

use crate::checkpoint::{LOG, NEXT_LOG};
use crate::{ChunkEngine, EngineConfig, Patch, Position};

const CRASH: i32 = 73;
static EXIT_AT: OnceLock<String> = OnceLock::new();

pub(super) fn cut(name: &str) {
    if EXIT_AT.get().is_some_and(|point| point == name) {
        process::exit(CRASH);
    }
}

const OLD: &[u8] = b"previous contents";
const PATCHED: &[u8] = b"pRevious content!!";
const NEW: &[u8] = &[0xbc; 64];
const LARGE: &[u8] = &[0xbd; 8192];
const HOLE: u8 = 94;
/// Slots of the smallest class in a region.
const SLOTS: usize = 256;
const CONFIG: EngineConfig = EngineConfig {
    max_chunk: 16 << 10,
    regions: 3,
};

fn key() -> ChunkId {
    ChunkId::new(b"subject")
}

/// Sorts before the subject.
fn earlier() -> ChunkId {
    ChunkId::new(b"earlier")
}

fn large() -> ChunkId {
    ChunkId::new(b"large")
}

fn open(root: &Path) -> ChunkEngine {
    let db = ChunkEngine::open_with_config(root, CONFIG).unwrap();
    db.metadata.writer.lock().unwrap().reserves = true;
    db
}

// Run only in the subprocess. Set the hook *after* replay so an early exit
// cannot be mistaken for a crash inside the operation under test.
fn run_child(op: &str) -> ! {
    let point = env::var("THREEFS_CRASH_POINT").unwrap();
    let root = env::var_os("THREEFS_CRASH_ROOT").unwrap();
    let db = open(Path::new(&root));
    // Within reserved space the kernel copies an append whole. A short write
    // is possible only where it extends the file, as when the disk fills up.
    db.metadata.writer.lock().unwrap().reserves = point != "wal_partial";
    EXIT_AT.set(point.clone()).unwrap();
    match op {
        "put" => {
            db.put(key(), ChunkVer(2), NEW).unwrap();
        }
        "batch" => {
            let keys = [earlier(), key()];
            let mut batch = db.batch();
            assert!(batch.write(&keys[0], ChunkVer(1), OLD, false, false));
            assert!(batch.write(&keys[1], ChunkVer(2), NEW, false, false));
            batch.publish().unwrap();
        }
        "squeeze" => {
            db.put(large(), ChunkVer(1), LARGE).unwrap();
        }
        "stage" => {
            db.stage(key(), ChunkVer(2), NEW).unwrap();
        }
        "commit" => {
            db.commit(&key(), ChunkVer(2)).unwrap();
        }
        "deferred" => {
            db.commit_deferred(&key(), ChunkVer(2)).unwrap();
            // Its record precedes the next change of the same key.
            db.remove(&key()).unwrap();
        }
        "patch" => {
            db.put_patch(key(), &patch()).unwrap();
        }
        "discard" => db.discard(&key(), ChunkVer(2)).unwrap(),
        "remove" => db.remove(&key()).unwrap(),
        "forget" => {
            let chunks = [(key(), ChunkVer(1)), (earlier(), ChunkVer(1))];
            db.forget(&chunks).unwrap();
        }
        "compact" => {
            db.compact_once().unwrap();
        }
        "rewrite" => {
            db.compact_log().unwrap();
        }
        _ => panic!("unexpected operation {op}"),
    }
    panic!("{op} missed cut at {point}");
}

fn prepare(root: &Path, op: &str) {
    fs::create_dir(root).unwrap();
    let db = open(root);
    // Leave the log full, so that the operation under test reserves more.
    db.metadata.writer.lock().unwrap().reserves = op == "rewrite";
    if op == "compact" {
        // One live chunk in the second region and just one possible destination.
        for i in 0..=u8::MAX {
            db.put(ChunkId::new([i]), ChunkVer(1), &[i]).unwrap();
        }
    }
    if op == "rewrite" {
        for version in 1..=20 {
            db.put(key(), ChunkVer(version), NEW).unwrap();
        }
        db.remove(&key()).unwrap();
    }
    db.put(key(), ChunkVer(1), OLD).unwrap();
    if op == "forget" {
        db.put(earlier(), ChunkVer(1), OLD).unwrap();
    }
    if op == "squeeze" {
        // Both regions belong to other classes. The larger slots are not a good
        // fit, but the small chunks can move there.
        for i in 0..10 {
            db.put(ChunkId::new([i]), ChunkVer(1), &filler(i)).unwrap();
        }
    }
    if op == "compact" {
        db.remove(&ChunkId::new([HOLE])).unwrap();
    } else if matches!(op, "commit" | "deferred" | "discard") {
        db.stage(key(), ChunkVer(2), NEW).unwrap();
    }
}

/// Turns `OLD` into `PATCHED`.
fn patch() -> Patch<'static> {
    Patch {
        base: ChunkVer(1),
        base_checksum: crc32c(OLD),
        version: ChunkVer(2),
        len: PATCHED.len() as u32,
        checksum: crc32c(PATCHED),
        changes: &[(1, b"R"), (16, b"!!")],
    }
}

fn filler(i: u8) -> Vec<u8> {
    vec![i; if i.is_multiple_of(2) { 1 } else { 12 << 10 }]
}

fn check_value(db: &ChunkEngine, removed: bool, replaced: bool) {
    check_bytes(db, removed, replaced, NEW);
}

fn check_bytes(db: &ChunkEngine, removed: bool, replaced: bool, new: &[u8]) {
    if removed {
        let error = db.get(&key()).expect_err("removed chunk reappeared");
        assert_eq!(error.code(), StatusCode::NotFound);
    } else {
        let chunk = db.get(&key()).unwrap();
        let (version, bytes) = if replaced { (2, new) } else { (1, OLD) };
        assert_eq!(chunk.meta().version, ChunkVer(version));
        assert_eq!(chunk.read().unwrap(), bytes);
    }
}

fn check_replay(root: &Path, op: &str, point: &str) {
    // A completed write, even before fsync, is visible across process death.
    // A short append must be trimmed back to the last complete transaction.
    let truncated = matches!(point, "truncated" | "truncate_synced");
    let applied = truncated
        || matches!(
            point,
            "wal_written" | "wal_synced" | "published" | "punched"
        );
    let removed = matches!(op, "remove" | "deferred" | "forget") && applied;
    let replaced = matches!(op, "put" | "commit" | "patch" | "batch") && applied;
    let new = if op == "patch" { PATCHED } else { NEW };
    let staged = matches!(
        (op, applied),
        ("stage", true) | ("commit" | "deferred" | "discard", false)
    );
    if op == "rewrite" {
        let renamed = matches!(point, "rewrite_renamed" | "rewrite_durable");
        assert_eq!(root.join(NEXT_LOG).exists(), !renamed);
        let log = fs::read(root.join(LOG)).unwrap();
        let used = log.iter().rposition(|&b| b != 0).unwrap() + 1;
        assert_eq!(used < log.len(), renamed, "space for later appends");
        assert_eq!(used < 100, renamed);
    }
    let db = open(root);
    assert!(!root.join(NEXT_LOG).exists());
    check_bytes(&db, removed, replaced, new);
    if op == "compact" {
        let regions = if truncated { 1 } else { 2 };
        assert_eq!(
            fs::metadata(root.join("extents.bin")).unwrap().len(),
            regions * CONFIG.region_size()
        );
        let first = Position {
            region: 0,
            class: 0,
            slot: 0,
        };
        let expected = if applied {
            Position {
                slot: HOLE.into(),
                ..first
            }
        } else {
            Position { region: 1, ..first }
        };
        assert_eq!(db.get(&key()).unwrap().meta().position, expected);
        assert_eq!(db.used_slots(), SLOTS);
        for i in (0..=u8::MAX).filter(|&i| i != HOLE) {
            assert_eq!(db.get(&ChunkId::new([i])).unwrap().read().unwrap(), [i]);
        }
    } else if op == "squeeze" {
        assert_eq!(db.used_slots(), 11);
        assert_eq!(db.active_regions(), if applied { 1 } else { 2 });
        db.put(large(), ChunkVer(1), LARGE).unwrap();
        for i in 0..10 {
            let chunk = db.get(&ChunkId::new([i])).unwrap();
            assert_eq!(chunk.read().unwrap(), filler(i));
        }
        assert_eq!(db.get(&large()).unwrap().read().unwrap(), LARGE);
        return;
    } else {
        let layer = op == "patch" && applied;
        // Of several chunks, a torn record can leave the later ones.
        let other = db.get(&earlier()).is_ok();
        assert!(other == (op == "forget") || applied || point == "wal_partial");
        assert!(!(other && removed));
        assert!(other || !(op == "batch" && applied));
        let used = [!removed, staged, layer, other]
            .into_iter()
            .filter(|&b| b)
            .count();
        assert_eq!(db.used_slots(), used);
    }
    let pending = db.handle_uncommitted_chunks(&[]);
    assert_eq!(pending.len(), usize::from(staged));
    if staged {
        assert_eq!(pending[0].id, key());
        assert_eq!(pending[0].version, ChunkVer(2));
        assert_eq!(pending[0].checksum, crc32c(NEW));
        assert_eq!(db.commit(&key(), ChunkVer(2)).unwrap().read().unwrap(), NEW);
    }

    // Append after recovery. A stale append offset or leaked/aliased slot
    // can survive a single reopen and only manifest after another write.
    let probe = ChunkId::new(b"probe");
    db.put(probe.clone(), ChunkVer(1), b"after").unwrap();
    drop(db);
    let db = open(root);
    check_bytes(&db, removed, replaced || staged, new);
    assert_eq!(db.get(&probe).unwrap().read().unwrap(), b"after");
    assert!(db.handle_uncommitted_chunks(&[]).is_empty());
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(test: &str) -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .join(format!("{test}-{}-{nonce}", process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn recovered_state_at_each_cut() {
    if let Ok(op) = env::var("THREEFS_CRASH_OP") {
        run_child(&op);
    }
    let exe = env::current_exe().unwrap();
    let scratch = Scratch::new("crash");
    let data = ["allocated", "data_written", "data_synced"];
    let metadata = [
        "wal_reserving",
        "wal_partial",
        "wal_written",
        "wal_synced",
        "published",
    ];
    let truncation = ["punched", "truncated", "truncate_synced"];
    let rewrite = [
        "rewrite_partial",
        "rewrite_synced",
        "rewrite_renamed",
        "rewrite_durable",
    ];
    for op in [
        "put", "patch", "stage", "commit", "deferred", "discard", "remove", "forget", "compact",
        "squeeze", "rewrite", "batch",
    ] {
        let baseline = scratch.0.join(op);
        prepare(&baseline, op);
        let writes_data = matches!(
            op,
            "put" | "patch" | "stage" | "compact" | "squeeze" | "batch"
        );
        let points = data
            .iter()
            .filter(|_| writes_data)
            .chain(metadata.iter().filter(|_| op != "rewrite"))
            .chain(rewrite.iter().filter(|_| op == "rewrite"))
            .chain(truncation.iter().filter(|_| op == "compact"));
        for &point in points {
            eprintln!("testing {op} at {point}");
            // Copy a closed engine so every crash sees the same durable prefix.
            let root = scratch.0.join(format!("{op}-{point}"));
            fs::create_dir(&root).unwrap();
            for entry in fs::read_dir(&baseline).unwrap() {
                let entry = entry.unwrap();
                fs::copy(entry.path(), root.join(entry.file_name())).unwrap();
            }
            let output = Command::new(&exe)
                .args([
                    "--exact",
                    "crash_tests::recovered_state_at_each_cut",
                    "--nocapture",
                ])
                .env("THREEFS_CRASH_OP", op)
                .env("THREEFS_CRASH_POINT", point)
                .env("THREEFS_CRASH_ROOT", &root)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                Some(CRASH),
                "{op} at {point}: {output:?}"
            );
            check_replay(&root, op, point);
        }
    }
}

#[test]
fn ambiguous_sync_blocks_reuse_and_truncation_until_replay() {
    let scratch = Scratch::new("sync");
    let db = open(&scratch.0);
    db.metadata.writer.lock().unwrap().fail_next_sync();
    let error = db.put(key(), ChunkVer(1), OLD).unwrap_err();
    assert_eq!(error.code(), StatusCode::Internal);
    let other = ChunkId::new(b"other");
    let blocked = db.put(other.clone(), ChunkVer(1), NEW).unwrap_err();
    assert_eq!(blocked.code(), StatusCode::Unavailable);
    assert_eq!(
        db.compact_once().unwrap_err().code(),
        StatusCode::Unavailable
    );
    drop(db);

    // The failed sync followed a complete append. Replaying it must keep
    // that slot reserved even though the original put returned an error.
    let db = open(&scratch.0);
    check_value(&db, false, false);
    db.put(other.clone(), ChunkVer(1), NEW).unwrap();
    drop(db);
    let db = open(&scratch.0);
    check_value(&db, false, false);
    assert_eq!(db.get(&other).unwrap().read().unwrap(), NEW);
    assert_eq!(db.used_slots(), 2);
}

#[test]
fn live_extents_preclude_partial_wal_header_repair() {
    let scratch = Scratch::new("header");
    let wal = scratch.0.join("metadata.wal");
    let db = open(&scratch.0);
    let header = fs::read(&wal).unwrap();
    assert!(!header.is_empty());
    db.put(key(), ChunkVer(1), OLD).unwrap();
    drop(db);

    // Initial WAL creation must have finished before data writes began.
    // Finishing a partial header now would silently forget committed data.
    for n in 0..header.len() {
        fs::write(&wal, &header[..n]).unwrap();
        let error = ChunkEngine::open_with_config(&scratch.0, CONFIG).unwrap_err();
        assert_eq!(
            error.code(),
            StatusCode::ChecksumMismatch,
            "header length {n}"
        );
        assert_eq!(fs::read(&wal).unwrap(), header[..n]);
    }
}

#[test]
fn a_failed_batch_keeps_its_slots_from_concurrent_writers() {
    const WRITERS: u8 = 8;
    let scratch = Scratch::new("batch");
    let db = open(&scratch.0);
    db.metadata.writer.lock().unwrap().fail_next_sync();
    let start = std::sync::Barrier::new(usize::from(WRITERS));
    // Later rounds would reuse any slot that the failed batch released.
    std::thread::scope(|scope| {
        for n in 0..WRITERS {
            let (db, start) = (&db, &start);
            scope.spawn(move || {
                start.wait();
                for version in 1..=20 {
                    let result = db.put(ChunkId::new([n]), ChunkVer(version), &[n; 64]);
                    assert!(result.is_err(), "no log write can succeed");
                }
            });
        }
    });
    let held = db.used_slots();
    assert!((1..=usize::from(WRITERS)).contains(&held));
    drop(db);
    // Replay finds the complete, unacknowledged batch with intact data.
    let db = open(&scratch.0);
    assert_eq!(db.used_slots(), held);
    let mut found = 0;
    for n in 0..WRITERS {
        if let Ok(chunk) = db.get(&ChunkId::new([n])) {
            assert_eq!(chunk.read().unwrap(), [n; 64]);
            found += 1;
        }
    }
    assert_eq!(found, held);
}
