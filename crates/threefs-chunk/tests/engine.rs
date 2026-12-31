//! End-to-end tests against real extent and metadata files.

use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;

use threefs_chunk::{CHUNKS_PER_GROUP, ChunkEngine, EngineConfig};
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, crc32c};

const SLOT_SIZE: u32 = 64;

struct Store(PathBuf);

impl Store {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("engine-{}-{serial}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn open(&self, groups: u32) -> ChunkEngine {
        ChunkEngine::open_with_config(
            &self.0,
            EngineConfig {
                slot_size: SLOT_SIZE,
                groups,
            },
        )
        .unwrap()
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn id(n: usize) -> ChunkId {
    ChunkId::new((n as u32).to_be_bytes())
}

fn fails<T>(result: Result<T>, code: StatusCode) {
    let error = result.err().expect("operation unexpectedly succeeded");
    assert_eq!(error.code(), code, "{error}");
}

#[test]
fn replaced_and_deleted_extents_are_pinned_until_the_last_reader() {
    let dir = Store::new();
    let engine = dir.open(1);
    let first = engine.put(id(0), ChunkVer(1), b"old").unwrap();
    let cached = Arc::downgrade(&first);
    assert!(engine.is_current(&id(0), &cached));
    assert!(!engine.is_current(&id(1), &cached));

    let second = engine.put(id(0), ChunkVer(2), b"new").unwrap();
    assert_ne!(first.meta().position, second.meta().position);
    assert!(!engine.is_current(&id(0), &cached));
    engine.remove(&id(0)).unwrap();
    assert!(!engine.is_current(&id(0), &Arc::downgrade(&second)));
    fails(engine.get(&id(0)), StatusCode::NotFound);

    // The two retired slots remain in use. A full engine cannot even
    // overwrite an existing ID in place to satisfy a new write.
    for n in 2..CHUNKS_PER_GROUP {
        engine.put(id(n), ChunkVer(1), b"occupied").unwrap();
    }
    assert_eq!(engine.used_slots(), CHUNKS_PER_GROUP);
    fails(
        engine.put(id(2), ChunkVer(2), b"replace"),
        StatusCode::Unavailable,
    );
    assert_eq!(engine.get(&id(2)).unwrap().read().unwrap(), b"occupied");
    assert_eq!(first.read().unwrap(), b"old");

    let released = first.meta().position;
    drop(first);
    assert!(cached.upgrade().is_none());
    let replacement = engine.put(id(2), ChunkVer(2), b"replace").unwrap();
    assert_eq!(replacement.meta().position, released);
    assert_eq!(second.read().unwrap(), b"new");
    drop(second);
    assert_eq!(engine.used_slots(), CHUNKS_PER_GROUP - 2);
    drop(replacement);
    drop(engine);

    let reopened = dir.open(1);
    assert_eq!(reopened.used_slots(), CHUNKS_PER_GROUP - 2);
    fails(reopened.get(&id(0)), StatusCode::NotFound);
    assert_eq!(reopened.get(&id(2)).unwrap().read().unwrap(), b"replace");
}

#[test]
fn restart_recovers_and_resolves_pending_writes_per_binary_prefix() {
    let dir = Store::new();
    let a = ChunkId::new([0xff, 0, 1]);
    let b = ChunkId::new([0xff, 1, 1]);
    let c = ChunkId::new([0xff, 1, 2]);
    {
        let engine = dir.open(1);
        engine.put(a.clone(), ChunkVer(1), b"a1").unwrap();
        engine.put(b.clone(), ChunkVer(1), b"b1").unwrap();
        engine.stage(a.clone(), ChunkVer(2), b"a2").unwrap();
        engine.stage(b.clone(), ChunkVer(2), b"b2").unwrap();
        engine.stage(c.clone(), ChunkVer(1), b"c1").unwrap();
        assert_eq!(engine.used_slots(), 5);
    }
    {
        let engine = dir.open(1);
        let pending = engine.handle_uncommitted_chunks(&[0xff, 0]);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, a);
        assert_eq!(pending[0].version, ChunkVer(2));
        assert_eq!(pending[0].checksum, crc32c(b"a2"));
        assert_eq!(engine.handle_uncommitted_chunks(&[]).len(), 3);
        assert_eq!(engine.get(&a).unwrap().read().unwrap(), b"a1");
        fails(engine.get(&c), StatusCode::NotFound);
        fails(engine.commit(&a, ChunkVer(1)), StatusCode::VersionMismatch);
        fails(engine.discard(&b, ChunkVer(3)), StatusCode::VersionMismatch);
        fails(
            engine.put(a.clone(), ChunkVer(3), b"a3"),
            StatusCode::TransactionConflict,
        );
        fails(engine.remove(&a), StatusCode::TransactionConflict);
        assert_eq!(engine.discard_uncommitted_chunks(&[0xff, 1]).unwrap(), 2);
        assert_eq!(engine.discard_uncommitted_chunks(&[0xff, 1]).unwrap(), 0);
        assert_eq!(engine.used_slots(), 3);
    }
    {
        let engine = dir.open(1);
        assert_eq!(engine.handle_uncommitted_chunks(&[]).len(), 1);
        assert_eq!(
            engine.commit(&a, ChunkVer(2)).unwrap().read().unwrap(),
            b"a2"
        );
        let rejected = engine.stage(b.clone(), ChunkVer(3), b"later").unwrap();
        let page = engine.sync_page(&[0xff, 1], None, 8, 128).unwrap();
        engine.discard(&b, ChunkVer(3)).unwrap();
        assert_eq!(rejected.read().unwrap(), b"later");
        assert_eq!(engine.used_slots(), 3);
        drop(rejected);
        assert_eq!(engine.used_slots(), 2);
        // Repair pages own metadata, not leases. The older snapshot still
        // describes the pending version although its slot is free for reuse.
        assert_eq!(page.entries.len(), 1);
        assert!(page.entries[0].pending);
        assert_eq!(page.entries[0].meta.id, b);
        assert_eq!(page.entries[0].meta.version, ChunkVer(3));
        let current = engine.sync_page(&[0xff, 1], None, 8, 128).unwrap();
        assert_eq!(current.entries.len(), 1);
        assert!(!current.entries[0].pending);
        assert_eq!(current.entries[0].meta.version, ChunkVer(1));
    }
    let engine = dir.open(1);
    assert!(engine.handle_uncommitted_chunks(&[]).is_empty());
    assert_eq!(engine.get(&a).unwrap().read().unwrap(), b"a2");
    assert_eq!(engine.get(&b).unwrap().read().unwrap(), b"b1");
    fails(engine.get(&c), StatusCode::NotFound);
    for v in [1, 2] {
        fails(
            engine.put(a.clone(), ChunkVer(v), b"stale"),
            StatusCode::VersionMismatch,
        );
    }
    assert_eq!(engine.used_slots(), 2);
}

#[test]
fn extent_corruption_surfaces_after_restart_and_is_isolated_to_its_slot() {
    let dir = Store::new();
    let data = [0x55; SLOT_SIZE as usize];
    let positions = {
        let engine = dir.open(1);
        engine.put(id(1), ChunkVer(1), b"neighbor").unwrap();
        let victim = engine.put(id(2), ChunkVer(1), &data).unwrap();
        let staged = engine.stage(id(1), ChunkVer(2), &data).unwrap();
        assert_eq!(victim.meta().len, SLOT_SIZE);
        assert_eq!(victim.meta().checksum, crc32c(&data));
        [victim.meta().position, staged.meta().position]
    };
    let mut file = OpenOptions::new()
        .write(true)
        .open(dir.0.join("extents.bin"))
        .unwrap();
    for pos in positions {
        let index = u64::from(pos.group) * CHUNKS_PER_GROUP as u64 + u64::from(pos.slot);
        file.seek(SeekFrom::Start((index + 1) * u64::from(SLOT_SIZE) - 1))
            .unwrap();
        file.write_all(&[0x54]).unwrap();
    }
    file.sync_data().unwrap();
    drop(file);

    let engine = dir.open(1);
    fails(
        engine.get(&id(2)).unwrap().read(),
        StatusCode::ChecksumMismatch,
    );
    fails(
        engine.commit(&id(1), ChunkVer(2)),
        StatusCode::ChecksumMismatch,
    );
    assert_eq!(engine.handle_uncommitted_chunks(&[]).len(), 1);
    assert_eq!(engine.get(&id(1)).unwrap().read().unwrap(), b"neighbor");
}

fn pattern(index: usize, version: u32) -> [u8; SLOT_SIZE as usize] {
    let mut data = [0; SLOT_SIZE as usize];
    for block in data.as_chunks_mut::<8>().0 {
        block[..4].copy_from_slice(&(index as u32).to_be_bytes());
        block[4..].copy_from_slice(&version.to_be_bytes());
    }
    data
}

#[test]
fn readers_hold_consistent_snapshots_during_writes_and_group_compaction() {
    const EXTRA: usize = 8;
    const HOLES: usize = 24;
    const HOT: usize = CHUNKS_PER_GROUP + EXTRA - 1;
    const COLD: usize = CHUNKS_PER_GROUP;
    const LAST: u32 = 33;

    let dir = Store::new();
    let engine = dir.open(2);
    for n in 0..=HOT {
        engine.put(id(n), ChunkVer(1), &pattern(n, 1)).unwrap();
    }
    for n in 0..HOLES {
        engine.remove(&id(n)).unwrap();
    }

    let old = engine.get(&id(COLD)).unwrap();
    assert_eq!(old.meta().position.group, 1);
    let cached = Arc::downgrade(&old);
    let start = Barrier::new(3);
    let (pinned, start_write) = mpsc::sync_channel(0);
    let (published, next_read) = mpsc::sync_channel(0);
    thread::scope(|scope| {
        let engine = &engine;
        let start = &start;
        scope.spawn(move || {
            start.wait();
            for v in 2..=LAST {
                start_write.recv().unwrap();
                engine.put(id(HOT), ChunkVer(v), &pattern(HOT, v)).unwrap();
                published.send(()).unwrap();
            }
        });
        scope.spawn(move || {
            start.wait();
            for v in 2..=LAST {
                // Hold one reader across every overwrite. Concurrent lookups
                // may see either complete version, but can never go backwards.
                let held = engine.get(&id(HOT)).unwrap();
                assert_eq!(held.meta().version, ChunkVer(v - 1));
                pinned.send(()).unwrap();
                let mut observed = v - 1;
                for _ in 0..8 {
                    let live = engine.get(&id(HOT)).unwrap();
                    let version = live.meta().version.get();
                    assert!((observed..=v).contains(&version));
                    assert_eq!(live.read().unwrap(), pattern(HOT, version));
                    observed = version;
                }
                next_read.recv().unwrap();
                assert_eq!(held.read().unwrap(), pattern(HOT, v - 1));
            }
        });
        scope.spawn(move || {
            start.wait();
            let mut moved = 0;
            for _ in 0..EXTRA {
                moved += engine.compact_once().unwrap();
            }
            // The writer may have moved HOT before the compactor got to it.
            assert!(moved >= EXTRA - 1);
        });
    });

    let live_slots = HOT + 1 - HOLES;
    assert!(!engine.is_current(&id(COLD), &cached));
    assert_eq!(engine.get(&id(COLD)).unwrap().meta().position.group, 0);
    assert_eq!(old.read().unwrap(), pattern(COLD, 1));
    assert_eq!(engine.used_slots(), live_slots + 1);
    assert_eq!(engine.active_groups(), 2);
    let extent_len = || fs::metadata(dir.0.join("extents.bin")).unwrap().len();
    let group_bytes = CHUNKS_PER_GROUP as u64 * u64::from(SLOT_SIZE);
    assert_eq!(extent_len(), 2 * group_bytes);
    drop(old);
    assert_eq!(engine.used_slots(), live_slots);
    assert_eq!(engine.active_groups(), 1);
    let engine = Arc::new(engine);
    let pass = engine.compact_background().unwrap();
    assert_eq!(pass.join().unwrap().unwrap(), 0);
    assert_eq!(extent_len(), group_bytes);
    drop(engine);

    let engine = dir.open(2);
    assert_eq!(engine.used_slots(), live_slots);
    for n in 0..HOLES {
        fails(engine.get(&id(n)), StatusCode::NotFound);
    }
    for n in HOLES..=HOT {
        let chunk = engine.get(&id(n)).unwrap();
        let version = if n == HOT { LAST } else { 1 };
        assert_eq!(chunk.meta().version, ChunkVer(version));
        assert_eq!(chunk.read().unwrap(), pattern(n, version));
    }
}

#[test]
fn read_handle_fences_reopen_and_geometry_changes_are_rejected() {
    let dir = Store::new();
    let engine = dir.open(1);
    let reader = engine.put(id(1), ChunkVer(1), b"keep").unwrap();
    fails(
        engine.put(id(1), ChunkVer(2), &[0; SLOT_SIZE as usize + 1]),
        StatusCode::InvalidArgument,
    );
    drop(engine);
    let try_open = |slot_size, groups| {
        ChunkEngine::open_with_config(&dir.0, EngineConfig { slot_size, groups })
    };
    fails(try_open(SLOT_SIZE, 1), StatusCode::Unavailable);
    assert_eq!(reader.read().unwrap(), b"keep");
    drop(reader);
    fails(try_open(SLOT_SIZE * 2, 1), StatusCode::InvalidArgument);
    fails(try_open(SLOT_SIZE, 2), StatusCode::InvalidArgument);
    let engine = dir.open(1);
    assert_eq!(engine.get(&id(1)).unwrap().read().unwrap(), b"keep");
}

#[test]
fn competing_writers_cannot_both_publish_the_same_version() {
    let dir = Store::new();
    let engine = dir.open(1);
    engine.put(id(1), ChunkVer(1), b"initial").unwrap();
    let start = Barrier::new(2);
    let winner = thread::scope(|scope| {
        let write = |bytes: &'static [u8]| {
            start.wait();
            engine
                .put(id(1), ChunkVer(2), bytes)
                .map(|_| bytes)
                .map_err(|e| e.code())
        };
        let first = scope.spawn(move || write(b"first"));
        let second = scope.spawn(move || write(b"second"));
        match (first.join().unwrap(), second.join().unwrap()) {
            (Ok(data), Err(StatusCode::VersionMismatch))
            | (Err(StatusCode::VersionMismatch), Ok(data)) => data,
            other => panic!("unexpected write outcomes {other:?}"),
        }
    });
    assert_eq!(engine.used_slots(), 1);
    assert_eq!(engine.get(&id(1)).unwrap().read().unwrap(), winner);
    drop(engine);
    let engine = dir.open(1);
    assert_eq!(engine.get(&id(1)).unwrap().read().unwrap(), winner);
}

#[test]
fn parallel_writers_share_syncs_and_every_acknowledged_write_survives_reopen() {
    const THREADS: usize = 12;
    const ROUNDS: u32 = 24;
    let dir = Store::new();
    let engine = dir.open(4);
    // Fill the first group so that writers start above it. Opening holes in
    // it lets compaction move their chunks down while they keep writing.
    let filler = |n: usize| id(1000 + n);
    for n in 0..CHUNKS_PER_GROUP {
        engine.put(filler(n), ChunkVer(1), &[7]).unwrap();
    }
    let start = Barrier::new(THREADS);
    thread::scope(|scope| {
        for t in 0..THREADS {
            let (engine, start) = (&engine, &start);
            scope.spawn(move || {
                start.wait();
                for version in 1..=ROUNDS {
                    let data = pattern(t, version);
                    if version % 3 == 0 {
                        engine.stage(id(t), ChunkVer(version), &data).unwrap();
                        // Pending data must stay invisible to ordinary reads.
                        let old = engine.get(&id(t)).unwrap();
                        assert_eq!(old.meta().version, ChunkVer(version - 1));
                        engine.commit(&id(t), ChunkVer(version)).unwrap();
                    } else {
                        engine.put(id(t), ChunkVer(version), &data).unwrap();
                    }
                    // A returned write is immediately visible to its caller.
                    let chunk = engine.get(&id(t)).unwrap();
                    assert_eq!(chunk.meta().version, ChunkVer(version));
                    assert_eq!(chunk.read().unwrap(), data);
                }
            });
        }
        // Relocation and truncation must respect in-flight allocations.
        scope.spawn(|| {
            for n in 0..CHUNKS_PER_GROUP {
                engine.remove(&filler(n)).unwrap();
                if n % 8 == 0 {
                    engine.compact_once().unwrap();
                }
            }
        });
    });
    assert_eq!(engine.used_slots(), THREADS);
    drop(engine);
    let engine = dir.open(4);
    assert_eq!(engine.used_slots(), THREADS);
    for t in 0..THREADS {
        let chunk = engine.get(&id(t)).unwrap();
        assert_eq!(chunk.meta().version, ChunkVer(ROUNDS));
        assert_eq!(chunk.read().unwrap(), pattern(t, ROUNDS));
    }
}
