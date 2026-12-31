//! Warm, static repair-metadata sweeps. See docs/REPAIR_EXPERIMENT.md.
//! The scan-and-filter control is a local model, independent of upstream 3FS.

use std::collections::BTreeMap;
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::time::{Duration, Instant};

use threefs_chunk::{ChunkEngine, EngineConfig, SyncEntry, SyncPage};
use threefs_core::{ChunkId, ChunkVer, Result};

const PREFIX: &[u8] = &[0xf5];
const ROW_BYTES: usize = 17 + 3; // fixed fields and a three-byte key
const SWEEPS: usize = 100;

// Committed records are ordered. Pending records are in insertion order.
// Both sets come from verified, durable writes outside the timed sections.
#[derive(Default)]
struct Control {
    committed: Vec<SyncEntry>,
    pending: Vec<SyncEntry>,
}

impl Control {
    fn insert(&mut self, engine: &ChunkEngine, n: u16, pending: bool) -> Result<()> {
        let [hi, lo] = n.to_be_bytes();
        let id = ChunkId::new([PREFIX[0], hi, lo]);
        let data = [hi, lo, u8::from(pending)];
        let chunk = if pending {
            engine.stage(id, ChunkVer(2), &data)?
        } else {
            engine.put(id, ChunkVer(1), &data)?
        };
        assert_eq!(chunk.read()?, data);
        let rows = if pending {
            &mut self.pending
        } else {
            &mut self.committed
        };
        rows.push(SyncEntry {
            meta: chunk.meta().clone(),
            pending,
        });
        Ok(())
    }

    fn page(&self, start: Option<&ChunkId>, limit: usize) -> SyncPage {
        // The first limit + 1 committed IDs already bound the next page,
        // because a pending record can add or replace a row but never erase it.
        let from = self
            .committed
            .partition_point(|e| start.is_some_and(|k| &e.meta.id < k));
        let tail = &self.committed[from..];
        let upper = tail.get(limit).map(|e| &e.meta.id);
        let mut rows: Vec<_> = self
            .pending
            .iter()
            .filter(|e| {
                start.is_none_or(|k| &e.meta.id >= k) && upper.is_none_or(|k| &e.meta.id <= k)
            })
            .collect();
        if rows.is_empty() {
            let count = tail.len().min(limit);
            return SyncPage {
                next: upper.cloned(),
                encoded_bytes: ROW_BYTES * count,
                entries: tail[..count].to_vec(),
            };
        }
        rows.extend(tail.iter().take(limit + 1));
        // On equal IDs, retain the pending version.
        rows.sort_unstable_by(|a, b| a.meta.id.cmp(&b.meta.id).then(b.pending.cmp(&a.pending)));
        rows.dedup_by(|a, b| a.meta.id == b.meta.id);
        SyncPage {
            next: rows.get(limit).map(|e| e.meta.id.clone()),
            encoded_bytes: ROW_BYTES * rows.len().min(limit),
            entries: rows.into_iter().take(limit).cloned().collect(),
        }
    }
}

// Validate both implementations against a third, fully materialized overlay.
fn verify(engine: &ChunkEngine, control: &Control, limit: usize) -> Result<usize> {
    let mut all = BTreeMap::new();
    for e in control.committed.iter().chain(&control.pending) {
        all.insert(&e.meta.id, e);
    }
    let expected: Vec<_> = all.into_values().cloned().collect();
    let mut cursor = None;
    for (index, rows) in expected.chunks(limit).enumerate() {
        let page = engine.sync_page(PREFIX, cursor.as_ref(), limit, ROW_BYTES * limit)?;
        assert_eq!(page, control.page(cursor.as_ref(), limit));
        assert_eq!(page.entries, rows);
        assert_eq!(page.encoded_bytes, rows.len() * ROW_BYTES);
        assert_eq!(
            page.next.as_ref(),
            expected.get((index + 1) * limit).map(|e| &e.meta.id)
        );
        cursor = page.next;
    }
    assert!(cursor.is_none());
    Ok(expected.len())
}

fn timed(
    rows: usize,
    limit: usize,
    get: impl Fn(Option<&ChunkId>) -> Result<SyncPage>,
) -> Result<Duration> {
    let mut count = 0;
    let start = Instant::now();
    for _ in 0..SWEEPS {
        let mut cursor = None;
        for _ in 0..rows.div_ceil(limit) {
            let page = black_box(get(cursor.as_ref())?);
            count += page.entries.len();
            cursor = page.next;
        }
        assert!(cursor.is_none());
    }
    let elapsed = start.elapsed();
    assert_eq!(count, SWEEPS * rows);
    Ok(elapsed)
}

fn run(root: &Path) -> Result<()> {
    let engine = ChunkEngine::open_with_config(
        root,
        EngineConfig {
            max_chunk: 4096,
            regions: 21,
        },
    )?;
    let mut control = Control::default();
    for i in 0..1024 {
        control.insert(&engine, i * 4, false)?;
    }
    println!("pending,limit,rows,pages,control_pending_visits,run,sweeps,ordered_ns,control_ns");
    for pending in [0, 128, 1024, 4096] {
        // A fixed odd stride permutes the 4096 IDs. One fourth of pending
        // records shadow committed IDs at every measured checkpoint.
        for i in control.pending.len()..pending {
            control.insert(&engine, ((i * 1597) % 4096) as u16, true)?;
        }
        for limit in [16, 128] {
            let rows = verify(&engine, &control, limit)?;
            assert_eq!(rows, 1024 + pending * 3 / 4);
            let pages = rows.div_ceil(limit);
            let visits = pages * pending;
            let ordered = || {
                timed(rows, limit, |c| {
                    engine.sync_page(PREFIX, c, limit, ROW_BYTES * limit)
                })
            };
            let scan = || timed(rows, limit, |c| Ok(control.page(c, limit)));
            for run in 1..=6 {
                let (a, b) = if run % 2 == 1 {
                    (ordered()?, scan()?)
                } else {
                    let b = scan()?;
                    (ordered()?, b)
                };
                println!(
                    "{pending},{limit},{rows},{pages},{visits},{run},{SWEEPS},{},{}",
                    a.as_nanos(),
                    b.as_nanos()
                );
            }
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts");
    fs::create_dir_all(&artifacts)?;
    let root = artifacts.join(format!("repair-bench-{}", std::process::id()));
    fs::create_dir(&root)?;
    run(&root)?;
    fs::remove_dir_all(&root)?;
    Ok(())
}
