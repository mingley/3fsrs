//! Ordered repair scans. The caller must hold one publication guard over
//! both indexes. Only owned metadata leaves the guard, so repair does not
//! pin extents or hold the guard while waiting on another replica.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use threefs_core::{ChunkId, Result, StatusCode, ThreeFsError};

use crate::{Chunk, ChunkMeta};

/// A pending record shadows the committed record at the same ID. The local
/// position is diagnostic only and has no meaning on a different replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncEntry {
    pub meta: ChunkMeta,
    pub pending: bool,
}

/// Complete coverage of one half-open interval in a single view. Later pages
/// observe fresh views, so concurrent changes behind the cursor need replication.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncPage {
    pub entries: Vec<SyncEntry>,
    /// First unconsumed full ID, inclusive on resume. None ends this prefix.
    /// The last consumed ID, exclusive on resume, for a page in reverse.
    pub next: Option<ChunkId>,
    /// Logical record bytes only. Each row uses u32 ID length, the full ID,
    /// u32 version, u32 data length, u32 CRC32C and one pending byte. A wire
    /// protocol must budget its envelope and cursor separately.
    pub encoded_bytes: usize,
}

pub(crate) fn scan(
    committed: &BTreeMap<ChunkId, Arc<Chunk>>,
    pending: &BTreeMap<ChunkId, Arc<Chunk>>,
    prefix: &[u8],
    start: Option<&ChunkId>,
    max_rows: usize,
    max_bytes: usize,
) -> Result<SyncPage> {
    merge(
        committed,
        pending,
        prefix,
        start,
        max_rows,
        max_bytes,
        |chunk| chunk.meta(),
    )
}

/// The rows of `prefix` before `before`, from the last to the first.
pub(crate) fn scan_back(
    committed: &BTreeMap<ChunkId, Arc<Chunk>>,
    pending: &BTreeMap<ChunkId, Arc<Chunk>>,
    prefix: &[u8],
    before: Option<&ChunkId>,
    max_rows: usize,
    max_bytes: usize,
) -> Result<SyncPage> {
    merge_back(
        committed,
        pending,
        prefix,
        before,
        max_rows,
        max_bytes,
        |chunk| chunk.meta(),
    )
}

// Seek each index once. One lookahead per index suffices even with duplicates
// or a long run of pending-only keys. Project only the metadata that will fit.
fn merge<T>(
    committed: &BTreeMap<ChunkId, T>,
    pending: &BTreeMap<ChunkId, T>,
    prefix: &[u8],
    start: Option<&ChunkId>,
    max_rows: usize,
    max_bytes: usize,
    meta: impl Fn(&T) -> &ChunkMeta,
) -> Result<SyncPage> {
    check_cursor(prefix, start)?;
    let first = ChunkId::new(prefix);
    let lower = start.unwrap_or(&first);
    collect(
        committed.range(lower..),
        pending.range(lower..),
        |a, b| a < b,
        prefix,
        (max_rows, max_bytes),
        meta,
    )
}

fn merge_back<T>(
    committed: &BTreeMap<ChunkId, T>,
    pending: &BTreeMap<ChunkId, T>,
    prefix: &[u8],
    before: Option<&ChunkId>,
    max_rows: usize,
    max_bytes: usize,
    meta: impl Fn(&T) -> &ChunkMeta,
) -> Result<SyncPage> {
    check_cursor(prefix, before)?;
    let first = ChunkId::new(prefix);
    let end = prefix_end(prefix);
    let upper = before.or(end.as_ref());
    let bounds = (
        Bound::Included(&first),
        upper.map_or(Bound::Unbounded, Bound::Excluded),
    );
    let mut page = collect(
        committed.range(bounds).rev(),
        pending.range(bounds).rev(),
        |a, b| a > b,
        prefix,
        (max_rows, max_bytes),
        meta,
    )?;
    // No ID is known to directly precede another, so resume from the end of
    // this page instead of the start of the next.
    if page.next.is_some() {
        page.next = page.entries.last().map(|entry| entry.meta.id.clone());
    }
    Ok(page)
}

fn check_cursor(prefix: &[u8], cursor: Option<&ChunkId>) -> Result<()> {
    if cursor.is_some_and(|id| !id.as_bytes().starts_with(prefix)) {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "cursor outside prefix",
        ));
    }
    Ok(())
}

/// The smallest ID after everything that starts with `prefix`, if any.
fn prefix_end(prefix: &[u8]) -> Option<ChunkId> {
    let last = prefix.iter().rposition(|&byte| byte != u8::MAX)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(ChunkId::new(end))
}

fn collect<'a, T: 'a>(
    committed: impl Iterator<Item = (&'a ChunkId, &'a T)>,
    pending: impl Iterator<Item = (&'a ChunkId, &'a T)>,
    precedes: impl Fn(&ChunkId, &ChunkId) -> bool,
    prefix: &[u8],
    (max_rows, max_bytes): (usize, usize),
    meta: impl Fn(&T) -> &ChunkMeta,
) -> Result<SyncPage> {
    if max_rows == 0 || max_bytes == 0 {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "scan limits must be positive",
        ));
    }
    let mut committed = committed.peekable();
    let mut pending = pending.peekable();
    let mut page = SyncPage::default();
    loop {
        let (id, chunk, staged) = if let Some((id, c)) =
            committed.next_if(|(k, _)| pending.peek().is_none_or(|(p, _)| precedes(k, p)))
        {
            (id, c, false)
        } else if let Some((id, p)) = pending.next() {
            committed.next_if(|(k, _)| *k == id);
            (id, p, true)
        } else {
            break;
        };
        if !id.as_bytes().starts_with(prefix) {
            break;
        }
        let row_bytes = 4 * size_of::<u32>() + id.as_bytes().len() + 1;
        if page.entries.len() == max_rows || row_bytes > max_bytes - page.encoded_bytes {
            if page.entries.is_empty() {
                return Err(ThreeFsError::new(
                    StatusCode::InvalidArgument,
                    "first record exceeds scan byte limit",
                ));
            }
            page.next = Some(id.clone());
            break;
        }
        page.encoded_bytes += row_bytes;
        page.entries.push(SyncEntry {
            meta: meta(chunk).clone(),
            pending: staged,
        });
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Position;
    use threefs_core::ChunkVer;

    fn row(id: &ChunkId, version: u32) -> ChunkMeta {
        ChunkMeta {
            id: id.clone(),
            version: ChunkVer(version),
            position: Position {
                region: 0,
                class: 0,
                slot: 1,
            },
            len: 4096,
            checksum: 0xfeedface,
            base_len: 4096,
            layers: Vec::new(),
        }
    }

    #[test]
    fn exhaustive_overlay_and_resume_against_materialized_model() -> Result<()> {
        // Every key can be absent, committed, pending, or both. Include the
        // prefix itself, an adjacent namespace, and keys with no finite upper
        // prefix successor. Even an empty ID must be distinguishable from EOF.
        let keys: [&[u8]; 5] = [b"", b"\xfe", b"\xff", b"\xff\x00", b"\xff\xff\xff"];
        for mask in 0..1u32 << (2 * keys.len()) {
            let mut committed = BTreeMap::new();
            let mut pending = BTreeMap::new();
            for (i, bytes) in keys.iter().enumerate() {
                let id = ChunkId::new(*bytes);
                if mask & (1 << (2 * i)) != 0 {
                    committed.insert(id.clone(), row(&id, 1));
                }
                if mask & (2 << (2 * i)) != 0 {
                    pending.insert(id.clone(), row(&id, 2));
                }
            }
            let mut model = committed.clone();
            model.extend(pending.clone());
            for prefix in [b"".as_slice(), b"\xfe", b"\xff"] {
                let expected: Vec<_> = model
                    .values()
                    .filter(|m| m.id.as_bytes().starts_with(prefix))
                    .map(|m| SyncEntry {
                        meta: m.clone(),
                        pending: pending.contains_key(&m.id),
                    })
                    .collect();
                for (rows, budget) in [(1, usize::MAX), (3, 38), (usize::MAX, usize::MAX)] {
                    let mut cursor = None;
                    let mut rest = expected.as_slice();
                    loop {
                        let page = merge(
                            &committed,
                            &pending,
                            prefix,
                            cursor.as_ref(),
                            rows,
                            budget,
                            |m| m,
                        )?;
                        let mut count = 0;
                        let mut bytes = 0;
                        for entry in rest.iter().take(rows) {
                            let cost = 17 + entry.meta.id.as_bytes().len();
                            if bytes + cost > budget {
                                break;
                            }
                            bytes += cost;
                            count += 1;
                        }
                        assert_eq!(page.entries, &rest[..count]);
                        assert_eq!(page.encoded_bytes, bytes);
                        rest = &rest[count..];
                        assert_eq!(page.next.as_ref(), rest.first().map(|e| &e.meta.id));
                        cursor = page.next;
                        if cursor.is_none() {
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn reverse_pages_match_the_reversed_model_at_every_cursor() -> Result<()> {
        let keys: [&[u8]; 6] = [b"", b"\x01", b"\x01\xff", b"\x02", b"\xff", b"\xff\xff"];
        for mask in 0..1u32 << (2 * keys.len()) {
            let mut committed = BTreeMap::new();
            let mut pending = BTreeMap::new();
            for (i, bytes) in keys.iter().enumerate() {
                let id = ChunkId::new(*bytes);
                if mask & (1 << (2 * i)) != 0 {
                    committed.insert(id.clone(), row(&id, 1));
                }
                if mask & (2 << (2 * i)) != 0 {
                    pending.insert(id.clone(), row(&id, 2));
                }
            }
            let mut model = committed.clone();
            model.extend(pending.clone());
            for prefix in [b"".as_slice(), b"\x01", b"\x01\xff", b"\xff"] {
                let expected: Vec<_> = model
                    .values()
                    .rev()
                    .filter(|m| m.id.as_bytes().starts_with(prefix))
                    .map(|m| SyncEntry {
                        meta: m.clone(),
                        pending: pending.contains_key(&m.id),
                    })
                    .collect();
                let read = |before: Option<&ChunkId>, rows, budget| {
                    merge_back(&committed, &pending, prefix, before, rows, budget, |m| m)
                };
                // A cursor need not exist. It is exclusive either way.
                for cursor in keys.iter().filter(|key| key.starts_with(prefix)) {
                    let cursor = ChunkId::new(*cursor);
                    let page = read(Some(&cursor), usize::MAX, usize::MAX)?;
                    let rest: Vec<_> = expected
                        .iter()
                        .filter(|entry| entry.meta.id < cursor)
                        .cloned()
                        .collect();
                    assert_eq!(page.entries, rest);
                    assert!(page.next.is_none());
                }
                for (rows, budget) in [(1, usize::MAX), (3, 38), (usize::MAX, usize::MAX)] {
                    let mut cursor = None;
                    let mut rest = expected.as_slice();
                    loop {
                        let page = read(cursor.as_ref(), rows, budget)?;
                        let (now, later) = rest.split_at(page.entries.len());
                        assert_eq!(page.entries, now);
                        let cost = |e: &SyncEntry| 17 + e.meta.id.as_bytes().len();
                        assert_eq!(page.encoded_bytes, now.iter().map(cost).sum::<usize>());
                        assert!(now.len() <= rows && page.encoded_bytes <= budget);
                        let last = now.last().map(|e| e.meta.id.clone());
                        assert_eq!(page.next, last.filter(|_| !later.is_empty()));
                        // Stopping early needs a reason.
                        assert!(later.first().is_none_or(|next| {
                            now.len() == rows || page.encoded_bytes + cost(next) > budget
                        }));
                        rest = later;
                        cursor = page.next;
                        if cursor.is_none() {
                            break;
                        }
                    }
                    assert!(rest.is_empty());
                }
            }
        }
        let empty = BTreeMap::new();
        let outside = ChunkId::new(b"x");
        for (before, rows, budget) in [(Some(&outside), 1, 1), (None, 0, 1), (None, 1, 0)] {
            let page = merge_back(&empty, &empty, b"p", before, rows, budget, |m| m);
            assert_eq!(page.unwrap_err().code(), StatusCode::InvalidArgument);
        }
        Ok(())
    }

    #[test]
    fn pending_only_sweep_projects_each_record_once() -> Result<()> {
        let pending: BTreeMap<_, _> = (0..=u16::MAX)
            .map(|key| {
                let id = ChunkId::new(key.to_be_bytes());
                let value = row(&id, 1);
                (id, value)
            })
            .collect();
        let committed = BTreeMap::new();
        let projected = std::cell::Cell::new(0);
        let mut start = None;
        let mut seen = 0;
        loop {
            let page = merge(
                &committed,
                &pending,
                &[],
                start.as_ref(),
                128,
                19 * 64,
                |m| {
                    projected.set(projected.get() + 1);
                    m
                },
            )?;
            assert_eq!(page.entries.len(), 64);
            for entry in page.entries {
                assert!(entry.pending);
                assert_eq!(entry.meta.id.as_bytes(), (seen as u16).to_be_bytes());
                seen += 1;
            }
            assert_eq!(projected.get(), seen);
            start = page.next;
            if start.is_none() {
                break;
            }
        }
        assert_eq!(seen, pending.len());
        Ok(())
    }

    #[test]
    fn a_cursor_can_move_between_indexes_or_disappear() -> Result<()> {
        let mut committed = BTreeMap::new();
        let mut pending = BTreeMap::new();
        for key in [b"pa", b"pb", b"pc"] {
            let id = ChunkId::new(key.as_slice());
            pending.insert(id.clone(), row(&id, 2));
        }
        let first = merge(&committed, &pending, b"p", None, 1, 19, |m| m)?;
        let cursor = first.next.as_ref().unwrap();
        let value = pending.remove(cursor).unwrap();
        committed.insert(cursor.clone(), value);
        let next = merge(&committed, &pending, b"p", Some(cursor), 1, 19, |m| m)?;
        assert_eq!(&next.entries[0].meta.id, cursor);
        assert!(!next.entries[0].pending);
        committed.clear();
        let after = merge(&committed, &pending, b"p", Some(cursor), 1, 19, |m| m)?;
        assert_eq!(after.entries[0].meta.id.as_bytes(), b"pc");
        assert!(after.next.is_none());
        Ok(())
    }

    #[test]
    fn invalid_parameters_and_unpageable_records_cannot_stall_repair() -> Result<()> {
        let id = ChunkId::new(b"large".as_slice());
        let committed = BTreeMap::new();
        let pending = BTreeMap::from([(id.clone(), row(&id, 1))]);
        for (prefix, rows, bytes) in [(b"x", 1, 22), (b"l", 0, 22), (b"l", 1, 0), (b"l", 1, 21)] {
            let err =
                merge(&committed, &pending, prefix, Some(&id), rows, bytes, |m| m).unwrap_err();
            assert_eq!(err.code(), StatusCode::InvalidArgument);
        }
        let page = merge(&committed, &pending, b"l", Some(&id), 1, 22, |m| m)?;
        assert_eq!(page.encoded_bytes, 22);
        assert_eq!(page.entries.len(), 1);
        assert!(page.next.is_none());
        Ok(())
    }
}
