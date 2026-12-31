//! Folds the log into its final entries before touching the allocator.
//!
//! A compacted log is captured in pages while writes continue, so an entry
//! can appear before the record that frees its slot. Slots must therefore be
//! unique in the final state only. This also skips the allocator and the
//! ordered indexes for every entry that a later record replaces.

use std::collections::HashMap;
use std::sync::Arc;

use threefs_core::{ChunkId, ChunkVer, Result};

use crate::chunk::Chunk;
use crate::wal::{self, Record};
use crate::{ChunkMeta, EngineConfig, Index, Position, Storage, corrupt};

#[derive(Clone, Copy)]
struct Extent {
    version: ChunkVer,
    position: Position,
    len: u32,
    checksum: u32,
}

#[derive(Default)]
struct Entry {
    committed: Option<Extent>,
    pending: Option<Extent>,
}

pub(crate) struct Recovery {
    config: EngineConfig,
    entries: HashMap<ChunkId, Entry>,
}

impl Recovery {
    pub(crate) fn new(config: EngineConfig) -> Self {
        Self {
            config,
            entries: HashMap::new(),
        }
    }

    /// Accept only what the engine could have logged for this key.
    pub(crate) fn replay(&mut self, record: Record) -> Result<()> {
        let staged = matches!(record, Record::Stage(_));
        let moved = matches!(record, Record::Move(_));
        match record {
            Record::Put(m) | Record::Stage(m) | Record::Move(m) => {
                if m.len > self.config.max_chunk
                    || m.position.class >= self.config.classes()
                    || m.len > self.config.slot_size(m.position.class)
                {
                    return Err(corrupt("invalid persisted chunk metadata"));
                }
                let new = Extent {
                    version: m.version,
                    position: m.position,
                    len: m.len,
                    checksum: m.checksum,
                };
                let entry = self.entries.entry(m.id).or_default();
                if entry.pending.is_some() {
                    return Err(corrupt("write over a pending update"));
                }
                let valid = match entry.committed {
                    Some(old) if moved => {
                        (new.version, new.len, new.checksum) == (old.version, old.len, old.checksum)
                    }
                    Some(old) => new.version > old.version,
                    None => !moved,
                };
                if !valid {
                    return Err(corrupt("record does not follow the previous version"));
                }
                if staged {
                    entry.pending = Some(new);
                } else {
                    entry.committed = Some(new);
                }
            }
            Record::Commit(id) => {
                let entry = self.entries.get_mut(&id);
                let entry = entry.ok_or_else(|| corrupt("commit without a stage"))?;
                let staged = entry.pending.take();
                entry.committed = Some(staged.ok_or_else(|| corrupt("commit without a stage"))?);
            }
            Record::Discard(id) => {
                let entry = self.entries.get_mut(&id);
                let entry = entry.ok_or_else(|| corrupt("discard without a stage"))?;
                if entry.pending.take().is_none() {
                    return Err(corrupt("discard without a stage"));
                }
                if entry.committed.is_none() {
                    self.entries.remove(&id);
                }
            }
            Record::Remove(id) => match self.entries.remove(&id) {
                Some(Entry {
                    committed: Some(_),
                    pending: None,
                }) => {}
                _ => return Err(corrupt("removal of a missing or pending chunk")),
            },
        }
        Ok(())
    }

    /// Reserve every surviving slot. Extents that overlap are an error.
    pub(crate) fn finish(self, storage: &Storage) -> Result<Index> {
        let mut entries: Vec<_> = self.entries.into_iter().collect();
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut committed = Vec::with_capacity(entries.len());
        let mut pending = Vec::new();
        let mut locations = Vec::with_capacity(entries.len());
        let mut live_bytes = 0;
        for (id, entry) in entries {
            let mut restore = |extent: Extent| -> Result<Arc<Chunk>> {
                let lease = storage.allocator.reserve(extent.position, extent.len)?;
                locations.push((extent.position, id.clone()));
                live_bytes += wal::entry_size(&id);
                let meta = ChunkMeta {
                    id: id.clone(),
                    version: extent.version,
                    position: extent.position,
                    len: extent.len,
                    checksum: extent.checksum,
                };
                Ok(storage.chunk(meta, lease, false))
            };
            let old = entry.committed.map(&mut restore).transpose()?;
            let new = entry.pending.map(&mut restore).transpose()?;
            if let Some(chunk) = old {
                committed.push((id.clone(), chunk));
            }
            if let Some(chunk) = new {
                pending.push((id, chunk));
            }
        }
        Ok(Index {
            // Collecting sorts, then builds each tree in bulk.
            committed: committed.into_iter().collect(),
            pending: pending.into_iter().collect(),
            locations: locations.into_iter().collect(),
            live_bytes,
            applied: 0,
            deferred: Default::default(),
        })
    }
}
