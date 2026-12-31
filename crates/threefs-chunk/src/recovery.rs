//! Folds the log into its final entries before touching the allocator.
//!
//! A compacted log is captured in pages while writes continue, so an entry
//! can appear before the record that frees its slot. Slots must therefore be
//! unique in the final state only. This also skips the allocator and the
//! ordered indexes for every entry that a later record replaces.

use std::collections::HashMap;
use std::sync::Arc;

use threefs_core::{ChunkId, Result};

use crate::chunk::Chunk;
use crate::wal::{self, Record};
use crate::{ChunkMeta, EngineConfig, Index, Position, Storage, corrupt};

#[derive(Default)]
struct Entry {
    committed: Option<ChunkMeta>,
    pending: Option<ChunkMeta>,
}

/// Whether a slot can exist and hold so many bytes.
fn fits(config: EngineConfig, at: Position, len: u32) -> bool {
    at.class < config.classes() && len <= config.slot_size(at.class)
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
                if !self.is_valid(&m) {
                    return Err(corrupt("invalid persisted chunk metadata"));
                }
                let new = m;
                let entry = self.entries.entry(new.id.clone()).or_default();
                if entry.pending.is_some() {
                    return Err(corrupt("write over a pending update"));
                }
                let valid = match &entry.committed {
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
            Record::Patch(patch) => {
                let entry = self.entries.get_mut(&patch.id);
                let entry = entry.ok_or_else(|| corrupt("patch of a missing chunk"))?;
                let old = entry.committed.as_ref();
                let old = old.filter(|old| {
                    entry.pending.is_none()
                        && old.version == patch.base
                        && old.version < patch.version
                        && old.layers.len() < wal::MAX_LAYERS
                        && patch.layer.extend(old.len) == Some(patch.len)
                });
                let old = old.ok_or_else(|| corrupt("patch does not follow its base"))?;
                let new = ChunkMeta {
                    id: patch.id,
                    version: patch.version,
                    position: old.position,
                    len: patch.len,
                    checksum: patch.checksum,
                    base_len: old.base_len,
                    layers: old.layers.iter().copied().chain([patch.layer]).collect(),
                };
                if patch.pending {
                    entry.pending = Some(new);
                } else {
                    entry.committed = Some(new);
                }
                // Its layers were checked one by one, all but this.
                let at = patch.layer.position;
                if !fits(self.config, at, patch.layer.size()) || patch.len > self.config.max_chunk {
                    return Err(corrupt("invalid persisted patch"));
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

    fn is_valid(&self, meta: &ChunkMeta) -> bool {
        let mut layers = meta.layers.iter();
        let len = layers.try_fold(meta.base_len, |len, layer| layer.extend(len));
        len == Some(meta.len)
            && meta.len <= self.config.max_chunk
            && meta.layers.len() <= wal::MAX_LAYERS
            && meta.extents().all(|(at, len)| fits(self.config, at, len))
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
            let mut restore = |meta: ChunkMeta, below: Option<&Chunk>| -> Result<Arc<Chunk>> {
                live_bytes += wal::entry_size(&meta);
                let mut slots = Vec::with_capacity(1 + meta.layers.len());
                // A pending patch lies on the extents of the committed version.
                if let Some(below) = below.filter(|b| b.meta.position == meta.position) {
                    let (old, new) = (&below.meta, &meta);
                    if old.base_len != new.base_len
                        || new.layers.len() != old.layers.len() + 1
                        || !new.layers.starts_with(&old.layers)
                    {
                        return Err(corrupt("versions overlap"));
                    }
                    slots.push(below.base.clone());
                    slots.extend(below.upper.iter().cloned());
                }
                for (at, len) in meta.extents().skip(slots.len()) {
                    slots.push(storage.slot(storage.allocator.reserve(at, len)?));
                    locations.push((at, id.clone()));
                }
                let upper = slots.split_off(1);
                let base = slots.pop().expect("a base for every chunk");
                Ok(storage.chunk(meta, base, upper, false))
            };
            let old = entry.committed.map(|m| restore(m, None)).transpose()?;
            let new = entry.pending.map(|m| restore(m, old.as_deref()));
            let new = new.transpose()?;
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
