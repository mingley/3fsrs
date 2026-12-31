//! The storage contract behind KVCache and BlobKV: whole-value replacement
//! guarded by a committed version. Both clients need nothing stronger. No
//! operation spans two keys, so a chain can serve it without transactions.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::stream::{FuturesUnordered, StreamExt};
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};
use threefs_proto::services::FilesystemStats;
use threefs_storage::{MAX_BATCH_READS, MAX_PEEK, MAX_VALUE, ReadRange, validate_read_batch};

/// Bytes read at one committed version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versioned {
    pub version: ChunkVer,
    pub data: Bytes,
}

/// A key found by [`ChunkStore::survey`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Surveyed {
    pub id: ChunkId,
    pub version: ChunkVer,
    /// The first bytes of the value, not checked for damage. `None` if only an
    /// ordinary read can tell, for example because the value is in stripes.
    pub unverified: Option<Bytes>,
}

/// The state a key must be in for an update to apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expect {
    /// Never written, or removed.
    Absent,
    /// Live at exactly this committed version.
    Version(ChunkVer),
}

/// A decided update. Conflict means that it did not and never will apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Applied(ChunkVer),
    Conflict,
}

/// Linearizable single-key operations on replicated chunks.
///
/// An `Err` from `put` or `remove` is ambiguous: the update may already have
/// applied or may still apply. Implementations resolve lost replies through
/// request deduplication where they can. Callers must tolerate the rest.
pub trait ChunkStore: Send + Sync {
    /// Obeys [`validate_read_batch`]. Each key is read at a single version.
    /// `None` means absent. Reading at or past the end yields empty bytes.
    fn read(
        &self,
        chain: ChainId,
        ranges: Vec<ReadRange>,
    ) -> impl Future<Output = Result<Vec<Option<Versioned>>>> + Send;

    /// Replace the entire value, whatever its previous length.
    fn put(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
        expect: Expect,
    ) -> impl Future<Output = Result<Decision>> + Send;

    /// Remove the value if it is live at exactly this version.
    fn remove(
        &self,
        chain: ChainId,
        id: ChunkId,
        version: ChunkVer,
    ) -> impl Future<Output = Result<Decision>> + Send;

    /// Live keys starting with `prefix` and strictly after `after`, in byte
    /// order. Fewer than `limit` results mean that the scan is complete.
    fn list(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<ChunkId>>> + Send;

    /// [`Self::list`] with versions and the first `len` bytes of each value, at
    /// most [`MAX_PEEK`]. Storage reads no more than that of a large value.
    fn survey(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
        len: u32,
    ) -> impl Future<Output = Result<Vec<Surveyed>>> + Send;
}

/// Unguarded updates for file data, where the last writer of a byte wins.
/// Every operation can be repeated safely, so implementations retry freely.
pub trait FileStore: ChunkStore {
    /// Create the chunk if necessary, keep bytes outside the range, and fill
    /// a gap before `offset` with zeros.
    fn write(
        &self,
        chain: ChainId,
        id: ChunkId,
        offset: u32,
        data: Bytes,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Write a chunk of a large file from start to end. The chunk must not
    /// hold more bytes than `data`. An implementation can choose a form that
    /// takes less space, if it is as durable.
    fn write_full(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
    ) -> impl Future<Output = Result<()>> + Send {
        self.write(chain, id, 0, data)
    }

    /// Set the exact length, creating the chunk or adding zeros as needed.
    fn resize(
        &self,
        chain: ChainId,
        id: ChunkId,
        len: u32,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Remove the chunk, whatever its version. Absence is not an error.
    fn discard(&self, chain: ChainId, id: ChunkId) -> impl Future<Output = Result<()>> + Send;

    /// The greatest live key with this prefix, and the length of its value.
    fn last(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
    ) -> impl Future<Output = Result<Option<(ChunkId, u32)>>> + Send;

    /// Capacity and free space of these chains together.
    fn stats(&self, chains: &[ChainId]) -> impl Future<Output = Result<FilesystemStats>> + Send;
}

impl<S: ChunkStore> ChunkStore for Arc<S> {
    fn read(
        &self,
        chain: ChainId,
        ranges: Vec<ReadRange>,
    ) -> impl Future<Output = Result<Vec<Option<Versioned>>>> + Send {
        (**self).read(chain, ranges)
    }

    fn put(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
        expect: Expect,
    ) -> impl Future<Output = Result<Decision>> + Send {
        (**self).put(chain, id, data, expect)
    }

    fn remove(
        &self,
        chain: ChainId,
        id: ChunkId,
        version: ChunkVer,
    ) -> impl Future<Output = Result<Decision>> + Send {
        (**self).remove(chain, id, version)
    }

    fn list(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<ChunkId>>> + Send {
        (**self).list(chain, prefix, after, limit)
    }

    fn survey(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
        len: u32,
    ) -> impl Future<Output = Result<Vec<Surveyed>>> + Send {
        (**self).survey(chain, prefix, after, limit, len)
    }
}

impl<S: FileStore> FileStore for Arc<S> {
    fn write(
        &self,
        chain: ChainId,
        id: ChunkId,
        offset: u32,
        data: Bytes,
    ) -> impl Future<Output = Result<()>> + Send {
        (**self).write(chain, id, offset, data)
    }

    fn write_full(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
    ) -> impl Future<Output = Result<()>> + Send {
        (**self).write_full(chain, id, data)
    }

    fn resize(
        &self,
        chain: ChainId,
        id: ChunkId,
        len: u32,
    ) -> impl Future<Output = Result<()>> + Send {
        (**self).resize(chain, id, len)
    }

    fn discard(&self, chain: ChainId, id: ChunkId) -> impl Future<Output = Result<()>> + Send {
        (**self).discard(chain, id)
    }

    fn last(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
    ) -> impl Future<Output = Result<Option<(ChunkId, u32)>>> + Send {
        (**self).last(chain, prefix)
    }

    fn stats(&self, chains: &[ChainId]) -> impl Future<Output = Result<FilesystemStats>> + Send {
        (**self).stats(chains)
    }
}

/// One read addressed to a chain.
#[derive(Debug, Clone)]
pub(crate) struct Fetch {
    pub chain: ChainId,
    pub range: ReadRange,
}

/// Erased, so that callers' futures stay `Send` for every borrow lifetime.
pub(crate) type Task<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

async fn tagged<T>((index, task): (usize, Task<'_, T>)) -> (usize, T) {
    (index, task.await)
}

/// Await every task, at most `limit` at a time, keeping the input order.
pub(crate) async fn join_all<T: Send>(limit: usize, tasks: Vec<Task<'_, T>>) -> Vec<T> {
    let mut done = Vec::with_capacity(tasks.len());
    let mut waiting = tasks.into_iter().enumerate();
    let mut running: FuturesUnordered<_> =
        waiting.by_ref().take(limit.max(1)).map(tagged).collect();
    while let Some(result) = running.next().await {
        done.push(result);
        if let Some(next) = waiting.next() {
            running.push(tagged(next));
        }
    }
    done.sort_unstable_by_key(|(index, _)| *index);
    done.into_iter().map(|(_, output)| output).collect()
}

/// Split reads into as few calls per chain as the batch limits permit and run
/// them concurrently. A failed call fails only the reads that it carried.
pub(crate) async fn fetch<S: ChunkStore>(
    store: &S,
    limit: usize,
    reads: &[Fetch],
) -> Vec<Result<Option<Versioned>>> {
    let mut open: BTreeMap<ChainId, (Vec<usize>, usize)> = BTreeMap::new();
    let mut batches: Vec<(ChainId, Vec<usize>)> = Vec::new();
    for (index, read) in reads.iter().enumerate() {
        let len = read.range.len as usize;
        let (batch, bytes) = open.entry(read.chain).or_default();
        if !batch.is_empty() && (batch.len() == MAX_BATCH_READS || *bytes + len > MAX_VALUE) {
            batches.push((read.chain, std::mem::take(batch)));
            *bytes = 0;
        }
        batch.push(index);
        *bytes += len;
    }
    batches.extend(open.into_iter().map(|(chain, (batch, _))| (chain, batch)));

    let mut calls: Vec<Task<'_, _>> = Vec::with_capacity(batches.len());
    for (chain, batch) in &batches {
        let ranges = batch.iter().map(|&i| reads[i].range.clone()).collect();
        calls.push(Box::pin(store.read(*chain, ranges)));
    }
    let answers = join_all(limit, calls).await;
    let mut out: Vec<Option<Result<Option<Versioned>>>> = vec![None; reads.len()];
    for ((_, batch), answer) in batches.into_iter().zip(answers) {
        let answer = answer.and_then(|parts| {
            if parts.len() == batch.len() {
                Ok(parts)
            } else {
                Err(ThreeFsError::new(
                    StatusCode::Internal,
                    "wrong number of read results",
                ))
            }
        });
        match answer {
            Ok(parts) => {
                for (index, part) in batch.into_iter().zip(parts) {
                    out[index] = Some(Ok(part));
                }
            }
            Err(error) => {
                for index in batch {
                    out[index] = Some(Err(error.clone()));
                }
            }
        }
    }
    out.into_iter()
        .map(|slot| slot.expect("every read belongs to one batch"))
        .collect()
}

#[derive(Default)]
struct Slot {
    version: u32,
    data: Option<Bytes>,
}

/// A volatile, single-process store with the same visibility rules as a
/// chain. For tests and local development. It provides no durability.
#[derive(Default)]
pub struct MemoryStore(Mutex<BTreeMap<(ChainId, ChunkId), Slot>>);

impl MemoryStore {
    /// Number of live keys, across all chains.
    pub fn len(&self) -> usize {
        let map = self.0.lock().unwrap();
        map.values().filter(|slot| slot.data.is_some()).count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn update(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Option<Bytes>,
        expect: Expect,
    ) -> Result<Decision> {
        check_end(data.as_ref().map_or(0, Bytes::len))?;
        let mut map = self.0.lock().unwrap();
        let slot = map.entry((chain, id)).or_default();
        let current = slot.data.as_ref().map(|_| ChunkVer(slot.version));
        let holds = match expect {
            Expect::Absent => current.is_none(),
            Expect::Version(version) => current == Some(version),
        };
        if !holds {
            return Ok(Decision::Conflict);
        }
        slot.version += 1;
        slot.data = data;
        Ok(Decision::Applied(ChunkVer(slot.version)))
    }
}

impl ChunkStore for MemoryStore {
    async fn read(&self, chain: ChainId, ranges: Vec<ReadRange>) -> Result<Vec<Option<Versioned>>> {
        validate_read_batch(&ranges)?;
        let map = self.0.lock().unwrap();
        Ok(ranges
            .into_iter()
            .map(|range| {
                let slot = map.get(&(chain, range.id))?;
                let data = slot.data.as_ref()?;
                let start = (range.offset as usize).min(data.len());
                let end = (start + range.len as usize).min(data.len());
                Some(Versioned {
                    version: ChunkVer(slot.version),
                    data: data.slice(start..end),
                })
            })
            .collect())
    }

    async fn put(
        &self,
        chain: ChainId,
        id: ChunkId,
        data: Bytes,
        expect: Expect,
    ) -> Result<Decision> {
        self.update(chain, id, Some(data), expect)
    }

    async fn remove(&self, chain: ChainId, id: ChunkId, version: ChunkVer) -> Result<Decision> {
        self.update(chain, id, None, Expect::Version(version))
    }

    async fn list(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Vec<ChunkId>> {
        let map = self.0.lock().unwrap();
        let start = after
            .clone()
            .unwrap_or_else(|| ChunkId::new(prefix.clone()));
        Ok(map
            .range((chain, start)..)
            .take_while(|((at, id), _)| *at == chain && id.as_bytes().starts_with(&prefix))
            .filter(|((_, id), slot)| slot.data.is_some() && Some(id) != after.as_ref())
            .take(limit)
            .map(|((_, id), _)| id.clone())
            .collect())
    }

    async fn survey(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
        len: u32,
    ) -> Result<Vec<Surveyed>> {
        check_peek(len)?;
        let ids = self.list(chain, prefix, after, limit).await?;
        let map = self.0.lock().unwrap();
        let rows = ids.into_iter().filter_map(|id| {
            let slot = map.get(&(chain, id.clone()))?;
            let data = slot.data.as_ref()?;
            Some(Surveyed {
                id,
                version: ChunkVer(slot.version),
                unverified: Some(data.slice(..data.len().min(len as usize))),
            })
        });
        Ok(rows.collect())
    }
}

impl MemoryStore {
    fn edit(&self, chain: ChainId, id: ChunkId, edit: impl FnOnce(&mut Vec<u8>)) -> Result<()> {
        let mut map = self.0.lock().unwrap();
        let slot = map.entry((chain, id)).or_default();
        let mut data = slot.data.take().unwrap_or_default().to_vec();
        edit(&mut data);
        slot.version += 1;
        slot.data = Some(data.into());
        Ok(())
    }
}

fn check_peek(len: u32) -> Result<()> {
    if len > MAX_PEEK {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "a survey cannot return that much of a value",
        ));
    }
    Ok(())
}

fn check_end(end: usize) -> Result<()> {
    if end > MAX_VALUE {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "value exceeds chunk limit",
        ));
    }
    Ok(())
}

impl FileStore for MemoryStore {
    async fn write(&self, chain: ChainId, id: ChunkId, offset: u32, data: Bytes) -> Result<()> {
        let start = offset as usize;
        let end = start + data.len();
        check_end(end)?;
        self.edit(chain, id, |value| {
            value.resize(value.len().max(end), 0);
            value[start..end].copy_from_slice(&data);
        })
    }

    async fn resize(&self, chain: ChainId, id: ChunkId, len: u32) -> Result<()> {
        check_end(len as usize)?;
        self.edit(chain, id, |value| value.resize(len as usize, 0))
    }

    async fn discard(&self, chain: ChainId, id: ChunkId) -> Result<()> {
        if let Some(slot) = self.0.lock().unwrap().get_mut(&(chain, id))
            && slot.data.take().is_some()
        {
            slot.version += 1;
        }
        Ok(())
    }

    async fn last(&self, chain: ChainId, prefix: Vec<u8>) -> Result<Option<(ChunkId, u32)>> {
        let map = self.0.lock().unwrap();
        Ok(map
            .range((chain, ChunkId::new(prefix.clone()))..)
            .take_while(|((at, id), _)| *at == chain && id.as_bytes().starts_with(&prefix))
            .filter_map(|((_, id), slot)| Some((id.clone(), slot.data.as_ref()?.len() as u32)))
            .last())
    }

    /// The capacity is nominal. Memory is the actual limit.
    async fn stats(&self, _: &[ChainId]) -> Result<FilesystemStats> {
        const CAPACITY: u64 = 1 << 40;
        let map = self.0.lock().unwrap();
        let used: usize = map
            .values()
            .flat_map(|slot| &slot.data)
            .map(Bytes::len)
            .sum();
        Ok(FilesystemStats {
            capacity_bytes: CAPACITY,
            free_bytes: CAPACITY.saturating_sub(used as u64),
        })
    }
}
