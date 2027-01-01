//! A key-value store that packs values into large immutable chunks.
//!
//! Each key has one small record on a *key chain*. The record holds either
//! the value itself or its location in a packed chunk on a *chunk chain*.
//! Updating the record is the only commit point. Writers settle conflicts by
//! timestamp: the newest wins, and an equal timestamp keeps what is there.
//!
//! A put writes its chunks first and then its records. No intent is logged.
//! An interrupted put leaves a chunk that no record refers to. Maintenance
//! recognizes such a chunk from the directory inside it and from the age in
//! its name. See [`maintain`](BlobKvClient::maintain) for why that is safe.

mod layout;
mod maintain;
mod stream;

pub use layout::{MAX_INLINE, MAX_USER_KEY, MAX_USER_VALUE, MIN_CHUNK};
pub use maintain::{MaintainOptions, Maintained, Purged};
pub use stream::{ValueReader, ValueWriter};

use std::collections::HashMap;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use threefs_core::{
    ChainId, ChunkId, ChunkVer, ClientId, Result, StatusCode, ThreeFsError, crc32c,
};
use threefs_storage::{MAX_VALUE, ReadRange};

use crate::codec::{Attrs, corrupt, invalid};
use crate::placement::{hash64, place};
use crate::stamp::{Stamp, Stamper, Started, WallClock, system_clock};
use crate::store::{ChunkStore, Decision, Expect, Fetch, Task, Versioned, fetch, join_all};
use layout::{Body, Entry, Location, Packer, Record};

const ATTEMPTS: usize = 16;

#[derive(Clone)]
pub struct BlobKvConfig {
    /// Isolates the keys of one table. Never reuse it for another purpose.
    pub table: [u8; 16],
    /// Placement of records. Never change it, because the record of an
    /// existing key would no longer be found, and maintenance would take its
    /// data for garbage. In a cluster, use the first version of a chain table,
    /// see [`ChainTables::history`](crate::fs::ChainTables::history).
    pub key_chains: Vec<ChainId>,
    /// Placement of new chunks. May change freely, but maintenance has to
    /// visit every chain that ever held data.
    pub chunk_chains: Vec<ChainId>,
    pub chunk_size: usize,
    /// Values up to this length live in their record.
    pub inline_max: usize,
    pub max_key: usize,
    pub max_value: usize,
    /// Storage calls in flight for one client call.
    pub concurrency: usize,
    /// Chunks in flight for one [`ValueWriter`] or [`ValueReader`]. Each
    /// takes up to this many times `chunk_size` of memory.
    pub stream_chunks: usize,
    /// Age at which an unreferenced chunk counts as abandoned. A put that
    /// takes longer than half of this fails instead of publishing. Must
    /// exceed the worst clock skew and storage timeout combined.
    pub write_grace: Duration,
    pub clock: WallClock,
}

impl BlobKvConfig {
    pub fn new(table: [u8; 16], key_chains: Vec<ChainId>, chunk_chains: Vec<ChainId>) -> Self {
        Self {
            table,
            key_chains,
            chunk_chains,
            chunk_size: MAX_VALUE,
            inline_max: 4096,
            max_key: 128,
            max_value: MAX_USER_VALUE,
            concurrency: 64,
            stream_chunks: 16,
            write_grace: Duration::from_secs(600),
            clock: system_clock(),
        }
    }

    fn validate(&self) -> Result<()> {
        let valid = !self.key_chains.is_empty()
            && !self.chunk_chains.is_empty()
            && (MIN_CHUNK..=MAX_VALUE).contains(&self.chunk_size)
            && self.inline_max <= MAX_INLINE
            && self.max_key <= MAX_USER_KEY
            && self.max_value <= MAX_USER_VALUE
            && self.concurrency > 0
            && self.stream_chunks > 0
            && !self.write_grace.is_zero();
        if valid {
            Ok(())
        } else {
            Err(invalid("invalid BlobKV table configuration"))
        }
    }
}

#[derive(Debug, Clone)]
pub struct PutValue {
    pub key: Bytes,
    pub data: Bytes,
    pub attrs: Attrs,
}

impl PutValue {
    pub fn new(key: impl Into<Bytes>, data: impl Into<Bytes>) -> Self {
        Self {
            key: key.into(),
            data: data.into(),
            attrs: Attrs::new(),
        }
    }
}

/// How one key settled. Only `Written` changed anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    Written {
        /// Whether a live value was replaced or deleted.
        replaced: bool,
    },
    /// The write required an absent key, but a live value was present.
    Exists,
    /// A value with an equal or newer timestamp was kept.
    NewerValue,
    /// The key was deleted at an equal or newer timestamp and stays deleted.
    NewerTombstone,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueMeta {
    pub timestamp: u64,
    pub len: u64,
    pub crc32c: u32,
    pub attrs: Attrs,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Value {
    pub meta: ValueMeta,
    pub data: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyPage {
    pub keys: Vec<(Bytes, ValueMeta)>,
    /// Pass back to continue. `None` once the chain is exhausted.
    pub next: Option<ChunkId>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Policy {
    PutIfAbsent,
    Put,
    Delete,
}

struct Current {
    version: ChunkVer,
    record: Record,
}

impl Current {
    fn is_live(&self) -> bool {
        self.record.body != Body::Tombstone
    }
}

/// A sealed chunk and the caller's index for each of its entries.
struct Packed {
    stamp: Stamp,
    chain: ChainId,
    bytes: Bytes,
    entries: Vec<(usize, Entry)>,
}

pub struct BlobKvClient<S> {
    store: S,
    config: BlobKvConfig,
    stamps: Stamper,
}

fn contended() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "key is changing too quickly")
}

fn is_ambiguous(error: &ThreeFsError) -> bool {
    matches!(error.code(), StatusCode::TimedOut | StatusCode::Unavailable)
}

fn describe(record: &Record) -> ValueMeta {
    ValueMeta {
        timestamp: record.timestamp,
        len: record.len,
        crc32c: record.crc32c,
        attrs: record.attrs.clone(),
    }
}

impl<S: ChunkStore> BlobKvClient<S> {
    /// `client` must be unique among concurrently running clients.
    pub fn new(store: S, client: ClientId, config: BlobKvConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            store,
            stamps: Stamper::new(client, config.clock.clone()),
            config,
        })
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    pub fn config(&self) -> &BlobKvConfig {
        &self.config
    }

    fn key_chain(&self, key: &[u8]) -> ChainId {
        place(&self.config.key_chains, &self.config.table, key)
    }

    /// Fetch records by a typical length first, so that many share one call.
    async fn read_records(&self, ids: Vec<(ChainId, ChunkId)>) -> Vec<Result<Option<Current>>> {
        const TYPICAL: usize = 512;
        let hint = self.config.inline_max + TYPICAL;
        let mut reads = Vec::with_capacity(ids.len());
        for (chain, id) in ids {
            let range = ReadRange {
                id,
                offset: 0,
                len: hint as u32,
            };
            reads.push(Fetch { chain, range });
        }
        let mut answers = fetch(&self.store, self.config.concurrency, &reads).await;
        // A full answer may have been cut. Records can also exceed the limits
        // of this configuration if they were written under another one.
        let mut long = Vec::new();
        for (index, answer) in answers.iter().enumerate() {
            if matches!(answer, Ok(Some(found)) if found.data.len() >= hint) {
                reads[index].range.len = layout::MAX_RECORD as u32;
                long.push(index);
            }
        }
        if !long.is_empty() {
            let retry: Vec<_> = long.iter().map(|&index| reads[index].clone()).collect();
            let found = fetch(&self.store, self.config.concurrency, &retry).await;
            for (index, answer) in long.into_iter().zip(found) {
                answers[index] = answer;
            }
        }
        answers
            .into_iter()
            .map(|answer| {
                let Some(Versioned { version, data }) = answer? else {
                    return Ok(None);
                };
                let record = layout::decode_record(&data)?;
                Ok(Some(Current { version, record }))
            })
            .collect()
    }

    async fn records(&self, keys: &[&[u8]]) -> Vec<Result<Option<Current>>> {
        let ids = keys
            .iter()
            .map(|key| {
                let id = layout::record_id(&self.config.table, key);
                (self.key_chain(key), id)
            })
            .collect();
        self.read_records(ids).await
    }

    async fn record(&self, key: &[u8]) -> Result<Option<Current>> {
        self.records(&[key]).await.remove(0)
    }

    /// Store values at one new timestamp from this client's clock.
    /// See [`Self::put_at`].
    pub async fn put(&self, values: &[PutValue], overwrite: bool) -> Vec<Result<Settled>> {
        self.put_at(values, overwrite, self.stamps.next().micros())
            .await
    }

    /// Results follow the input order. Keys are independent of each other. If
    /// a key repeats, only its last value is written, and every occurrence
    /// reports that outcome. Without `overwrite`, a live value rejects the
    /// put, while an older deletion does not.
    pub async fn put_at(
        &self,
        values: &[PutValue],
        overwrite: bool,
        timestamp: u64,
    ) -> Vec<Result<Settled>> {
        let started = self.stamps.start();
        let policy = if overwrite {
            Policy::Put
        } else {
            Policy::PutIfAbsent
        };
        let last: HashMap<&Bytes, usize> = values
            .iter()
            .enumerate()
            .map(|(index, value)| (&value.key, index))
            .collect();
        let mut plan = Vec::with_capacity(last.len());
        let mut results: Vec<Option<Result<Settled>>> = vec![None; values.len()];
        for (index, value) in values.iter().enumerate() {
            if last[&value.key] != index {
                continue;
            }
            match self.check_value(value) {
                Ok(()) => plan.push(index),
                Err(error) => results[index] = Some(Err(error)),
            }
        }

        let chunks = self.pack(values, &plan);
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(chunks.len());
        for chunk in &chunks {
            tasks.push(Box::pin(self.store_chunk(chunk)));
        }
        let stored = join_all(self.config.concurrency, tasks).await;
        let mut locations: HashMap<usize, Vec<Location>> = HashMap::new();
        for (chunk, outcome) in chunks.iter().zip(stored) {
            for (index, entry) in &chunk.entries {
                if let Err(error) = &outcome {
                    results[*index] = Some(Err(error.clone()));
                }
                // Parts of one value are packed in order.
                locations.entry(*index).or_default().push(Location {
                    chunk: chunk.stamp,
                    chain: chunk.chain,
                    offset: entry.offset,
                    len: entry.len,
                });
            }
        }
        drop(chunks);

        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(plan.len());
        for index in plan {
            if results[index].is_some() {
                continue;
            }
            let value = &values[index];
            let record = Record {
                timestamp,
                revision: self.stamps.next(),
                len: value.data.len() as u64,
                crc32c: crc32c(&value.data),
                attrs: value.attrs.clone(),
                body: locations
                    .remove(&index)
                    .map_or_else(|| Body::Inline(value.data.clone()), Body::Packed),
            };
            tasks.push(Box::pin(async move {
                let outcome = self.settle(&value.key, record, policy, started).await;
                (index, outcome)
            }));
        }
        for (index, outcome) in join_all(self.config.concurrency, tasks).await {
            results[index] = Some(outcome);
        }
        values
            .iter()
            .map(|value| results[last[&value.key]].clone().expect("settled key"))
            .collect()
    }

    fn check_value(&self, value: &PutValue) -> Result<()> {
        layout::check_key(&value.key, self.config.max_key)?;
        if value.data.len() > self.config.max_value {
            return Err(invalid("value exceeds the table limit"));
        }
        crate::codec::check_attrs(&value.attrs)
    }

    /// Keep the batch order, so that values written together are also likely
    /// to be read by one contiguous range.
    fn pack(&self, values: &[PutValue], plan: &[usize]) -> Vec<Packed> {
        let size = self.config.chunk_size;
        let mut chunks = Vec::new();
        let mut packer = Packer::default();
        let mut owners = Vec::new();
        for &index in plan {
            let PutValue { key, data, .. } = &values[index];
            if data.len() <= self.config.inline_max {
                continue;
            }
            let room = layout::part_capacity(size, key.len());
            let parts = data.len().div_ceil(room);
            for part in 0..parts {
                let data = data.slice(part * room..data.len().min((part + 1) * room));
                if !packer.fits(size, key, data.len()) {
                    chunks.push(self.seal(&mut packer, &mut owners));
                }
                packer.push(key.clone(), data, part as u16, parts as u16);
                owners.push(index);
            }
        }
        if !packer.is_empty() {
            chunks.push(self.seal(&mut packer, &mut owners));
        }
        chunks
    }

    fn seal(&self, packer: &mut Packer, owners: &mut Vec<usize>) -> Packed {
        let (bytes, entries) = std::mem::take(packer).seal();
        let stamp = self.stamps.next();
        let chains = &self.config.chunk_chains;
        Packed {
            stamp,
            chain: chains[(hash64(4, &[&stamp.0]) % chains.len() as u64) as usize],
            bytes,
            entries: std::mem::take(owners).into_iter().zip(entries).collect(),
        }
    }

    /// The version of the new chunk, unless the reply that had it was lost.
    async fn store_chunk(&self, chunk: &Packed) -> Result<Option<ChunkVer>> {
        let mut uncertain = None;
        for _ in 0..ATTEMPTS {
            let id = layout::chunk_id(&self.config.table, chunk.stamp);
            let put = self
                .store
                .put(chunk.chain, id, chunk.bytes.clone(), Expect::Absent);
            match put.await {
                Ok(Decision::Applied(version)) => return Ok(Some(version)),
                // Only a lost reply explains finding our own unique name.
                Ok(Decision::Conflict) if uncertain.is_some() => return Ok(None),
                Ok(Decision::Conflict) => {
                    return Err(ThreeFsError::new(
                        StatusCode::AlreadyExists,
                        "stamp reused, check the client ID and clock",
                    ));
                }
                Err(error) if is_ambiguous(&error) => uncertain = Some(error),
                Err(error) => return Err(error),
            }
        }
        Err(uncertain.unwrap_or_else(contended))
    }

    /// Install a record unless a newer one is present. Every attempt is bound
    /// to the state it examined, so a delayed duplicate cannot apply later.
    async fn settle(
        &self,
        key: &[u8],
        record: Record,
        policy: Policy,
        started: Started,
    ) -> Result<Settled> {
        let chain = self.key_chain(key);
        let bytes = layout::encode_record(&record)?;
        // Guess that a put creates the key. A delete normally finds a value.
        let mut current = if policy == Policy::Delete {
            self.record(key).await?
        } else {
            None
        };
        let mut uncertain = None;
        // What our uncertain attempts would have replaced.
        let mut replaced = false;
        for _ in 0..ATTEMPTS {
            if let Some(current) = &current {
                if current.record.revision == record.revision {
                    return Ok(Settled::Written { replaced });
                }
                if policy == Policy::PutIfAbsent && current.is_live() {
                    return Ok(Settled::Exists);
                }
                if current.record.timestamp >= record.timestamp {
                    return Ok(if current.is_live() {
                        Settled::NewerValue
                    } else {
                        Settled::NewerTombstone
                    });
                }
            }
            if self.stamps.is_late(started, self.config.write_grace) {
                return Err(ThreeFsError::new(
                    StatusCode::TimedOut,
                    "chunks may expire before the value is published",
                ));
            }
            replaced = current.as_ref().is_some_and(Current::is_live);
            let expect = current
                .as_ref()
                .map_or(Expect::Absent, |current| Expect::Version(current.version));
            let id = layout::record_id(&self.config.table, key);
            match self.store.put(chain, id, bytes.clone(), expect).await {
                Ok(Decision::Applied(_)) => return Ok(Settled::Written { replaced }),
                Ok(Decision::Conflict) => {}
                Err(error) if is_ambiguous(&error) => uncertain = Some(error),
                Err(error) => return Err(error),
            }
            current = self.record(key).await?;
        }
        Err(uncertain.unwrap_or_else(contended))
    }

    /// Delete at one new timestamp from this client's clock.
    pub async fn delete(&self, keys: &[Bytes]) -> Vec<Result<Settled>> {
        self.delete_at(keys, self.stamps.next().micros()).await
    }

    /// Leaves a tombstone, also for an absent key, so that a put with an older
    /// timestamp cannot bring the value back. Maintenance frees the space.
    pub async fn delete_at(&self, keys: &[Bytes], timestamp: u64) -> Vec<Result<Settled>> {
        let started = self.stamps.start();
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(keys.len());
        for key in keys {
            let record = Record {
                timestamp,
                revision: self.stamps.next(),
                len: 0,
                crc32c: 0,
                attrs: Attrs::new(),
                body: Body::Tombstone,
            };
            tasks.push(Box::pin(async move {
                layout::check_key(key, self.config.max_key)?;
                self.settle(key, record, Policy::Delete, started).await
            }));
        }
        join_all(self.config.concurrency, tasks).await
    }

    /// Results follow the input order. `None` means absent or deleted.
    pub async fn get(&self, keys: &[Bytes]) -> Vec<Result<Option<Value>>> {
        let mut results: Vec<Option<Result<Option<Value>>>> = vec![None; keys.len()];
        let mut open: Vec<usize> = (0..keys.len()).collect();
        let mut missing: HashMap<usize, Stamp> = HashMap::new();
        for _ in 0..ATTEMPTS {
            let names: Vec<&[u8]> = open.iter().map(|&index| &keys[index][..]).collect();
            let found = self.records(&names).await;
            let mut reads = Vec::new();
            let mut packed = Vec::new();
            for (index, found) in std::mem::take(&mut open).into_iter().zip(found) {
                results[index] = match found {
                    Err(error) => Some(Err(error)),
                    Ok(None) => Some(Ok(None)),
                    Ok(Some(Current { record, .. })) => match &record.body {
                        Body::Tombstone => Some(Ok(None)),
                        Body::Inline(data) => Some(finish(&record, data.clone()).map(Some)),
                        // Maintenance removes a chunk only after moving every
                        // record away from it. The same record without its
                        // chunk is data loss.
                        Body::Packed(_) if missing.get(&index) == Some(&record.revision) => {
                            Some(Err(corrupt("packed chunk is missing")))
                        }
                        Body::Packed(locations) => {
                            reads.extend(locations.iter().map(|at| self.value_read(at)));
                            packed.push((index, locations.len(), record));
                            None
                        }
                    },
                };
            }
            if packed.is_empty() {
                break;
            }
            let answers = fetch(&self.store, self.config.concurrency, &reads).await;
            let mut answers = answers.into_iter();
            for (index, count, record) in packed {
                match join_parts(&record, answers.by_ref().take(count).collect()) {
                    Ok(Some(value)) => results[index] = Some(Ok(Some(value))),
                    Err(error) => results[index] = Some(Err(error)),
                    Ok(None) => {
                        missing.insert(index, record.revision);
                        open.push(index);
                    }
                }
            }
            if open.is_empty() {
                break;
            }
        }
        results
            .into_iter()
            .map(|result| result.unwrap_or_else(|| Err(contended())))
            .collect()
    }

    fn value_read(&self, at: &Location) -> Fetch {
        Fetch {
            chain: at.chain,
            range: ReadRange {
                id: layout::chunk_id(&self.config.table, at.chunk),
                offset: at.offset,
                len: at.len,
            },
        }
    }

    /// Metadata of live values, without reading any packed chunk.
    pub async fn stat(&self, keys: &[Bytes]) -> Vec<Result<Option<ValueMeta>>> {
        let names: Vec<&[u8]> = keys.iter().map(|key| &key[..]).collect();
        self.records(&names)
            .await
            .into_iter()
            .map(|found| {
                Ok(found?
                    .filter(Current::is_live)
                    .map(|current| describe(&current.record)))
            })
            .collect()
    }

    /// Live keys on one key chain in byte order. A page may be empty while
    /// `next` is set. Not a snapshot across calls.
    pub async fn list(
        &self,
        chain: ChainId,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<KeyPage> {
        let (records, next) = self.record_page(chain, after, limit).await?;
        let mut keys = Vec::with_capacity(records.len());
        for (id, current) in records {
            if current.is_live() {
                let key = layout::parse_record_id(&self.config.table, &id)?;
                keys.push((key, describe(&current.record)));
            }
        }
        Ok(KeyPage { keys, next })
    }

    async fn record_page(
        &self,
        chain: ChainId,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<(Vec<(ChunkId, Current)>, Option<ChunkId>)> {
        let prefix = layout::record_prefix(&self.config.table);
        let (ids, next) = self.page(chain, prefix, after, limit).await?;
        let answers = self
            .read_records(ids.iter().map(|id| (chain, id.clone())).collect())
            .await;
        let mut records = Vec::with_capacity(ids.len());
        for (id, answer) in ids.into_iter().zip(answers) {
            if let Some(current) = answer? {
                records.push((id, current));
            }
        }
        Ok((records, next))
    }

    async fn page(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<(Vec<ChunkId>, Option<ChunkId>)> {
        if limit == 0 {
            return Err(invalid("expected a nonzero page size"));
        }
        let ids = self.store.list(chain, prefix, after, limit).await?;
        let next = ids.last().filter(|_| ids.len() >= limit).cloned();
        Ok((ids, next))
    }
}

fn finish(record: &Record, data: Bytes) -> Result<Value> {
    if data.len() as u64 != record.len || crc32c(&data) != record.crc32c {
        return Err(corrupt("value checksum mismatch"));
    }
    Ok(Value {
        meta: describe(record),
        data,
    })
}

/// `None` if some chunk is absent.
fn join_parts(record: &Record, mut parts: Vec<Result<Option<Versioned>>>) -> Result<Option<Value>> {
    if parts.len() == 1 {
        let part = parts.remove(0)?;
        return part.map(|part| finish(record, part.data)).transpose();
    }
    let mut data = BytesMut::with_capacity(record.len as usize);
    for part in parts {
        let Some(part) = part? else { return Ok(None) };
        data.extend_from_slice(&part.data);
    }
    finish(record, data.freeze()).map(Some)
}
