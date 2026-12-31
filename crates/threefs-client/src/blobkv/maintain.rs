//! Space reclamation without a log of intents.
//!
//! A chunk may be removed once no record refers to it and none ever will.
//! New references to an existing chunk come only from the put that wrote it,
//! and that put gives up at half the write grace period. So for a chunk older
//! than the full period, one look at the records named in its directory is
//! conclusive. Relocation always writes a *new* chunk and never adds a
//! reference to an old one, which keeps this true.
//!
//! Readers need no grace period. One that loses a race finds its chunk gone,
//! reads the record again and follows the new location.

use bytes::Bytes;
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, ThreeFsError, crc32c};
use threefs_storage::{MAX_VALUE, ReadRange};

use super::layout::{self, Body, Entry, Packer};
use super::{BlobKvClient, Current, Location, Record};
use crate::codec::{corrupt, invalid};
use crate::stamp::Stamp;
use crate::store::{ChunkStore, Decision, Expect, Fetch, Task, fetch, join_all};

/// First read of a directory. Covers several hundred typical entries.
const DIRECTORY_HINT: usize = 32 << 10;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MaintainOptions {
    /// Rewrite the live values of a chunk when they are less than this share
    /// of its value bytes. Zero only removes chunks that are entirely dead.
    pub min_live: f64,
}

impl Default for MaintainOptions {
    fn default() -> Self {
        Self { min_live: 0.5 }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Maintained {
    /// Chunks listed, including those still too young to examine.
    pub scanned: usize,
    pub removed: usize,
    /// Values rewritten into new chunks.
    pub relocated: usize,
    pub live_bytes: u64,
    pub dead_bytes: u64,
    /// Chunks that could not be examined or moved. They were left in place.
    pub failures: Vec<(ChunkId, ThreeFsError)>,
    pub next: Option<ChunkId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Purged {
    pub scanned: usize,
    pub removed: usize,
    pub next: Option<ChunkId>,
}

/// A value that must move before its chunk can go.
struct Survivor {
    key: Bytes,
    record: Record,
    version: ChunkVer,
    at: Location,
}

struct Examined {
    version: ChunkVer,
    survivors: Vec<Survivor>,
    live: u64,
    dead: u64,
}

impl<S: ChunkStore> BlobKvClient<S> {
    /// Reclaim space on one page of a chunk chain. Safe to run at any time
    /// and from several clients, though they would duplicate work.
    pub async fn maintain(
        &self,
        chain: ChainId,
        after: Option<ChunkId>,
        limit: usize,
        options: MaintainOptions,
    ) -> Result<Maintained> {
        if !(0.0..=1.0).contains(&options.min_live) {
            return Err(invalid("live share must be between zero and one"));
        }
        // Fix the age limit before looking at any record.
        let grace = self.config.write_grace.as_micros() as u64;
        let oldest = self.stamps.now().saturating_sub(grace);
        let prefix = layout::chunk_prefix(&self.config.table);
        let (ids, next) = self.page(chain, prefix, after, limit).await?;
        let mut report = Maintained {
            scanned: ids.len(),
            next,
            ..Maintained::default()
        };
        let mut aged = Vec::new();
        for id in ids {
            match layout::parse_chunk_id(&self.config.table, &id) {
                Ok(stamp) if stamp.micros() < oldest => aged.push((id, stamp)),
                Ok(_) => {}
                Err(error) => report.failures.push((id, error)),
            }
        }
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(aged.len());
        for (id, stamp) in &aged {
            tasks.push(Box::pin(self.examine(chain, id, *stamp)));
        }
        let mut removable = Vec::new();
        let mut sparse = Vec::new();
        let examined = join_all(self.config.concurrency, tasks).await;
        for ((id, _), examined) in aged.into_iter().zip(examined) {
            let chunk = match examined {
                Ok(Some(chunk)) => chunk,
                Ok(None) => continue,
                Err(error) => {
                    report.failures.push((id, error));
                    continue;
                }
            };
            report.live_bytes += chunk.live;
            report.dead_bytes += chunk.dead;
            let total = (chunk.live + chunk.dead) as f64;
            // A chunk holding part of a large value is all live or all dead.
            let single = chunk
                .survivors
                .iter()
                .all(|s| matches!(&s.record.body, Body::Packed(at) if at.len() == 1));
            if chunk.live == 0 {
                removable.push((id, chunk.version));
            } else if single && (chunk.live as f64) < total * options.min_live {
                sparse.push((id, chunk));
            }
        }
        for (id, version, outcome) in self.relocate(sparse).await {
            match outcome {
                Ok(moved) => {
                    report.relocated += moved;
                    removable.push((id, version));
                }
                Err(error) => report.failures.push((id, error)),
            }
        }
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(removable.len());
        for (id, version) in &removable {
            tasks.push(Box::pin(self.store.remove(chain, id.clone(), *version)));
        }
        let removed = join_all(self.config.concurrency, tasks).await;
        for ((id, _), outcome) in removable.into_iter().zip(removed) {
            match outcome {
                Ok(Decision::Applied(_)) => report.removed += 1,
                // Another maintainer was faster.
                Ok(Decision::Conflict) => {}
                Err(error) => report.failures.push((id, error)),
            }
        }
        Ok(report)
    }

    async fn directory(
        &self,
        chain: ChainId,
        id: &ChunkId,
    ) -> Result<Option<(ChunkVer, Vec<Entry>)>> {
        let mut len = DIRECTORY_HINT;
        for _ in 0..2 {
            let range = ReadRange {
                id: id.clone(),
                offset: 0,
                len: len.min(MAX_VALUE) as u32,
            };
            let read = [Fetch { chain, range }];
            let Some(found) = fetch(&self.store, 1, &read).await.remove(0)? else {
                return Ok(None);
            };
            match layout::decode_directory(&found.data)? {
                Ok(entries) => return Ok(Some((found.version, entries))),
                Err(needed) => len = needed,
            }
        }
        Err(corrupt("truncated BlobKV directory"))
    }

    async fn examine(
        &self,
        chain: ChainId,
        id: &ChunkId,
        stamp: Stamp,
    ) -> Result<Option<Examined>> {
        let Some((version, entries)) = self.directory(chain, id).await? else {
            return Ok(None);
        };
        let keys: Vec<&[u8]> = entries.iter().map(|entry| &entry.key[..]).collect();
        let records = self.records(&keys).await;
        let mut chunk = Examined {
            version,
            survivors: Vec::new(),
            live: 0,
            dead: 0,
        };
        for (entry, found) in entries.iter().zip(records) {
            // An unreadable record proves nothing. Keep the whole chunk.
            let current = found?;
            let at = current
                .as_ref()
                .and_then(|current| match &current.record.body {
                    Body::Packed(at) => at
                        .iter()
                        .find(|at| at.chunk == stamp && at.offset == entry.offset),
                    _ => None,
                });
            match at.copied() {
                None => chunk.dead += u64::from(entry.len),
                Some(at) => {
                    let Current { version, record } = current.expect("located record");
                    chunk.live += u64::from(entry.len);
                    chunk.survivors.push(Survivor {
                        key: entry.key.clone(),
                        record,
                        version,
                        at,
                    });
                }
            }
        }
        Ok(Some(chunk))
    }

    /// Copy survivors into shared new chunks, then redirect their records.
    /// A chunk succeeds only if every one of its survivors certainly moved.
    async fn relocate(
        &self,
        chunks: Vec<(ChunkId, Examined)>,
    ) -> Vec<(ChunkId, ChunkVer, Result<usize>)> {
        let survivors: Vec<(usize, &Survivor)> = chunks
            .iter()
            .enumerate()
            .flat_map(|(owner, (_, chunk))| chunk.survivors.iter().map(move |s| (owner, s)))
            .collect();
        let reads: Vec<_> = survivors
            .iter()
            .map(|(_, survivor)| self.value_read(&survivor.at))
            .collect();
        let mut outcomes: Vec<Result<usize>> = vec![Ok(0); chunks.len()];
        let mut fail = |owner: usize, error: ThreeFsError| {
            if outcomes[owner].is_ok() {
                outcomes[owner] = Err(error);
            }
        };

        let mut sealed = Vec::new();
        let mut packer = Packer::default();
        let mut owners = Vec::new();
        let started = self.stamps.start();
        let values = fetch(&self.store, self.config.concurrency, &reads).await;
        for (index, (&(owner, survivor), value)) in survivors.iter().zip(values).enumerate() {
            let data = match value {
                Ok(Some(value)) => value.data,
                Ok(None) => {
                    fail(owner, corrupt("packed chunk is missing"));
                    continue;
                }
                Err(error) => {
                    fail(owner, error);
                    continue;
                }
            };
            // Never give damaged bytes a fresh, valid checksum.
            if data.len() as u64 != survivor.record.len || crc32c(&data) != survivor.record.crc32c {
                fail(owner, corrupt("value checksum mismatch"));
                continue;
            }
            if !packer.fits(self.config.chunk_size, &survivor.key, data.len()) {
                if !packer.is_empty() {
                    sealed.push(self.seal(&mut packer, &mut owners));
                }
                // Written under a larger chunk size than this table has now.
                if !packer.fits(self.config.chunk_size, &survivor.key, data.len()) {
                    fail(owner, invalid("value does not fit the configured chunk"));
                    continue;
                }
            }
            packer.push(survivor.key.clone(), data, 0, 1);
            owners.push(index);
        }
        if !packer.is_empty() {
            sealed.push(self.seal(&mut packer, &mut owners));
        }

        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(sealed.len());
        for chunk in &sealed {
            tasks.push(Box::pin(self.store_chunk(chunk)));
        }
        let stored = join_all(self.config.concurrency, tasks).await;
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(survivors.len());
        for (chunk, stored) in sealed.iter().zip(stored) {
            for (index, entry) in &chunk.entries {
                let (owner, survivor) = survivors[*index];
                if let Err(error) = &stored {
                    fail(owner, error.clone());
                    continue;
                }
                let record = Record {
                    revision: self.stamps.next(),
                    body: Body::Packed(vec![Location {
                        chunk: chunk.stamp,
                        chain: chunk.chain,
                        offset: entry.offset,
                        len: entry.len,
                    }]),
                    ..survivor.record.clone()
                };
                tasks.push(Box::pin(async move {
                    if self.stamps.is_late(started, self.config.write_grace) {
                        return (owner, Err(super::contended()));
                    }
                    (owner, self.redirect(survivor, &record).await)
                }));
            }
        }
        for (owner, moved) in join_all(self.config.concurrency, tasks).await {
            match moved {
                Ok(()) => {
                    if let Ok(count) = &mut outcomes[owner] {
                        *count += 1;
                    }
                }
                Err(error) => {
                    if outcomes[owner].is_ok() {
                        outcomes[owner] = Err(error);
                    }
                }
            }
        }
        chunks
            .into_iter()
            .zip(outcomes)
            .map(|((id, chunk), outcome)| (id, chunk.version, outcome))
            .collect()
    }

    async fn redirect(&self, survivor: &Survivor, record: &Record) -> Result<()> {
        let id = layout::record_id(&self.config.table, &survivor.key);
        let bytes = layout::encode_record(record)?;
        let expect = Expect::Version(survivor.version);
        let chain = self.key_chain(&survivor.key);
        match self.store.put(chain, id, bytes, expect).await? {
            Decision::Applied(_) => Ok(()),
            // Overwritten meanwhile. The next pass will find the value dead.
            Decision::Conflict => Err(super::contended()),
        }
    }

    /// Forget deletions made at least `retention` ago on one key chain. After
    /// that, a put carrying a timestamp older than the deletion would succeed.
    /// Choose a period longer than any client may delay or backdate a write.
    pub async fn purge_tombstones(
        &self,
        chain: ChainId,
        after: Option<ChunkId>,
        limit: usize,
        retention: std::time::Duration,
    ) -> Result<Purged> {
        if retention < self.config.write_grace {
            return Err(invalid("retention is shorter than the write grace period"));
        }
        let oldest = self
            .stamps
            .now()
            .saturating_sub(retention.as_micros() as u64);
        let (records, next) = self.record_page(chain, after, limit).await?;
        let scanned = records.len();
        let mut tasks: Vec<Task<'_, _>> = Vec::new();
        for (id, current) in records {
            // The revision tells when it was written, whatever it claims.
            if !current.is_live() && current.record.revision.micros() < oldest {
                tasks.push(Box::pin(self.store.remove(chain, id, current.version)));
            }
        }
        let mut removed = 0;
        for outcome in join_all(self.config.concurrency, tasks).await {
            removed += usize::from(outcome? != Decision::Conflict);
        }
        Ok(Purged {
            scanned,
            removed,
            next,
        })
    }
}
