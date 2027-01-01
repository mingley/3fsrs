//! Values that are written and read piece by piece.
//!
//! A writer stores each chunk as soon as it is full, and the record at the
//! end. So a value appears whole or not at all, and the format is the same as
//! that of [`BlobKvClient::put`]. Neither side holds more than
//! [`BlobKvConfig::stream_chunks`](super::BlobKvConfig::stream_chunks) chunks
//! and what the caller passes in.

use std::collections::VecDeque;

use bytes::{Bytes, BytesMut};
use futures_util::stream::{FuturesOrdered, FuturesUnordered};
use futures_util::{FutureExt, StreamExt};
use threefs_core::{
    ChainId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c, crc32c_combine, crc32c_extend,
};

use super::layout::{self, Body, Location, Packer, Record};
use super::{ATTEMPTS, BlobKvClient, Current, Policy, Settled, ValueMeta, contended, describe};
use crate::codec::{Attrs, corrupt, invalid};
use crate::stamp::{Stamp, Started};
use crate::store::{ChunkStore, Task, fetch};

/// Says in a directory that the number of parts was not known yet.
const OPEN_ENDED: u16 = u16::MAX;

/// A chunk of an unfinished value. The version is unknown after a lost reply.
type Stored = (ChainId, Stamp, Option<ChunkVer>);

/// Writes one value of any length, in order. Nothing is visible before
/// [`Self::commit`]. Chunks of a writer that is dropped are left to
/// maintenance, while [`Self::abort`] removes them at once.
///
/// Uploads only make progress during calls. From the first full chunk to the
/// commit there is half of the write grace period, as for any other put.
pub struct ValueWriter<'a, S> {
    client: &'a BlobKvClient<S>,
    key: Bytes,
    attrs: Attrs,
    policy: Policy,
    /// The start of the next chunk.
    buffer: BytesMut,
    len: u64,
    /// Of everything before the buffer.
    crc32c: u32,
    locations: Vec<Location>,
    uploads: FuturesUnordered<Task<'a, Result<Stored>>>,
    stored: Vec<Stored>,
    started: Option<Started>,
    /// Why the value can no longer become complete.
    broken: Option<ThreeFsError>,
}

/// Reads one value in order, or any ranges of it.
///
/// It always returns bytes of the value that was there when it was opened.
/// Once that is replaced or deleted, maintenance may remove it at any time.
/// Reads then fail with [`StatusCode::PreconditionFailed`], and the caller has
/// to open the new value.
pub struct ValueReader<'a, S> {
    client: &'a BlobKvClient<S>,
    key: Bytes,
    record: Record,
    /// Bytes returned in order so far, and their checksum.
    position: u64,
    crc32c: u32,
    /// Everything after `position`: first what is being read, then the rest.
    running: FuturesOrdered<Task<'a, Result<Option<Bytes>>>>,
    waiting: VecDeque<Location>,
    /// The chunk at `position` was gone.
    stale: bool,
}

impl<S: ChunkStore> BlobKvClient<S> {
    /// Start a value whose length need not be known. Without `overwrite`, a
    /// live value rejects it, but only on commit.
    pub fn writer(
        &self,
        key: impl Into<Bytes>,
        attrs: Attrs,
        overwrite: bool,
    ) -> Result<ValueWriter<'_, S>> {
        let key = key.into();
        layout::check_key(&key, self.config.max_key)?;
        crate::codec::check_attrs(&attrs)?;
        Ok(ValueWriter {
            client: self,
            key,
            attrs,
            policy: if overwrite {
                Policy::Put
            } else {
                Policy::PutIfAbsent
            },
            buffer: BytesMut::new(),
            len: 0,
            crc32c: 0,
            locations: Vec::new(),
            uploads: FuturesUnordered::new(),
            stored: Vec::new(),
            started: None,
            broken: None,
        })
    }

    /// Open the current value of a key. `None` means absent or deleted.
    pub async fn reader(&self, key: impl Into<Bytes>) -> Result<Option<ValueReader<'_, S>>> {
        let key = key.into();
        let found = self.record(&key).await?.filter(Current::is_live);
        Ok(found.map(|Current { record, .. }| ValueReader {
            client: self,
            key,
            waiting: locate(&record, 0, record.len).into(),
            record,
            position: 0,
            crc32c: 0,
            running: FuturesOrdered::new(),
            stale: false,
        }))
    }
}

impl<'a, S: ChunkStore> ValueWriter<'a, S> {
    /// Bytes accepted so far.
    #[must_use]
    pub fn written(&self) -> u64 {
        self.len
    }

    /// Append to the value. Waits while too many chunks are on their way.
    /// Whole chunks of `data` are not copied an extra time, so large pieces
    /// are cheaper. Exceeding the length limit of the table changes nothing.
    /// After any other error, or if this future is dropped early, the writer
    /// can only be aborted.
    pub async fn write(&mut self, mut data: Bytes) -> Result<()> {
        self.check()?;
        let limit = self.client.config.max_value as u64;
        if data.len() as u64 > limit - self.len {
            return Err(invalid("value exceeds the table limit"));
        }
        self.broken = Some(invalid("an earlier write was interrupted"));
        self.len += data.len() as u64;
        let done = self.accept(&mut data).await;
        self.broken = done.as_ref().err().cloned();
        done
    }

    fn check(&self) -> Result<()> {
        self.broken.clone().map_or(Ok(()), Err)
    }

    async fn accept(&mut self, data: &mut Bytes) -> Result<()> {
        let room = layout::part_capacity(self.client.config.chunk_size, self.key.len());
        while !data.is_empty() {
            let part = if self.buffer.is_empty() && data.len() >= room {
                data.split_to(room)
            } else {
                if self.buffer.is_empty() {
                    self.buffer.reserve(room);
                }
                let piece = data.split_to(data.len().min(room - self.buffer.len()));
                self.buffer.extend_from_slice(&piece);
                if self.buffer.len() < room {
                    return Ok(());
                }
                std::mem::take(&mut self.buffer).freeze()
            };
            self.send(part).await?;
        }
        Ok(())
    }

    /// Store the next part in a chunk of its own.
    async fn send(&mut self, part: Bytes) -> Result<()> {
        while self.uploads.len() >= self.client.config.stream_chunks {
            self.finish_one().await?;
        }
        let client = self.client;
        let started = *self.started.get_or_insert_with(|| client.stamps.start());
        if client.stamps.is_late(started, client.config.write_grace) {
            return Err(ThreeFsError::new(
                StatusCode::TimedOut,
                "the value took too long to write, its chunks may expire",
            ));
        }
        let index = self.locations.len() as u16;
        let mut packer = Packer::default();
        packer.push(self.key.clone(), part, index, OPEN_ENDED);
        let chunk = client.seal(&mut packer, &mut vec![0]);
        let (_, entry) = &chunk.entries[0];
        self.crc32c = crc32c_combine(self.crc32c, entry.crc32c, entry.len.into());
        self.locations.push(Location {
            chunk: chunk.stamp,
            chain: chunk.chain,
            offset: entry.offset,
            len: entry.len,
        });
        self.uploads.push(Box::pin(async move {
            let version = client.store_chunk(&chunk).await?;
            Ok((chunk.chain, chunk.stamp, version))
        }));
        // Sends the request, and notices failures early.
        while let Some(Some(done)) = self.uploads.next().now_or_never() {
            self.stored.push(done?);
        }
        Ok(())
    }

    async fn finish_one(&mut self) -> Result<bool> {
        let Some(done) = self.uploads.next().await else {
            return Ok(false);
        };
        self.stored.push(done?);
        Ok(true)
    }

    /// Publish the value, with the time of this call as its timestamp. After
    /// an error, the value may have been published if a reply was lost.
    /// Any other outcome than `Written` leaves the chunks to maintenance.
    pub async fn commit(self) -> Result<Settled> {
        let timestamp = self.client.stamps.next().micros();
        self.commit_at(timestamp).await
    }

    /// See [`BlobKvClient::put_at`] for what the timestamp decides.
    pub async fn commit_at(mut self, timestamp: u64) -> Result<Settled> {
        let body = match self.finish().await {
            Ok(body) => body,
            Err(error) => {
                // The first error says more than one about the cleanup.
                let _ = self.abort().await;
                return Err(error);
            }
        };
        let stamps = &self.client.stamps;
        let record = Record {
            timestamp,
            revision: stamps.next(),
            len: self.len,
            crc32c: self.crc32c,
            attrs: std::mem::take(&mut self.attrs),
            body,
        };
        let started = self.started.unwrap_or_else(|| stamps.start());
        let client = self.client;
        client.settle(&self.key, record, self.policy, started).await
    }

    async fn finish(&mut self) -> Result<Body> {
        self.check()?;
        let rest = std::mem::take(&mut self.buffer).freeze();
        if self.locations.is_empty() && rest.len() <= self.client.config.inline_max {
            self.crc32c = crc32c(&rest);
            return Ok(Body::Inline(rest));
        }
        if !rest.is_empty() {
            self.send(rest).await?;
        }
        while self.finish_one().await? {}
        Ok(Body::Packed(std::mem::take(&mut self.locations)))
    }

    /// Give up and remove what was stored. Maintenance removes the chunks that
    /// this does not reach, whether it fails or not.
    pub async fn abort(mut self) -> Result<()> {
        let mut failure = None;
        while let Some(done) = self.uploads.next().await {
            self.stored.extend(done.ok());
        }
        let client = self.client;
        let mut removals: FuturesUnordered<_> = FuturesUnordered::new();
        for (chain, stamp, version) in std::mem::take(&mut self.stored) {
            let Some(version) = version else { continue };
            if removals.len() >= client.config.concurrency
                && let Some(Err(error)) = removals.next().await
            {
                failure = Some(error);
            }
            let id = layout::chunk_id(&client.config.table, stamp);
            removals.push(client.store.remove(chain, id, version));
        }
        while let Some(done) = removals.next().await {
            failure = done.err().or(failure);
        }
        failure.map_or(Ok(()), Err)
    }
}

impl<'a, S: ChunkStore> ValueReader<'a, S> {
    #[must_use]
    pub fn meta(&self) -> ValueMeta {
        describe(&self.record)
    }

    /// Bytes that [`Self::next`] has returned.
    #[must_use]
    pub fn position(&self) -> u64 {
        self.position
    }

    /// The next piece of the value, or `None` at its end. Reads ahead. The
    /// last piece is only returned if the checksum of the whole value is
    /// right. After an error, another call tries the same piece again.
    pub async fn next(&mut self) -> Result<Option<Bytes>> {
        if self.position == self.record.len {
            return Ok(None);
        }
        for _ in 0..ATTEMPTS {
            if self.stale {
                let current = self.client.same_value(&self.key, &self.record).await?;
                self.record = current;
                self.rewind();
            }
            if let Body::Inline(data) = &self.record.body {
                let rest = data.slice(self.position as usize..);
                return self.advance(rest).map(Some);
            }
            while self.running.len() < self.client.config.stream_chunks
                && let Some(at) = self.waiting.pop_front()
            {
                let client = self.client;
                self.running.push_back(Box::pin(async move {
                    let read = [client.value_read(&at)];
                    let found = fetch(&client.store, 1, &read).await.remove(0)?;
                    match found {
                        Some(part) if part.data.len() != at.len as usize => {
                            Err(corrupt("packed chunk is too short"))
                        }
                        _ => Ok(found.map(|part| part.data)),
                    }
                }));
            }
            let answer = self.running.next().await;
            let outcome = match answer.expect("something is left to read") {
                Ok(Some(data)) => self.advance(data).map(Some),
                Ok(None) => {
                    self.stale = true;
                    continue;
                }
                Err(error) => Err(error),
            };
            if outcome.is_err() {
                self.rewind();
            }
            return outcome;
        }
        Err(contended())
    }

    /// Forget all reads ahead.
    fn rewind(&mut self) {
        self.stale = false;
        self.running = FuturesOrdered::new();
        self.waiting = locate(&self.record, self.position, self.record.len).into();
    }

    fn advance(&mut self, data: Bytes) -> Result<Bytes> {
        let position = self.position + data.len() as u64;
        let crc32c = crc32c_extend(self.crc32c, &data);
        if position == self.record.len && crc32c != self.record.crc32c {
            return Err(corrupt("value checksum mismatch"));
        }
        (self.position, self.crc32c) = (position, crc32c);
        Ok(data)
    }

    /// Any range of the value, independent of [`Self::next`]. Several can run
    /// at once. Storage checks the bytes that it returns, but only reading
    /// everything in order checks the value as a whole.
    pub async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let end = offset.checked_add(len as u64);
        let end = end.filter(|&end| end <= self.record.len);
        let end = end.ok_or_else(|| invalid("range exceeds the value"))?;
        let mut moved: Option<Record> = None;
        for _ in 0..ATTEMPTS {
            let record = moved.as_ref().unwrap_or(&self.record);
            if let Body::Inline(data) = &record.body {
                return Ok(data.slice(offset as usize..end as usize));
            }
            let parts = locate(record, offset, end);
            let reads: Vec<_> = parts.iter().map(|at| self.client.value_read(at)).collect();
            let answers = fetch(&self.client.store, self.client.config.concurrency, &reads).await;
            let mut found = Vec::with_capacity(parts.len());
            for (at, answer) in parts.iter().zip(answers) {
                match answer? {
                    Some(part) if part.data.len() == at.len as usize => found.push(part.data),
                    Some(_) => return Err(corrupt("packed chunk is too short")),
                    None => break,
                }
            }
            if found.len() == parts.len() {
                return Ok(match found.len() {
                    1 => found.remove(0),
                    _ => found.concat().into(),
                });
            }
            moved = Some(self.client.same_value(&self.key, record).await?);
        }
        Err(contended())
    }
}

impl<S: ChunkStore> BlobKvClient<S> {
    /// Where a value is now, after one of its chunks was gone. Maintenance
    /// moves a value before it removes the chunk.
    async fn same_value(&self, key: &[u8], known: &Record) -> Result<Record> {
        let id = |record: &Record| (record.timestamp, record.len, record.crc32c);
        let found = self.record(key).await?.filter(Current::is_live);
        match found {
            Some(Current { record, .. }) if record.revision == known.revision => {
                Err(corrupt("packed chunk is missing"))
            }
            Some(Current { record, .. }) if id(&record) == id(known) => Ok(record),
            _ => Err(ThreeFsError::new(
                StatusCode::PreconditionFailed,
                "the value was replaced or deleted while it was read",
            )),
        }
    }
}

/// The pieces of chunks that hold this range of a value, in order.
fn locate(record: &Record, from: u64, to: u64) -> Vec<Location> {
    let Body::Packed(parts) = &record.body else {
        return Vec::new();
    };
    let mut start = 0;
    let mut found = Vec::new();
    for at in parts {
        let end = start + u64::from(at.len);
        let (first, last) = (from.max(start), to.min(end));
        if first < last {
            found.push(Location {
                offset: at.offset + (first - start) as u32,
                len: (last - first) as u32,
                ..*at
            });
        }
        start = end;
    }
    found
}
