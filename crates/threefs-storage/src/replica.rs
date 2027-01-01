//! Durable transitions for one trusted, fixed-epoch replica. All replication
//! operations for an engine must share this instance. The coordinator holds
//! the chain guard across RPCs, while local locks never span a network wait.

mod together;

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::poll_fn;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockWriteGuard};
use std::task::Poll;

use bytes::Bytes;
use threefs_chunk::{Chunk, ChunkEngine, ChunkMeta, Prepared, SyncPage};
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c,
};
use threefs_proto::{MessagePacket, RawPayload};

use crate::cache::{Cached, HotChunkCache, INLINE_BYTES, Part, Retained, fetch, intact, load};
use crate::faults;
use crate::forget::{Graves, Level, Limit, Shown};
use crate::lane::Lanes;
use crate::list::{self, LIST_BYTES, LIST_LOAD_BYTES, MAX_LIST_ROWS};
use crate::value;
use crate::wire::{
    BatchEncoder, Image, MAX_IMAGE, MAX_KEY, MAX_PAGE, MAX_SURVEY, Manifest, Outline, Patch,
    PatchStep, ReadPart, Reply, Request, SHARED_BYTES, SURVEY_BYTES, Stamp, Summary, Survey, View,
};
use crate::{
    Content, EntryState, ListEntry, ListPage, ListQuery, MAX_DESCRIPTOR, ReadRange, Versioned,
};

pub(crate) use together::{Answer, Kind};

#[derive(Default)]
struct KeyLocks(Mutex<BTreeMap<ChunkId, Arc<RwLock<()>>>>);

/// Keeps the lock of a key in the map.
struct KeyGate<'a> {
    locks: &'a KeyLocks,
    id: &'a ChunkId,
    gate: Option<Arc<RwLock<()>>>,
}

impl KeyGate<'_> {
    fn gate(&self) -> &RwLock<()> {
        self.gate.as_ref().expect("only the end takes it")
    }

    /// `None` instead of waiting for anyone.
    fn try_alone(&self) -> Option<RwLockWriteGuard<'_, ()>> {
        self.gate().try_write().ok()
    }
}

impl Drop for KeyGate<'_> {
    fn drop(&mut self) {
        let mut keys = self.locks.0.lock().unwrap();
        let gate = self.gate.take();
        if gate.as_ref().is_some_and(|g| Arc::strong_count(g) == 2) {
            keys.remove(self.id);
        }
        // Drop under the map lock so racing releases cannot both miss cleanup.
        drop(gate);
    }
}

impl KeyLocks {
    // The map owns one reference while a key is active. Acquisition and
    // release never wait on the per-key lock while holding the map lock.
    fn run<T>(&self, id: &ChunkId, shared: bool, op: impl FnOnce() -> Result<T>) -> Result<T> {
        let gate = self.hold(id);
        if shared {
            let _read = gate.gate().read().unwrap();
            op()
        } else {
            let _write = gate.gate().write().unwrap();
            op()
        }
    }

    /// Give up instead of waiting for anyone. An async worker may call this.
    fn try_alone<T>(&self, id: &ChunkId, op: impl FnOnce() -> T) -> Option<T> {
        let gate = self.hold(id);
        let _write = gate.try_alone()?;
        Some(op())
    }

    /// Give up instead of waiting for a writer. An async worker may call this.
    fn try_shared<T>(&self, id: &ChunkId, op: impl FnOnce() -> T) -> Option<T> {
        let gate = self.hold(id);
        let _read = gate.gate().try_read().ok()?;
        Some(op())
    }

    fn hold<'a>(&'a self, id: &'a ChunkId) -> KeyGate<'a> {
        let gate = self
            .0
            .lock()
            .unwrap()
            .entry(id.clone())
            .or_default()
            .clone();
        KeyGate {
            locks: self,
            id,
            gate: Some(gate),
        }
    }
}

/// Images that arrived ahead of the decision to stage them, oldest first.
/// They are an optimization only. Whoever wants one that is gone sends the
/// complete image instead.
#[derive(Default)]
struct Early(Mutex<VecDeque<Arrival>>);

struct Arrival {
    attempt: u64,
    data: Prepared,
    retained: Retained,
}

/// Bounds the slots held for writes whose head never came back to them.
const MAX_EARLY: usize = 256;

impl Early {
    /// Keep one image per key. Space is freed after releasing the lock.
    fn add(&self, new: Arrival) {
        let _replaced = self.remove(&new.data.meta().id);
        let mut arrivals = self.0.lock().unwrap();
        let _oldest = (arrivals.len() >= MAX_EARLY).then(|| arrivals.pop_front());
        arrivals.push_back(new);
        drop(arrivals);
    }

    fn take(&self, matches: impl Fn(&Arrival) -> bool) -> Option<Arrival> {
        let mut arrivals = self.0.lock().unwrap();
        let at = arrivals.iter().position(matches)?;
        arrivals.remove(at)
    }

    fn find(&self, id: &ChunkId, attempt: u64, version: ChunkVer) -> Option<Arrival> {
        self.take(|a| {
            let meta = a.data.meta();
            a.attempt == attempt && meta.version == version && meta.id == *id
        })
    }

    fn remove(&self, id: &ChunkId) -> Option<Arrival> {
        self.take(|a| a.data.meta().id == *id)
    }

    fn clear(&self) -> bool {
        !std::mem::take(&mut *self.0.lock().unwrap()).is_empty()
    }
}

fn not_prepared() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotFound, "image did not arrive in advance")
}

enum ReadState<T = Image> {
    Dirty(Option<ChunkVer>),
    /// With the floor at the same instant, for a key that is absent.
    Visible(Option<T>, Level),
}

/// An internal storage endpoint. The tail publishes a write in one durable
/// step. Other replicas retain pending data until a matching acknowledgement.
///
/// Their commit follows a decision that the tail has already made durable, so
/// it becomes durable itself only with a later write. A crash can therefore
/// leave an acknowledged version pending here while other replicas hold it as
/// committed. Whoever returns such a disk to service must finish or commit
/// what is pending first. [`crate::StorageServer`] asks the head and
/// [`crate::LocalChain`] asks the tail.
pub struct Replica {
    engine: Arc<ChunkEngine>,
    chain: ChainId,
    epoch: ChainVersion,
    tail: bool,
    /// Whether reads of a dirty key return its committed version. Only the
    /// last serving replica may do so while it feeds one that catches up.
    settles: AtomicBool,
    locks: KeyLocks,
    cache: HotChunkCache,
    early: Early,
    lanes: Lanes,
    /// Decides about keys that are absent.
    shown: Shown,
    /// Takes complete images whatever it holds. Never read by clients.
    catching_up: bool,
}

/// An answer of [`Replica::hot`].
pub(crate) struct Hot {
    pub version: ChunkVer,
    pub data: Bytes,
    /// Of `data`, if it is known.
    pub crc: Option<u32>,
}

/// A part of a value for a reply. A slow client must not keep much more in
/// memory than it asked for. Small parts are copied into the reply anyway.
fn part_of(value: &Bytes, range: Range<usize>) -> Bytes {
    let part = value.slice(range);
    if part.len() >= SHARED_BYTES && 4 * part.len() < value.len() {
        return Bytes::copy_from_slice(&part);
    }
    part
}

/// Where the image of a clean key will come from.
enum Source {
    Memory(Image),
    Disk(Arc<Chunk>),
}

/// What answers all ranges of one key in a batch.
enum Body {
    Whole(Image),
    Part(Part),
}

/// The most image bytes one batch may hold at once when it loads its keys
/// together. Larger batches go to the blocking path, which holds one at a time.
const BATCH_LOAD_BYTES: usize = 4 << 20;

/// Drive all futures on this task and keep their order. `None` once any
/// declines.
async fn all<T>(futures: impl Iterator<Item = impl Future<Output = Option<T>>>) -> Option<Vec<T>> {
    let mut running: Vec<_> = futures.map(|f| (Box::pin(f), None)).collect();
    poll_fn(|context| {
        let mut waiting = false;
        for (future, output) in &mut running {
            if output.is_none() {
                match future.as_mut().poll(context) {
                    Poll::Ready(Some(value)) => *output = Some(value),
                    Poll::Ready(None) => return Poll::Ready(None),
                    Poll::Pending => waiting = true,
                }
            }
        }
        if waiting {
            Poll::Pending
        } else {
            Poll::Ready(Some(()))
        }
    })
    .await?;
    running.into_iter().map(|(_, output)| output).collect()
}

/// A reply with digests ends after so many bytes of images, because reading them
/// has to fit into the time limits for disks and calls.
const DIGEST_BYTES: usize = 16 << 20;

fn check_size(meta: &ChunkMeta) -> Result<()> {
    if meta.len as usize > MAX_IMAGE || meta.id.as_bytes().len() > MAX_KEY {
        return Err(ThreeFsError::new(
            StatusCode::ChecksumMismatch,
            "oversized persisted record",
        ));
    }
    Ok(())
}

fn mismatch(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, message)
}

/// Whether `chunk` was written from exactly these bytes. If they are damaged
/// now, its length and checksum still tell. That lets a replayed write finish
/// instead of blocking the key, and the damage stays as visible as before.
pub(crate) fn same_bytes(chunk: &Chunk, image: &Image) -> Result<bool> {
    let meta = chunk.meta();
    Ok(match intact(fetch(chunk))? {
        Some(bytes) => bytes == image.bytes,
        None => meta.len as usize == image.bytes.len() && meta.checksum == crc32c(&image.bytes),
    })
}

/// What an engine says about a commit of bytes that it could not read back.
fn lost<T>(engine: &ChunkEngine, result: Result<T>) -> Result<T> {
    match result {
        Err(error) if error.code() == StatusCode::Internal && engine.ensure_healthy().is_ok() => {
            Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                format!("unreadable chunk: {}", error.message()),
            ))
        }
        result => result,
    }
}

/// Durably commit what is staged here, given the same published image. Its own
/// bytes may be damaged.
pub(crate) fn commit_image(engine: &ChunkEngine, id: &ChunkId, image: &Image) -> Result<()> {
    match lost(engine, engine.commit(id, image.version)) {
        Err(error) if error.code() == StatusCode::ChecksumMismatch => {
            engine.commit_from(id, image.version, &image.bytes)?;
        }
        result => drop(result?),
    }
    Ok(())
}

fn identical(chunk: &Chunk, image: &Image) -> Result<()> {
    if !same_bytes(chunk, image)? {
        return Err(ThreeFsError::new(
            StatusCode::ChecksumMismatch,
            "different data for the same chunk version",
        ));
    }
    Ok(())
}

/// What a write at this offset could replace completely.
fn covering(offset: u32, len: u32) -> Option<u32> {
    (offset == 0 && len > 0).then_some(len)
}

fn suitable(chunk: &Chunk, prefix: Image, offset: u32, len: u32) -> Option<Outline> {
    value::suits_patch(&prefix, offset, len).then(|| Outline {
        prefix,
        checksum: chunk.meta().checksum,
    })
}

fn engine_patch<'a>(patch: &Patch, changes: &'a [(u32, &'a [u8])]) -> threefs_chunk::Patch<'a> {
    threefs_chunk::Patch {
        base: patch.base,
        base_checksum: patch.base_checksum,
        version: patch.version,
        len: patch.len,
        checksum: patch.sums.checksum,
        changes,
    }
}

/// Whether `chunk` is what this patch made. If its bytes are damaged now, its
/// checksum still tells, as in [`same_bytes`].
fn patched_by(chunk: &Chunk, patch: &Patch) -> Result<bool> {
    let meta = chunk.meta();
    let result = (patch.version, patch.len, patch.sums.checksum);
    if (meta.version, meta.len, meta.checksum) != result {
        return Ok(false);
    }
    Ok(intact(fetch(chunk))?.is_none_or(|bytes| {
        let mut changes = patch.changes.iter();
        changes.all(|(at, data)| bytes[*at as usize..].starts_with(data))
    }))
}

impl Replica {
    pub fn new(engine: Arc<ChunkEngine>, chain: ChainId, epoch: ChainVersion, tail: bool) -> Self {
        Self {
            engine,
            chain,
            epoch,
            tail,
            settles: AtomicBool::new(false),
            locks: KeyLocks::default(),
            cache: HotChunkCache::default(),
            early: Early::default(),
            lanes: Lanes::default(),
            shown: Shown::default(),
            catching_up: false,
        }
    }

    /// Use the floor and the queue of this member. It then answers for absent
    /// keys only once [`Shown::open`] was called.
    pub(crate) fn with_graves(mut self, graves: Arc<Graves>, catching_up: bool) -> Self {
        self.shown = Shown::new(graves);
        self.catching_up = catching_up;
        self
    }

    pub(crate) fn lanes(&self) -> &Lanes {
        &self.lanes
    }

    pub(crate) fn shown(&self) -> &Shown {
        &self.shown
    }

    fn read_response(
        &self,
        packet: &MessagePacket,
        state: ReadState<RawPayload>,
    ) -> Result<MessagePacket> {
        let (version, level) = match &state {
            ReadState::Visible(Some(body), level) => {
                let Reply::Visible(Some(image)) = Reply::decode(&packet.response(body.clone()))?
                else {
                    return Err(mismatch("unexpected read reply"));
                };
                if !value::is_tombstone(&image) {
                    return Ok(packet.response(body.clone()));
                }
                (image.version, level)
            }
            ReadState::Visible(None, level) => (ChunkVer(0), level),
            ReadState::Dirty(floor) => return Reply::Dirty(*floor).packet(packet),
        };
        let reply = match level.absent(version) {
            Some(ChunkVer(0)) => Reply::Visible(None),
            Some(version) => Reply::Visible(Some(value::tombstone(version))),
            None => Reply::Dirty(Some(version).filter(|v| v.get() > 0)),
        };
        reply.packet(packet)
    }

    /// For the last serving replica of a chain with a replica catching up
    /// behind it. It stages like a predecessor, but its local commit is what
    /// makes a write visible. So a dirty key still has its committed value,
    /// provided that no write staged under an earlier epoch is left, and that
    /// no later epoch can serve yet.
    pub(crate) fn settle(&self) {
        debug_assert!(!self.tail);
        self.settles.store(true, Ordering::SeqCst);
    }

    fn settles(&self) -> bool {
        self.settles.load(Ordering::SeqCst)
    }

    pub fn clear_cache(&self) {
        self.cache.clear();
    }

    pub fn handle(&self, packet: MessagePacket) -> Result<MessagePacket> {
        let (chain, epoch, id, request) = Request::decode(&packet)?;
        if (chain, epoch) != (self.chain, self.epoch) {
            return Err(mismatch("wrong chain or routing epoch"));
        }
        let reply = match request {
            Request::Scrub { start } => {
                // The caller concludes that this disk holds these versions. A
                // replica that caught up records that, and after a crash it
                // drops whatever is pending.
                self.engine.flush()?;
                let page = self.clean_page(start.as_ref(), MAX_PAGE)?;
                // Each physical image is dropped before reading the next
                // one. Only summaries live for the duration of the page.
                let rows = page
                    .entries
                    .into_iter()
                    .map(|entry| self.summarize(entry.meta))
                    .collect::<Result<_>>()?;
                Reply::Manifest(Manifest {
                    rows,
                    next: page.next,
                })
            }
            Request::Scan { start, limit } => {
                let page = self.clean_page(start.as_ref(), limit)?;
                Reply::Page {
                    ids: page
                        .entries
                        .into_iter()
                        .map(|entry| entry.meta.id)
                        .collect(),
                    next: page.next,
                }
            }
            Request::Survey { after } => {
                // As for a scrub.
                self.engine.flush()?;
                let start = after.as_ref().map(list::successor);
                let page = self.engine.sync_page(
                    &[],
                    start.as_ref(),
                    usize::from(MAX_SURVEY),
                    SURVEY_BYTES,
                )?;
                let more = page.next.is_some();
                let next = page.entries.last().map(|entry| entry.meta.id.clone());
                let mut rows = Vec::with_capacity(page.entries.len());
                for entry in page.entries {
                    // The engine shows a staged version instead. A key without
                    // another one has nothing that counts yet.
                    if let Some(chunk) = self.committed(&entry.meta.id)? {
                        rows.push((entry.meta.id, chunk.meta().version));
                    }
                }
                Reply::Survey(Survey {
                    rows,
                    next: next.filter(|_| more),
                })
            }
            Request::Digest(keys) => {
                self.engine.flush()?;
                let mut held = Vec::with_capacity(keys.len());
                let mut read = 0;
                for id in &keys {
                    if read >= DIGEST_BYTES {
                        break;
                    }
                    held.push(self.locks.run(id, false, || {
                        let Some(chunk) = self.committed(id)? else {
                            return Ok(None);
                        };
                        check_size(chunk.meta())?;
                        read += chunk.meta().len as usize;
                        Ok(Some((chunk.meta().version, self.digest(&chunk)?)))
                    })?);
                }
                Reply::Digests(held)
            }
            Request::Read => {
                let state = self.locks.run(&id, true, || {
                    self.read_state(&id, self.settles(), |chunk| {
                        self.cache.reply(chunk, self.cache.hit(chunk)).map(Some)
                    })
                })?;
                return self.read_response(&packet, state.expect("read from disk"));
            }
            Request::ReadBatch(ranges) => {
                let body = self.read_batch(&ranges, |id, range| {
                    self.locks.run(id, true, || {
                        self.read_state(id, self.settles(), |chunk| {
                            let hit = self.cache.hit(chunk).map(|hit| Body::Whole(hit.image));
                            let part = || self.cache.read_part(chunk, range).map(Body::Part);
                            Ok(Some(match hit.or_else(part) {
                                Some(body) => body,
                                None => Body::Whole(self.cache.read(chunk)?),
                            }))
                        })
                    })
                })?;
                return Ok(packet.response(body.expect("read from disk")));
            }
            Request::List { query, audit } => self.list(&query, audit)?,
            Request::Inspect => self
                .locks
                .run(&id, true, || self.inspect(&id, false, None))?,
            Request::InspectWrite(len) => self
                .locks
                .run(&id, true, || self.inspect(&id, false, Some(len)))?,
            Request::Outline { offset, len } => self
                .locks
                .run(&id, true, || self.outline(&id, offset, len))?,
            Request::Patch(PatchStep::Resolve, patch) => {
                self.locks.run(&id, true, || self.resolve(&id, &patch))?
            }
            Request::Patch(PatchStep::Forward, _) => {
                return Err(mismatch("forwarding requires a configured successor"));
            }
            Request::Patch(PatchStep::Stage, _) if self.tail => {
                return Err(mismatch("tail requires a publish request"));
            }
            // One that catches up commits what it gets, like an installation.
            Request::Patch(PatchStep::Publish, _) if !self.tail && !self.catching_up => {
                return Err(mismatch("only the tail may publish before commit"));
            }
            Request::Patch(PatchStep::Stage | PatchStep::Publish, patch) => {
                self.locks.run(&id, false, || self.patch(&id, &patch))?
            }
            // Takes no key lock, like `Prepare`.
            Request::Patch(PatchStep::Prepare { attempt }, patch) => {
                self.prepare_patch(&id, attempt, &patch)?
            }
            Request::Assess => self.locks.run(&id, true, || self.assess(&id))?,
            // Exclude cache fills during a scrub, including on CRC failure.
            Request::Verify => self
                .locks
                .run(&id, false, || self.inspect(&id, true, None))?,
            Request::Forward(_) => {
                return Err(mismatch("forwarding requires a configured successor"));
            }
            Request::Stage(_) | Request::Install(_) | Request::Commit(_) if self.tail => {
                return Err(mismatch("tail requires a publish request"));
            }
            Request::Publish(_) if !self.tail => {
                return Err(mismatch("only the tail may publish before commit"));
            }
            Request::Stage(image) | Request::Publish(image) => {
                self.locks
                    .run(&id, false, || self.write(&id, image, false))?
            }
            Request::Install(image) => self
                .locks
                .run(&id, false, || self.write(&id, image, true))?,
            // Takes no key lock, so reads of the key go on meanwhile.
            Request::Prepare { attempt, image } => self.prepare(id, attempt, &image)?,
            Request::Confirm { attempt, version } => self
                .locks
                .run(&id, false, || self.confirm(&id, attempt, version))?,
            Request::Commit(version) => self.locks.run(&id, false, || self.commit(&id, version))?,
            Request::Raise(floor) if self.catching_up => {
                self.shown.graves().set(floor)?;
                Reply::Ack
            }
            Request::Raise(floor) => {
                self.shown.raise(&self.engine, floor, self.tail)?;
                Reply::Ack
            }
            Request::Forget { floor, chunks } => {
                self.shown.forget(&self.engine, floor, &chunks)?;
                Reply::Ack
            }
            Request::Restore(image) => self.locks.run(&id, false, || {
                value::check(&image)?;
                self.engine
                    .commit_from(&id, image.version, &image.bytes)
                    .map(|_| Reply::Ack)
            })?,
        };
        reply.packet(&packet)
    }

    /// Answer entirely from memory, or decline with `None`. Never waits for a
    /// writer, touches a file or copies more than [`INLINE_BYTES`], so an
    /// async worker can call this directly. Includes commits that only change
    /// the index for now. Uses the same key lock, dirty
    /// check and verified images as [`Self::handle`].
    pub(crate) fn handle_resident(&self, packet: &MessagePacket) -> Option<Result<MessagePacket>> {
        if !Request::may_skip_disk(packet) {
            return None;
        }
        self.resident(packet).transpose()
    }

    /// Read from one live value in memory, or decline with `None`, which is
    /// always safe. Follows the same rules as [`Request::ReadBatch`]. Never waits
    /// for anyone.
    pub(crate) fn hot(&self, range: &ReadRange) -> Option<Hot> {
        let state = self.locks.try_shared(&range.id, || {
            self.read_state(&range.id, self.settles(), |chunk| Ok(self.cache.hit(chunk)))
        });
        let Some(Ok(Some(ReadState::Visible(Some(cached), _)))) = state else {
            return None;
        };
        let Ok(Versioned {
            version,
            content: Content::Data(value),
        }) = value::open(&cached.image)
        else {
            return None;
        };
        let start = value.len().min(range.offset as usize);
        let end = value.len().min(start + range.len as usize);
        let whole = end - start == value.len() && value.len() >= SHARED_BYTES;
        Some(Hot {
            version,
            crc: whole.then(|| cached.sum(&value)),
            data: part_of(&value, start..end),
        })
    }

    fn resident(&self, packet: &MessagePacket) -> Result<Option<MessagePacket>> {
        let (chain, epoch, id, request) = Request::decode(packet)?;
        if (chain, epoch) != (self.chain, self.epoch) {
            return Err(mismatch("wrong chain or routing epoch"));
        }
        // A contended key declines exactly like an uncached one.
        let coverage = match request {
            Request::Read => {
                let state = self.locks.try_shared(&id, || {
                    self.read_state(&id, self.settles(), |chunk| {
                        self.cache
                            .hit(chunk)
                            .filter(|hit| hit.is_cheap())
                            .map(|hit| self.cache.reply(chunk, Some(hit)))
                            .transpose()
                    })
                });
                return state
                    .transpose()?
                    .flatten()
                    .map(|state| self.read_response(packet, state))
                    .transpose();
            }
            Request::ReadBatch(ranges) => {
                // A single large result is hardly ever copied.
                let requested = ranges.iter().map(|r| r.len as usize).sum::<usize>();
                if requested > INLINE_BYTES && ranges.len() > 1 {
                    return Ok(None);
                }
                // Descriptors do not count towards the requested lengths.
                let sealed_fit = requested + ranges.len() * MAX_DESCRIPTOR <= INLINE_BYTES;
                let body = self.read_batch(&ranges, |id, _| {
                    self.locks
                        .try_shared(id, || {
                            self.read_state(id, self.settles(), |chunk| {
                                let image = self.cache.hit(chunk).map(|hit| hit.image);
                                let image = image.filter(|i| sealed_fit || !value::is_sealed(i));
                                Ok(image.map(Body::Whole))
                            })
                        })
                        .transpose()
                        .map(Option::flatten)
                })?;
                return Ok(body.map(|body| packet.response(body)));
            }
            Request::InspectWrite(len) => Some(len),
            Request::Inspect => None,
            Request::Outline { offset, len } => {
                let outline = self.locks.try_shared(&id, || {
                    self.read_state(&id, false, |chunk| {
                        let prefix = self.cache.outline(chunk);
                        Ok(prefix.and_then(|prefix| suitable(chunk, prefix, offset, len)))
                    })
                });
                if let Some(ReadState::Visible(Some(outline), _)) = outline.transpose()?.flatten() {
                    return Reply::Outline(outline).packet(packet).map(Some);
                }
                covering(offset, len)
            }
            Request::Commit(version) => {
                let committed = self.try_commit(&id, version);
                return committed.map(|()| Reply::Ack.packet(packet)).transpose();
            }
            _ => return Ok(None),
        };
        let reply = self
            .locks
            .try_shared(&id, || -> Result<_> {
                let state = self.read_state(&id, false, |chunk| {
                    if let Some(len) = coverage
                        && let Some(prefix) = self.cache.covered(chunk, len)
                    {
                        return Ok(Some(Reply::Covered(prefix)));
                    }
                    let image = self.cache.hit(chunk).map(|hit| hit.image);
                    Ok(image.filter(|i| i.bytes.len() <= INLINE_BYTES).map(|i| {
                        Reply::View(View {
                            committed: Some(i),
                            pending: None,
                        })
                    }))
                })?;
                Ok(match state {
                    Some(ReadState::Visible(reply, _)) => {
                        Some(reply.unwrap_or(Reply::View(View {
                            committed: None,
                            pending: None,
                        })))
                    }
                    // A pending image has to be read back from its extent.
                    _ => None,
                })
            })
            .transpose()?
            .flatten();
        reply.map(|reply| reply.packet(packet)).transpose()
    }

    /// Whether [`Self::handle_direct`] can answer this kind of request.
    pub(crate) fn tries_direct(packet: &MessagePacket) -> bool {
        cfg!(feature = "io-uring") && Request::is_read(packet)
    }

    /// Answer a read whose image is on disk without occupying a thread, or
    /// decline with `None`. Declining is always safe. [`Self::handle`] then
    /// repeats the request and decides what any error means.
    ///
    /// The read takes effect when it finds a clean version under the key lock.
    /// The chunk handle keeps those bytes in place afterwards, so the lock is
    /// not held during the disk read. The caller must keep this replica
    /// admitted until the reply is made.
    pub(crate) async fn handle_direct(&self, packet: &MessagePacket) -> Option<MessagePacket> {
        if !Self::tries_direct(packet) {
            return None;
        }
        let (chain, epoch, id, request) = Request::decode(packet).ok()?;
        if (chain, epoch) != (self.chain, self.epoch) {
            return None;
        }
        match request {
            Request::Read => {
                let ReadState::Visible(Some(Source::Disk(chunk)), level) = self.locate(&id)? else {
                    return None;
                };
                let cached = Cached::encoded(&self.load(&chunk).await?).ok()?;
                self.retain(&chunk, cached.clone());
                let state = ReadState::Visible(Some(cached.into_reply()?), level);
                self.read_response(packet, state).ok()
            }
            Request::ReadBatch(ranges) => {
                let mut spans = BTreeMap::new();
                for range in &ranges {
                    let (start, end) = (range.offset, range.offset + range.len);
                    let span = spans.entry(&range.id).or_insert(start..end);
                    *span = span.start.min(start)..span.end.max(end);
                }
                let mut states = BTreeMap::new();
                let mut missing = Vec::new();
                let mut bytes = 0;
                for (id, span) in spans {
                    let span = span.start as usize..span.end as usize;
                    let state = match self.locate(id)? {
                        ReadState::Visible(Some(Source::Disk(chunk)), level) => {
                            let table = self.cache.table(&chunk);
                            // At most, since a table may decline the span.
                            bytes += chunk.meta().len as usize;
                            missing.push((id, chunk, table, span, level));
                            continue;
                        }
                        ReadState::Visible(Some(Source::Memory(image)), level) => {
                            bytes += image.bytes.len();
                            ReadState::Visible(Some(Body::Whole(image)), level)
                        }
                        ReadState::Visible(None, level) => ReadState::Visible(None, level),
                        ReadState::Dirty(floor) => ReadState::Dirty(floor),
                    };
                    states.insert(id, state);
                }
                if missing.is_empty() || bytes > BATCH_LOAD_BYTES {
                    return None;
                }
                let bodies = missing.iter().map(async |(_, chunk, table, span, _)| {
                    if let Some(table) = table
                        && let Some(part) = table.read_direct(chunk, span).await
                    {
                        return Some(Body::Part(part));
                    }
                    self.load(chunk).await.map(Body::Whole)
                });
                let bodies = all(bodies).await?;
                for ((id, chunk, .., level), body) in missing.into_iter().zip(bodies) {
                    if let Body::Whole(image) = &body {
                        self.retain(&chunk, Cached::plain(image.clone()));
                    }
                    states.insert(id, ReadState::Visible(Some(body), level));
                }
                // Each key is fetched once, for its whole group of ranges.
                let states = RefCell::new(states);
                let body = self
                    .read_batch(&ranges, |id, _| Ok(states.borrow_mut().remove(id)))
                    .ok()??;
                Some(packet.response(body))
            }
            _ => None,
        }
    }

    /// Decide what a read of this key returns. `None` if a writer is active.
    fn locate(&self, id: &ChunkId) -> Option<ReadState<Source>> {
        self.locks
            .try_shared(id, || {
                self.read_state(id, self.settles(), |chunk| {
                    Ok(Some(match self.cache.hit(chunk) {
                        Some(hit) => Source::Memory(hit.image),
                        None => Source::Disk(Arc::clone(chunk)),
                    }))
                })
            })?
            .ok()?
    }

    /// Like [`load`], with the same checks, but declines a damaged image.
    async fn load(&self, chunk: &Arc<Chunk>) -> Option<Image> {
        faults::read(chunk).ok()?;
        let image = Image {
            version: chunk.meta().version,
            bytes: chunk.read_direct().await?.into(),
        };
        value::check(&image).ok()?;
        Some(image)
    }

    /// Cache an image that was read without the lock, unless the key changed or
    /// is busy. A scrub holds the lock exclusively, so none lands during one.
    fn retain(&self, chunk: &Arc<Chunk>, cached: Cached) {
        let id = &chunk.meta().id;
        self.locks.try_shared(id, || {
            if self
                .engine
                .get(id)
                .is_ok_and(|now| Arc::ptr_eq(&now, chunk))
            {
                self.cache.loaded(chunk, cached);
            }
        });
    }

    fn clean_page(&self, start: Option<&ChunkId>, limit: u16) -> Result<SyncPage> {
        let page = self
            .engine
            .sync_page(&[], start, usize::from(limit), 1 << 20)?;
        // Maintenance requires a clean cut even for pending-only keys
        // that have not reached the authoritative tail.
        if page.entries.iter().any(|entry| entry.pending) {
            return Err(ThreeFsError::new(
                StatusCode::TransactionConflict,
                "recover pending writes before maintenance",
            ));
        }
        Ok(page)
    }

    fn summarize(&self, meta: ChunkMeta) -> Result<Summary> {
        check_size(&meta)?;
        let digest = self.locks.run(&meta.id, false, || {
            let chunk = self.engine.get(&meta.id)?;
            let current = chunk.meta();
            // Local compaction can change an extent's physical address.
            // A different logical generation invalidates the page.
            if self.engine.pending(&meta.id).is_some()
                || current.version != meta.version
                || current.len != meta.len
                || current.checksum != meta.checksum
            {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "record changed during scrub",
                ));
            }
            self.digest(&chunk)
        })?;
        Ok(Summary {
            id: meta.id,
            version: meta.version,
            digest,
        })
    }

    /// What is on the disk now. The caller has the key to itself.
    fn digest(&self, chunk: &Arc<Chunk>) -> Result<[u8; 32]> {
        let image = intact(self.cache.verify(chunk))?;
        Ok(image.map_or(Summary::DAMAGED, |image| image.digest()))
    }

    fn committed(&self, id: &ChunkId) -> Result<Option<Arc<Chunk>>> {
        match self.engine.get(id) {
            Ok(chunk) => Ok(Some(chunk)),
            Err(err) if err.code() == StatusCode::NotFound => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Decide visibility under the key lock. `load` runs only for a clean
    /// live version and may decline to produce it.
    fn read_state<T>(
        &self,
        id: &ChunkId,
        settle: bool,
        load: impl FnOnce(&Arc<Chunk>) -> Result<Option<T>>,
    ) -> Result<Option<ReadState<T>>> {
        // Return a dirty replica's floor without reading either extent.
        let committed = self.committed(id)?;
        if !settle && self.engine.pending(id).is_some() {
            return Ok(Some(ReadState::Dirty(committed.map(|c| c.meta().version))));
        }
        // The lock keeps the key as it is, so this level fits its state.
        let level = self.shown.level();
        let Some(chunk) = committed else {
            return Ok(Some(ReadState::Visible(None, level)));
        };
        Ok(load(&chunk)?.map(|value| ReadState::Visible(Some(value), level)))
    }

    /// `None` as soon as `fetch` declines a key.
    fn read_batch(
        &self,
        ranges: &[ReadRange],
        fetch: impl Fn(&ChunkId, &Range<usize>) -> Result<Option<ReadState<Body>>>,
    ) -> Result<Option<RawPayload>> {
        let mut encoder = BatchEncoder::new(ranges)?;
        // The coordinator already groups keys. If a peer supplies interleaved
        // IDs, restore its order with compact copies. Never pin a full image
        // for each of many tiny out-of-order results.
        let mut order: Vec<_> = (0..ranges.len()).collect();
        let mut deferred = if ranges.is_sorted_by_key(|r| &r.id) {
            None
        } else {
            order.sort_unstable_by_key(|&i| &ranges[i].id);
            Some(vec![
                ReadPart::Clean {
                    version: None,
                    data: None
                };
                ranges.len()
            ])
        };
        for group in order.chunk_by(|&i, &j| ranges[i].id == ranges[j].id) {
            let spans = group.iter().map(|&i| {
                let start = ranges[i].offset as usize;
                start..start + ranges[i].len as usize
            });
            let span = spans.reduce(|a, b| a.start.min(b.start)..a.end.max(b.end));
            let span = span.expect("a group has a range");
            let Some(state) = fetch(&ranges[group[0]].id, &span)? else {
                return Ok(None);
            };
            // The bytes at hand may start within the value.
            let (version, content, first, total) = match &state {
                ReadState::Visible(Some(Body::Whole(image)), _) => {
                    let Versioned { version, content } = value::open(image)?;
                    let total = match &content {
                        Content::Data(bytes) => bytes.len(),
                        _ => 0,
                    };
                    (Some(version), content, 0, total)
                }
                ReadState::Visible(Some(Body::Part(part)), _) => {
                    let content = Content::Data(part.bytes.clone());
                    (Some(part.version), content, part.start, part.len)
                }
                _ => (None, Content::Absent, 0, 0),
            };
            let (mut version, mut dirty) = (version, None);
            if let ReadState::Dirty(floor) = state {
                dirty = Some(floor);
            } else if let ReadState::Visible(_, level) = &state
                && content == Content::Absent
            {
                match level.absent(version.unwrap_or(ChunkVer(0))) {
                    Some(shown) => version = Some(shown).filter(|v| v.get() > 0),
                    None => dirty = Some(version),
                }
            }
            for &i in group {
                let part = if let Some(floor) = dirty {
                    ReadPart::Dirty(floor)
                } else if let (Content::Sealed(descriptor), Some(version)) = (&content, version) {
                    ReadPart::Sealed {
                        version,
                        descriptor: if deferred.is_some() {
                            Bytes::copy_from_slice(descriptor)
                        } else {
                            descriptor.clone()
                        },
                    }
                } else {
                    let range = &ranges[i];
                    let value = match &content {
                        Content::Data(bytes) => Some(bytes),
                        _ => None,
                    };
                    let data = value.map(|bytes| {
                        let start = total.min(range.offset as usize);
                        let end = total.min(start + range.len as usize);
                        let (start, end) = if start == end {
                            (0, 0)
                        } else {
                            (start - first, end - first)
                        };
                        if deferred.is_some() {
                            Bytes::copy_from_slice(&bytes[start..end])
                        } else {
                            part_of(bytes, start..end)
                        }
                    });
                    ReadPart::Clean { version, data }
                };
                if let Some(parts) = &mut deferred {
                    parts[i] = part;
                } else {
                    encoder.push(&part)?;
                }
            }
        }
        if let Some(parts) = deferred {
            for part in &parts {
                encoder.push(part)?;
            }
        }
        encoder.finish().map(Some)
    }

    // The engine index knows the size of an image but not what it holds.
    // Without a cached header, read it all, unless the query is content with
    // an unverified start.
    fn list(&self, query: &ListQuery, audit: bool) -> Result<Reply> {
        let limit = usize::from(query.limit);
        let (prefix, rows) = (&query.prefix, usize::from(MAX_LIST_ROWS));
        let scan = if query.reverse {
            self.engine
                .sync_page_back(prefix, query.after.as_ref(), rows, LIST_BYTES)?
        } else {
            let start = query.after.as_ref().map(list::successor);
            self.engine
                .sync_page(prefix, start.as_ref(), rows, LIST_BYTES)?
        };
        let settles = self.settles();
        if !settles && scan.entries.iter().take(limit).any(|entry| entry.pending) {
            return self.unsettled(&scan, limit);
        }
        let mut page = ListPage::default();
        let mut selected = 0;
        let mut encoded = 0;
        let mut loaded = 0;
        for entry in &scan.entries {
            let id = &entry.meta.id;
            if selected == limit || encoded >= LIST_BYTES || loaded >= LIST_LOAD_BYTES {
                return Ok(Reply::Listing(page));
            }
            let state = self.locks.run(id, true, || {
                self.read_state(id, settles, |chunk| {
                    let version = chunk.meta().version;
                    if let Some(len) = query.peek {
                        let (state, start) = self.cache.survey(chunk, len as usize, &mut loaded)?;
                        return Ok(Some((version, state, start)));
                    }
                    let state = self.cache.peek(chunk).unwrap_or_else(|| {
                        loaded += chunk.meta().len as usize;
                        intact(load(chunk))?.map_or(Ok(EntryState::Damaged), |image| {
                            value::describe(&image, true)
                        })
                    })?;
                    Ok(Some((version, state, Bytes::new())))
                })
            })?;
            match state {
                Some(ReadState::Visible(Some((version, state, unverified)), level)) => {
                    let counts = query.selects(&state);
                    selected += usize::from(counts);
                    if audit || counts {
                        let row = ListEntry {
                            id: id.clone(),
                            version: match state {
                                // Whoever gave the row a floor may know more.
                                EntryState::Removed => level.absent(version).unwrap_or(version),
                                _ => version,
                            },
                            state,
                            unverified,
                        };
                        encoded += row.encoded_len();
                        page.entries.push(row);
                    }
                }
                Some(ReadState::Visible(None, _)) => {}
                // Staged since the scan.
                _ => return self.unsettled(&scan, limit),
            }
            page.next = Some(id.clone());
        }
        if scan.next.is_none() {
            page.next = None;
        }
        Ok(Reply::Listing(page))
    }

    // Versions committed here never exceed the tail's, so they need no lock. The
    // tail may have forgotten removals up to the floor.
    fn unsettled(&self, scan: &SyncPage, limit: usize) -> Result<Reply> {
        let mut floors = Vec::new();
        for entry in scan.entries.iter().take(limit) {
            if let Some(chunk) = self.committed(&entry.meta.id)?
                && chunk.meta().version > self.shown.graves().floor()
            {
                floors.push((entry.meta.id.clone(), chunk.meta().version));
            }
        }
        Ok(Reply::Unsettled(floors))
    }

    fn inspect(&self, id: &ChunkId, verify: bool, coverage: Option<u32>) -> Result<Reply> {
        let current = self.committed(id)?;
        let pending = self.engine.pending(id);
        // A pending write always needs its full image for replay. Check
        // this under the same key lock that supplied the committed value.
        let coverage = coverage.filter(|_| pending.is_none());
        if let (Some(len), Some(chunk)) = (coverage, &current)
            && let Some(prefix) = self.cache.covered(chunk, len)
        {
            return Ok(Reply::Covered(prefix));
        }
        let committed = current
            .map(|chunk| {
                if verify {
                    self.cache.verify(&chunk)
                } else {
                    self.cache.read(&chunk)
                }
            })
            .transpose()?;
        if let (Some(len), Some(image)) = (coverage, &committed)
            && let Some(prefix) = value::covered_prefix(image, len)?
        {
            return Ok(Reply::Covered(prefix));
        }
        let pending = pending
            .map(|chunk| -> Result<_> {
                Ok(Image {
                    version: chunk.meta().version,
                    bytes: fetch(&chunk)?.into(),
                })
            })
            .transpose()?;
        Ok(Reply::View(View { committed, pending }))
    }

    /// Whether a write can become a patch. Otherwise the reply is what a complete
    /// image takes, so that nobody has to ask again.
    fn outline(&self, id: &ChunkId, offset: u32, len: u32) -> Result<Reply> {
        if self.engine.pending(id).is_none()
            && let Some(chunk) = self.committed(id)?
        {
            let prefix = self.cache.outline(&chunk);
            let prefix = prefix.or_else(|| self.cache.load_outline(&chunk));
            let prefix = match prefix {
                Some(prefix) => Some(prefix),
                None if value::may_suit_patch(chunk.meta().len, len) => {
                    self.cache.read(&chunk)?;
                    self.cache.outline(&chunk)
                }
                None => None,
            };
            if let Some(outline) = prefix.and_then(|p| suitable(&chunk, p, offset, len)) {
                return Ok(Reply::Outline(outline));
            }
        }
        self.inspect(id, false, covering(offset, len))
    }

    /// The committed version, if it is the one that a patch changes.
    fn base(&self, id: &ChunkId, patch: &Patch) -> Result<Option<Arc<Chunk>>> {
        let current = self.committed(id)?;
        Ok(current.filter(|chunk| {
            let meta = chunk.meta();
            (meta.version, meta.checksum) == (patch.base, patch.base_checksum)
        }))
    }

    fn resolve(&self, id: &ChunkId, patch: &Patch) -> Result<Reply> {
        let base = self.base(id, patch)?;
        let Some(base) = base.filter(|_| self.engine.pending(id).is_none()) else {
            return Ok(Reply::Unpatched);
        };
        // A damaged base is for the complete image, or a repair before it.
        let sums = intact(self.cache.resolve(&base, patch))?.flatten();
        Ok(sums.map_or(Reply::Unpatched, Reply::Resolved))
    }

    /// Stage or publish the result of a patch. Every state but that of the
    /// patch's base is left to a comparison with the complete image, except for
    /// a repetition.
    fn patch(&self, id: &ChunkId, patch: &Patch) -> Result<Reply> {
        let staged = self.engine.pending(id);
        if let Some(staged) = &staged {
            if patched_by(staged, patch)? {
                return Ok(Reply::Ack);
            }
            if staged.meta().version != patch.base {
                return Ok(Reply::Unpatched);
            }
            // As for a complete image. The head goes on only after a decision.
            self.commit(id, patch.base)?;
        }
        let Some(base) = self.base(id, patch)? else {
            let current = self.committed(id)?;
            let repeated = current.map(|c| patched_by(&c, patch)).transpose()?;
            return Ok(match repeated {
                Some(true) => Reply::Ack,
                _ => Reply::Unpatched,
            });
        };
        self.early.remove(id);
        let changes = patch.slices();
        let enter = || {
            faults::write(&self.engine, false)?;
            let write = match self.tail || self.catching_up {
                true => ChunkEngine::put_patch,
                false => ChunkEngine::stage_patch,
            };
            write(&self.engine, id.clone(), &engine_patch(patch, &changes))
        };
        let result = match enter() {
            Err(e) if e.code() == StatusCode::NoSpace && self.early.clear() => enter(),
            result => result,
        };
        // Writing the chunk whole again can find damage in the base.
        let Some(chunk) = intact(result.map_err(|error| self.explain(error)))? else {
            return Ok(Reply::Unpatched);
        };
        self.cache
            .remember(&chunk, self.cache.patched(&base, patch));
        Ok(Reply::Ack)
    }

    fn prepare_patch(&self, id: &ChunkId, attempt: u64, patch: &Patch) -> Result<Reply> {
        let base = self.base(id, patch)?;
        let Some(base) = base.filter(|_| self.engine.pending(id).is_none()) else {
            return Ok(Reply::Unpatched);
        };
        let changes = patch.slices();
        let data = faults::write(&self.engine, false).and_then(|()| {
            self.engine
                .prepare_patch(id, &engine_patch(patch, &changes))
        });
        let data = data.map_err(|error| self.explain(error))?;
        let retained = self.cache.patched(&base, patch);
        self.early.add(Arrival {
            attempt,
            data,
            retained,
        });
        Ok(Reply::Ack)
    }

    // Never uses the cache, which may still hold the bytes of either image.
    fn assess(&self, id: &ChunkId) -> Result<Reply> {
        let staged = self.engine.pending(id);
        let current = self.committed(id)?;
        let pending = staged.as_ref().map(|c| intact(load(c))).transpose()?;
        if let (Some(chunk), Some(None)) = (&staged, &pending) {
            return Ok(Reply::DamagedIntent {
                committed: current.map(|c| c.meta().version),
                intent: Stamp::of(chunk.meta()),
            });
        }
        let pending = pending.flatten();
        let Some(chunk) = current else {
            return Ok(Reply::View(View {
                committed: None,
                pending,
            }));
        };
        Ok(match intact(load(&chunk))? {
            None => Reply::Damaged {
                version: chunk.meta().version,
                pending,
            },
            committed => Reply::View(View { committed, pending }),
        })
    }

    fn write(&self, id: &ChunkId, image: Image, install: bool) -> Result<Reply> {
        value::check(&image)?;
        self.shown.graves().bury(id, &image);
        self.shown
            .graves()
            .accepting(|limit| self.accept(id, image, install, limit))
    }

    fn accept(&self, id: &ChunkId, image: Image, install: bool, limit: Limit) -> Result<Reply> {
        let staged = self.engine.pending(id);
        if let Some(staged) = &staged
            && !install
            && image.version > staged.meta().version
            && Shown::follows(Some(staged), image.version, limit)?
        {
            // The head writes the next version only once this one is decided.
            // It got our commit, but a crash here undid it after we compared
            // with the head and before the answer arrived there.
            self.commit(id, staged.meta().version)?;
        } else if let Some(staged) = staged {
            // A late forward can arrive after resync's clean preflight.
            // Even a byte-identical install must not bypass reverse commit
            // order and leave a dirty middle without a head intent.
            if install || staged.meta().version != image.version {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "resolve pending version before another update",
                ));
            }
            identical(&staged, &image)?;
            if self.tail {
                commit_image(&self.engine, id, &image)?;
            }
            return Ok(Reply::Ack);
        }

        let current = self.committed(id)?;
        let previous = current.as_ref().map_or(0, |c| c.meta().version.get());
        let incoming = image.version.get();
        if let Some(existing) = &current
            && incoming == previous
        {
            identical(existing, &image)?;
            if install && intact(load(existing))?.is_none() {
                // The sender has seen that this copy is damaged.
                self.engine.commit_from(id, image.version, &image.bytes)?;
            }
            return Ok(Reply::Ack);
        }
        // Repair may skip a prefix of committed versions. Ordinary updates
        // must form an unbroken sequence beginning at one, without wrapping.
        // A new value may skip those that the chain has forgotten.
        let follows = install || Shown::follows(current.as_deref(), image.version, limit)?;
        if incoming <= previous || !follows {
            return Err(mismatch("invalid chunk version progression"));
        }
        self.early.remove(id);
        let enter = || {
            // A full disk still takes the removal of a chunk, as it makes room.
            let reserve = previous > 0 && value::is_tombstone(&image);
            faults::write(&self.engine, reserve)?;
            let write = match (self.tail || install, reserve) {
                (true, false) => ChunkEngine::put,
                (true, true) => ChunkEngine::put_from_reserve,
                (false, false) => ChunkEngine::stage,
                (false, true) => ChunkEngine::stage_from_reserve,
            };
            write(&self.engine, id.clone(), image.version, &image.bytes)
        };
        let chunk = match enter() {
            // Early images must not make the disk full.
            Err(e) if e.code() == StatusCode::NoSpace && self.early.clear() => enter(),
            result => result,
        }
        .map_err(|error| self.explain(error))?;
        // Already durable. A staged image stays unreachable until its commit.
        self.cache.written(&chunk, &image);
        Ok(Reply::Ack)
    }

    /// A log that could not grow is a failed disk, not a full one.
    fn explain(&self, error: ThreeFsError) -> ThreeFsError {
        if error.code() == StatusCode::NoSpace && self.engine.ensure_healthy().is_err() {
            return ThreeFsError::new(StatusCode::Unavailable, error.message());
        }
        error
    }

    /// Whether `version` is the next one of a key without a write in progress.
    /// Anything else needs a comparison with the complete image.
    fn follows(&self, id: &ChunkId, version: ChunkVer, limit: Limit) -> Result<bool> {
        let current = self.committed(id)?;
        Ok(
            self.engine.pending(id).is_none()
                && Shown::follows(current.as_deref(), version, limit)?,
        )
    }

    fn prepare(&self, id: ChunkId, attempt: u64, image: &Image) -> Result<Reply> {
        value::check(image)?;
        self.shown.graves().bury(&id, image);
        let accept = |limit| self.follows(&id, image.version, limit);
        if !self.shown.graves().accepting(accept)? {
            return Err(not_prepared());
        }
        let data = faults::write(&self.engine, false)
            .and_then(|()| self.engine.prepare(id, image.version, &image.bytes));
        let data = data.map_err(|error| self.explain(error))?;
        let retained = Retained::of(image, |bytes| data.block_sums(bytes));
        self.early.add(Arrival {
            attempt,
            data,
            retained,
        });
        Ok(Reply::Ack)
    }

    fn confirm(&self, id: &ChunkId, attempt: u64, version: ChunkVer) -> Result<Reply> {
        let arrival = self.early.find(id, attempt, version);
        let Some(Arrival { data, retained, .. }) = arrival else {
            return Err(not_prepared());
        };
        let chunk = self.shown.graves().accepting(|limit| {
            if !self.follows(id, version, limit)? {
                return Err(not_prepared());
            }
            if self.tail {
                self.engine.put_prepared(data)
            } else {
                self.engine.stage_prepared(data)
            }
        })?;
        self.cache.remember(&chunk, retained);
        Ok(Reply::Ack)
    }

    /// [`Self::commit`] for the usual case, in which nothing touches the disk.
    fn try_commit(&self, id: &ChunkId, version: ChunkVer) -> Option<()> {
        if self.tail || self.settles() {
            return None;
        }
        let commit = || self.engine.try_commit_deferred(id, version);
        self.locks.try_alone(id, commit)?.map(drop)
    }

    fn commit(&self, id: &ChunkId, version: ChunkVer) -> Result<Reply> {
        if self
            .committed(id)?
            .is_some_and(|c| c.meta().version == version)
        {
            return Ok(Reply::Ack);
        }
        if self.tail
            || self
                .engine
                .pending(id)
                .is_none_or(|c| c.meta().version != version)
        {
            return Err(mismatch("commit does not match a staged version"));
        }
        if self.settles() {
            // This commit is what makes the write visible. One from before
            // `settle` may be deferred. If a crash revives it, no read of the
            // key is answered here until the head has finished it again.
            lost(&self.engine, self.engine.commit(id, version))?;
        } else {
            lost(&self.engine, self.engine.commit_deferred(id, version))?;
        }
        Ok(Reply::Ack)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::SURVEY_BYTES;
    use std::fs;
    use std::os::unix::fs::FileExt;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;

    const CHAIN: ChainId = ChainId(3);
    const EPOCH: ChainVersion = ChainVersion(12);

    struct Disk(PathBuf);

    impl Disk {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let root =
                std::env::temp_dir().join(format!("threefs-replica-{}-{n}", std::process::id()));
            fs::create_dir(&root).unwrap();
            Self(root)
        }

        fn open(&self, tail: bool) -> Replica {
            Replica::new(
                Arc::new(ChunkEngine::open(&self.0).unwrap()),
                CHAIN,
                EPOCH,
                tail,
            )
        }
    }

    impl Drop for Disk {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn update(previous: Option<&Image>, op: crate::Mutation) -> Image {
        update_from(1, previous, op)
    }

    fn update_from(channel: u16, previous: Option<&Image>, op: crate::Mutation) -> Image {
        use crate::{RequestId, value};
        use threefs_core::{ChannelId, ChannelSeqNum, ClientId, FeatureFlags};

        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(channel),
            sequence: ChannelSeqNum(previous.map_or(1, |v| u64::from(v.version.get()) + 1)),
        };
        let value::Outcome::Update(image) =
            value::apply(previous, request, &op, FeatureFlags::DEFAULT).unwrap()
        else {
            unreachable!()
        };
        image
    }

    /// Only a commit that nothing else decided has to be durable by itself.
    #[test]
    fn a_commit_is_deferred_unless_it_makes_the_write_visible() -> Result<()> {
        for settles in [false, true] {
            let disk = Disk::new();
            let log = disk.0.join("metadata.wal");
            let replica = disk.open(false);
            if settles {
                replica.settle();
            }
            run(&replica, Request::Stage(image(1, b"new")))?;
            assert_eq!(run(&replica, Request::Commit(ChunkVer(1)))?, Reply::Ack);
            let visible = Reply::Visible(Some(image(1, b"new")));
            assert_eq!(run(&replica, Request::Read)?, visible);
            let crashed = fs::read(&log)?;
            // A scrub vouches for what it reports.
            run(&replica, Request::Scrub { start: None })?;
            let scrubbed = fs::read(&log)?;
            assert_eq!(crashed == scrubbed, settles);
            drop(replica);
            for (bytes, durable) in [(crashed, settles), (scrubbed, true)] {
                fs::write(&log, bytes)?;
                let replica = disk.open(false);
                let id = ChunkId::new([1]);
                assert_eq!(replica.engine.get(&id).is_ok(), durable);
                assert_eq!(replica.engine.pending(&id).is_none(), durable);
            }
        }
        Ok(())
    }

    fn image(version: u32, bytes: &'static [u8]) -> Image {
        let mut image = update(
            None,
            crate::Mutation::Write {
                offset: 0,
                data: Bytes::from_static(bytes),
            },
        );
        image.version = ChunkVer(version);
        image
    }

    fn range(key: u8, offset: u32, len: u32) -> ReadRange {
        ReadRange {
            id: ChunkId::new([key]),
            offset,
            len,
        }
    }

    fn run(replica: &Replica, request: Request) -> Result<Reply> {
        let msg = request.packet(CHAIN, EPOCH, &ChunkId::new([1]), 100)?;
        Reply::decode(&replica.handle(msg)?)
    }

    /// Every answer to a small read, from whole images or from blocks, on both
    /// paths, against a plain copy of the values.
    #[tokio::test]
    async fn partial_reads_match_whole_ones_across_versions() -> Result<()> {
        let disk = Disk::new();
        let config = threefs_chunk::EngineConfig {
            max_chunk: 1 << 20,
            regions: 17,
        };
        let engine = Arc::new(ChunkEngine::open_with_config(&disk.0, config)?);
        let r = Replica::new(engine, CHAIN, EPOCH, false);
        let mut seed = 7_u64;
        let mut below = |limit: usize| {
            seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
            (seed >> 33) as usize % limit
        };
        let mut images: Vec<Option<Image>> = vec![None; 3];
        let mut values = vec![Bytes::new(); 3];
        let mut hits = 0;
        for round in 0..40 {
            for k in 0..3 {
                if round > 0 && below(3) > 0 {
                    continue;
                }
                let value = vec![below(256) as u8; 90_000 + below(300_000)];
                let mut value: Vec<u8> = value;
                for at in (0..value.len()).step_by(97) {
                    value[at] = below(256) as u8;
                }
                values[k] = value.into();
                let next = update(images[k].as_ref(), crate::Mutation::Put(values[k].clone()));
                let id = ChunkId::new([k as u8]);
                for request in [Request::Stage(next.clone()), Request::Commit(next.version)] {
                    r.handle(request.packet(CHAIN, EPOCH, &id, 1)?)?;
                }
                images[k] = Some(next);
            }
            if round % 5 == 4 {
                r.clear_cache();
            }
            for _ in 0..30 {
                let ranges: Vec<_> = (0..1 + below(4))
                    .map(|_| {
                        let most = if below(4) == 0 { 60_000 } else { 9000 };
                        let len = 1 + below(most);
                        range(below(3) as u8, below(400_000) as u32, len as u32)
                    })
                    .collect();
                let whole = range(below(3) as u8, 0, crate::MAX_VALUE as u32);
                for range in ranges.iter().chain([&whole]) {
                    let k = usize::from(range.id.as_bytes()[0]);
                    let Some(hot) = r.hot(range) else {
                        continue;
                    };
                    hits += 1;
                    let start = values[k].len().min(range.offset as usize);
                    let end = values[k].len().min(start + range.len as usize);
                    assert_eq!(Some(hot.version), images[k].as_ref().map(|i| i.version));
                    assert_eq!(hot.data, values[k].slice(start..end));
                    assert!(hot.crc.is_none_or(|crc| crc == crc32c(&hot.data)));
                    assert_eq!(hot.crc.is_some(), range == &whole);
                }
                // For the next round.
                if below(4) == 0 {
                    send(&r, &whole.id, Request::ReadBatch(vec![whole.clone()]))?;
                }
                let packet =
                    Request::ReadBatch(ranges.clone()).packet(CHAIN, EPOCH, &ranges[0].id, 9)?;
                let blocking = r.handle(packet.clone())?;
                let mut replies = vec![blocking];
                replies.extend(r.handle_direct(&packet).await);
                replies.extend(r.handle_resident(&packet).transpose()?);
                for reply in replies {
                    let Reply::Batch(parts) = Reply::decode(&reply)? else {
                        panic!("not a batch");
                    };
                    for (range, part) in ranges.iter().zip(parts) {
                        let k = usize::from(range.id.as_bytes()[0]);
                        let value = &values[k];
                        let start = value.len().min(range.offset as usize);
                        let end = value.len().min(start + range.len as usize);
                        let expected = ReadPart::Clean {
                            version: images[k].as_ref().map(|image| image.version),
                            data: Some(value.slice(start..end)),
                        };
                        assert!(part == expected, "round {round}: {range:?}");
                    }
                }
            }
        }

        // Small reads do not touch the rest of the chunk, so damage there does
        // not matter to them. Damage in their own block always does.
        r.clear_cache();
        let id = ChunkId::new([0]);
        let small = |offset| {
            let request = Request::ReadBatch(vec![range(0, offset, 100)]);
            r.handle(request.packet(CHAIN, EPOCH, &id, 9)?)
        };
        small(0)?;
        r.cache.forget_images();
        let chunk = r.engine.get(&id)?;
        let slot = r.engine.config().offset(chunk.meta().position);
        let extents = fs::File::options()
            .write(true)
            .open(disk.0.join("extents.bin"))?;
        let byte = values[0][50_000] ^ 1;
        extents.write_all_at(&[byte], slot + 50_000 + 200)?;
        extents.write_all_at(&[byte], slot + 50_000)?;
        small(0)?;
        small(80_000)?;
        for _ in 0..3 {
            assert_eq!(
                small(49_900).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        assert!(hits > 100, "{hits}");
        Ok(())
    }

    #[tokio::test]
    async fn forwarding_survives_lost_publication_and_lost_reply() -> Result<()> {
        use crate::forward::{Successor, handle};
        use std::future::ready;
        use threefs_core::NodeId;
        use threefs_net::{SimConfig, SimNetwork};

        let a = Disk::new();
        let b = Disk::new();
        let middle = a.open(false);
        let tail = Arc::new(b.open(true));
        let net = SimNetwork::new(42, SimConfig::default())?;
        let link = net.bind(NodeId(2), |_| unreachable!())?;
        let server = Arc::clone(&tail);
        net.bind(NodeId(3), move |packet| server.handle(packet))?;
        let next = Successor {
            peer: NodeId(3),
            tail: true,
            early: None,
            transport: link,
        };
        let local = |p| ready(middle.handle(p));
        let id = ChunkId::new([1]);
        let data = image(1, b"new");
        let op = Request::Forward(data.clone());
        let packet = op.packet(CHAIN, EPOCH, &id, 123)?;

        // A raw endpoint, a missing successor, or a stale epoch cannot stage.
        for rejected in [
            middle.handle(packet.clone()),
            handle::<threefs_net::SimTransport, _, _>(None, packet.clone(), local).await,
            handle(
                Some(&next),
                op.packet(CHAIN, ChainVersion(11), &id, 124)?,
                local,
            )
            .await,
        ] {
            assert_eq!(rejected.unwrap_err().code(), StatusCode::VersionMismatch);
        }
        assert_eq!(run(&middle, Request::Read)?, Reply::Visible(None));

        // First lose the publication. Next deliver it and lose its reply.
        for (from, to, visible) in [(2, 3, None), (3, 2, Some(data.clone()))] {
            net.partition(NodeId(from), NodeId(to));
            let err = handle(Some(&next), packet.clone(), local)
                .await
                .unwrap_err();
            assert_eq!(err.code(), StatusCode::TimedOut);
            assert_eq!(run(&middle, Request::Read)?, Reply::Dirty(None));
            assert_eq!(run(&tail, Request::Read)?, Reply::Visible(visible));
            net.heal(NodeId(from), NodeId(to));
        }

        // A retry may fill the missing commit or replay an already clean hop.
        for _ in 0..2 {
            let response = handle(Some(&next), packet.clone(), local).await?;
            assert!(response.header.is_response_to(&packet.header));
            assert_eq!(Reply::decode(&response)?, Reply::Ack);
            for replica in [&middle, &tail] {
                assert_eq!(
                    run(replica, Request::Read)?,
                    Reply::Visible(Some(data.clone()))
                );
            }
        }
        Ok(())
    }

    #[test]
    fn a_wrong_role_or_invalid_value_cannot_publish() -> Result<()> {
        for tail in [true, false] {
            let disk = Disk::new();
            let r = disk.open(tail);
            let next = image(1, b"next");
            let wrong = if tail {
                Request::Stage(next)
            } else {
                Request::Publish(next)
            };
            assert_eq!(
                run(&r, wrong).unwrap_err().code(),
                StatusCode::VersionMismatch
            );
            let bad = Image {
                version: ChunkVer(1),
                bytes: Bytes::from_static(b"bad"),
            };
            let op = if tail {
                Request::Publish(bad)
            } else {
                Request::Stage(bad)
            };
            assert_eq!(
                run(&r, op).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
            assert_eq!(r.engine.used_slots(), 0);
        }
        Ok(())
    }

    /// What only the tail or nobody can answer is left to the usual way.
    #[test]
    fn only_a_settled_live_value_is_hot() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let id = ChunkId::new([1]);
        let hot = || {
            r.hot(&range(1, 0, 100))
                .map(|hot| (hot.version.get(), hot.data))
        };
        assert_eq!(hot(), None);
        let first = update(None, crate::Mutation::Put("one".into()));
        send(&r, &id, Request::Stage(first.clone()))?;
        assert_eq!(hot(), None);
        send(&r, &id, Request::Commit(ChunkVer(1)))?;
        assert_eq!(hot(), Some((1, "one".into())));
        let held = r.locks.run(&id, false, || Ok(hot()))?;
        assert_eq!(held, None, "waits for nobody");

        let second = update(Some(&first), crate::Mutation::Put("two".into()));
        send(&r, &id, Request::Stage(second.clone()))?;
        assert_eq!(hot(), None, "a write is in progress");
        // The last serving replica may answer, if it still has the old image.
        r.settle();
        assert!(hot().is_none_or(|hot| hot == (1, "one".into())));
        send(&r, &id, Request::Commit(ChunkVer(2)))?;
        assert_eq!(hot(), Some((2, "two".into())));

        let mut last = second;
        for (change, version) in [
            (crate::Mutation::Seal("description".into()), 3),
            (crate::Mutation::Remove, 4),
        ] {
            last = update(Some(&last), change);
            send(&r, &id, Request::Stage(last.clone()))?;
            send(&r, &id, Request::Commit(ChunkVer(version)))?;
            assert_eq!(hot(), None);
        }
        Ok(())
    }

    fn send(r: &Replica, id: &ChunkId, request: Request) -> Result<Reply> {
        Reply::decode(&r.handle(request.packet(CHAIN, EPOCH, id, 100)?)?)
    }

    /// Send the request while a write of the key holds its lock, and finish that
    /// write once the request waits for it.
    fn across_a_write(r: &Replica, id: &ChunkId, new: &Image, request: Request) -> Result<Reply> {
        std::thread::scope(|scope| {
            let (_, reply) = r.locks.run(id, false, || {
                let reply = scope.spawn(|| run(r, request));
                // The map, this write and the request.
                while Arc::strong_count(&r.locks.0.lock().unwrap()[id]) < 3 {
                    std::thread::yield_now();
                }
                Ok((r.write(id, new.clone(), true)?, reply))
            })?;
            reply.join().unwrap()
        })
    }

    #[test]
    fn a_key_that_changes_meanwhile_fails_a_scrub_but_no_digest() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let keys = [1, 2, 3].map(|n| ChunkId::new([n]));
        for id in &keys {
            send(&r, id, Request::Install(image(1, b"one")))?;
        }
        let two = image(2, b"two");
        let scrub = across_a_write(&r, &keys[1], &two, Request::Scrub { start: None });
        assert_eq!(scrub.unwrap_err().code(), StatusCode::TransactionConflict);

        let (one, three) = (image(1, b"one"), image(3, b"three"));
        let digest = Request::Digest(keys.to_vec());
        let held = across_a_write(&r, &keys[1], &three, digest)?;
        let old = Some((ChunkVer(1), one.digest()));
        let new = Some((ChunkVer(3), three.digest()));
        assert_eq!(held, Reply::Digests(vec![old, new, old]));
        Ok(())
    }

    #[test]
    fn a_survey_passes_over_pending_and_missing_keys() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let id = |n: u16| ChunkId::new(n.to_be_bytes());
        let survey = |after: Option<ChunkId>| {
            let Reply::Survey(page) = run(&r, Request::Survey { after }).unwrap() else {
                panic!("expected a survey")
            };
            page
        };
        assert_eq!((survey(None).rows, survey(None).next), (vec![], None));
        // A page with nothing but keys that were never committed, then others.
        for n in 0..MAX_SURVEY {
            send(&r, &id(n), Request::Stage(image(1, b"one")))?;
        }
        for n in [MAX_SURVEY, MAX_SURVEY + 1] {
            send(&r, &id(n), Request::Install(image(1, b"one")))?;
        }
        send(&r, &id(MAX_SURVEY), Request::Stage(image(2, b"two")))?;
        let first = survey(None);
        assert_eq!(first.rows, []);
        assert_eq!(first.next, Some(id(MAX_SURVEY - 1)));
        // The key that a page ends with may be gone when the next one is read.
        let gone = first.next.clone().unwrap();
        r.engine.discard(&gone, ChunkVer(1))?;
        let rest = survey(first.next);
        let row = |n| (id(n), ChunkVer(1));
        assert_eq!(rest.rows, [row(MAX_SURVEY), row(MAX_SURVEY + 1)]);
        assert_eq!(rest.next, None);

        let keys = vec![id(0), gone, id(MAX_SURVEY)];
        let held = Some((ChunkVer(1), image(1, b"one").digest()));
        let digests = run(&r, Request::Digest(keys))?;
        assert_eq!(digests, Reply::Digests(vec![None, None, held]));
        Ok(())
    }

    #[test]
    fn dirty_replay_and_repair_never_lose_a_pending_update() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let first = image(1, b"one");
        let second = image(2, b"two");
        for (chain, epoch) in [(CHAIN, ChainVersion(11)), (ChainId(2), EPOCH)] {
            let msg =
                Request::Stage(first.clone()).packet(chain, epoch, &ChunkId::new([1]), 100)?;
            assert_eq!(
                r.handle(msg).unwrap_err().code(),
                StatusCode::VersionMismatch
            );
        }
        assert_eq!(r.engine.used_slots(), 0);
        assert!(run(&r, Request::Stage(second.clone())).is_err());
        assert_eq!(run(&r, Request::Stage(first.clone()))?, Reply::Ack);
        drop(r);

        let r = disk.open(false);
        assert_eq!(run(&r, Request::Stage(first.clone()))?, Reply::Ack);
        assert!(run(&r, Request::Stage(image(1, b"other"))).is_err());
        assert!(run(&r, Request::Install(second.clone())).is_err());
        assert!(run(&r, Request::Commit(ChunkVer(2))).is_err());
        assert_eq!(
            run(&r, Request::Inspect)?,
            Reply::View(View {
                committed: None,
                pending: Some(first)
            })
        );
        assert_eq!(run(&r, Request::Commit(ChunkVer(1)))?, Reply::Ack);
        run(&r, Request::Stage(second.clone()))?;
        // A duplicated acknowledgement must not commit the next write.
        run(&r, Request::Commit(ChunkVer(1)))?;
        assert!(r.engine.pending(&ChunkId::new([1])).is_some());
        assert_eq!(
            run(&r, Request::Install(second.clone()))
                .unwrap_err()
                .code(),
            StatusCode::TransactionConflict
        );
        assert_eq!(run(&r, Request::Read)?, Reply::Dirty(Some(ChunkVer(1))));
        run(&r, Request::Commit(ChunkVer(2)))?;
        run(&r, Request::Install(second.clone()))?;
        assert_eq!(
            run(&r, Request::Inspect)?,
            Reply::View(View {
                committed: Some(second),
                pending: None
            })
        );
        run(&r, Request::Install(image(5, b"five")))?;
        assert!(run(&r, Request::Install(image(4, b"four"))).is_err());
        assert_eq!(r.engine.used_slots(), 1);
        Ok(())
    }

    #[test]
    fn early_images_change_nothing_and_give_way_to_real_writes() -> Result<()> {
        let disk = Disk::new();
        let config = threefs_chunk::EngineConfig {
            max_chunk: 4096,
            regions: 2,
        };
        let engine = Arc::new(ChunkEngine::open_with_config(&disk.0, config)?);
        let slots = 256;
        let r = Replica::new(Arc::clone(&engine), CHAIN, EPOCH, true);
        let prepare = |key: u16, attempt, version| -> Result<()> {
            let image = image(version, b"early");
            let id = ChunkId::new(key.to_be_bytes());
            let request = Request::Prepare { attempt, image };
            r.handle(request.packet(CHAIN, EPOCH, &id, 1)?).map(drop)
        };
        // A newer attempt replaces the one before. Neither is visible.
        let id = ChunkId::new([1]);
        let first = image(1, b"one");
        let early = |attempt, image| Request::Prepare { attempt, image };
        let confirm = |attempt, version| Request::Confirm {
            attempt,
            version: ChunkVer(version),
        };
        run(&r, early(7, image(1, b"other")))?;
        run(&r, early(8, first.clone()))?;
        assert_eq!(engine.used_slots(), 1);
        assert_eq!(run(&r, Request::Read)?, Reply::Visible(None));
        for wrong in [confirm(7, 1), confirm(8, 2)] {
            assert_eq!(run(&r, wrong).unwrap_err().code(), StatusCode::NotFound);
        }
        run(&r, confirm(8, 1))?;
        assert_eq!(run(&r, Request::Read)?, Reply::Visible(Some(first)));
        // It is used once, and only for the version after the current one.
        for (attempt, version) in [(8, 1), (9, 1), (9, 3)] {
            let ahead = run(&r, early(attempt, image(version, b"late")));
            assert_eq!(ahead.unwrap_err().code(), StatusCode::NotFound);
        }
        // An ordinary write drops what arrived early for its key.
        run(&r, early(10, image(2, b"two")))?;
        run(&r, Request::Publish(image(2, b"two")))?;
        assert!(run(&r, confirm(10, 2)).is_err());
        assert_eq!(
            (engine.used_slots(), engine.get(&id)?.meta().version.get()),
            (1, 2)
        );

        // Abandoned images never fill the disk for others.
        for key in 0..slots as u16 - 1 {
            prepare(key, 1, 1)?;
        }
        assert_eq!(engine.used_slots(), slots);
        assert!(prepare(999, 1, 1).is_err());
        run(&r, Request::Publish(image(3, b"three")))?;
        assert_eq!(engine.used_slots(), 1);
        Ok(())
    }

    /// On every member of a chain, and with and without a separate commit.
    #[test]
    fn a_full_disk_takes_the_removal_of_every_value_and_of_nothing_else() -> Result<()> {
        for tail in [true, false] {
            let disk = Disk::new();
            let config = threefs_chunk::EngineConfig {
                max_chunk: 64 << 10,
                regions: 3,
            };
            let engine = Arc::new(ChunkEngine::open_with_config(&disk.0, config)?);
            let r = Replica::new(Arc::clone(&engine), CHAIN, EPOCH, tail);
            let run = |key: u32, request: Request| {
                let id = ChunkId::new(key.to_be_bytes());
                Reply::decode(&r.handle(request.packet(CHAIN, EPOCH, &id, 100)?)?)
            };
            let write = |key: u32, image: Image| -> Result<()> {
                if tail {
                    return run(key, Request::Publish(image)).map(drop);
                }
                let version = image.version;
                run(key, Request::Stage(image))?;
                run(key, Request::Commit(version)).map(drop)
            };
            let large = image(1, &[7; 60_000]);
            let removed = update(Some(&large), crate::Mutation::Remove);
            let mut count = 0;
            while write(count, large.clone()).is_ok() {
                count += 1;
            }
            assert_eq!(count, 2 * 16 + 2);
            let full = |result: Result<()>| {
                assert_eq!(result.unwrap_err().code(), StatusCode::NoSpace);
            };
            full(write(0, image(2, b"small")));
            // This would take up space and free none.
            let request = crate::RequestId {
                client: threefs_core::ClientId(1),
                channel: threefs_core::ChannelId(1),
                sequence: threefs_core::ChannelSeqNum(1),
            };
            let absent = crate::Guard::Version(ChunkVer(0));
            let (op, flags) = (crate::Mutation::Remove, Default::default());
            let value::Outcome::Update(fence) =
                value::apply_guarded(None, request, absent, &op, flags)?
            else {
                unreachable!()
            };
            full(write(count, fence));
            for key in 0..count {
                write(key, removed.clone())?;
            }
            write(count, large.clone())?;
        }
        Ok(())
    }

    #[test]
    fn the_next_version_proves_that_a_staged_one_was_decided() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        run(&r, Request::Stage(image(1, b"one")))?;
        let refused = [
            Request::Stage(image(3, b"three")),
            Request::Install(image(2, b"two")),
        ];
        for op in refused {
            let error = run(&r, op).unwrap_err();
            assert_eq!(error.code(), StatusCode::TransactionConflict);
        }
        run(&r, Request::Stage(image(2, b"two")))?;
        assert_eq!(
            run(&r, Request::Inspect)?,
            Reply::View(View {
                committed: Some(image(1, b"one")),
                pending: Some(image(2, b"two")),
            })
        );
        Ok(())
    }

    #[test]
    fn interleaved_batch_preserves_order_tombstones_absence_and_eof() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        let first = image(1, b"abcdef");
        let removed = update(Some(&first), crate::Mutation::Remove);
        for (key, image) in [
            (1, first),
            (2, removed),
            (3, image(4, b"")),
            (5, image(3, b"hi")),
        ] {
            r.engine
                .put(ChunkId::new([key]), image.version, &image.bytes)?;
        }
        let request = Request::ReadBatch(vec![
            range(1, 2, 1),
            range(5, 0, 2),
            range(2, 0, 4),
            range(1, 4, 9),
            range(4, 0, 1),
            range(1, 6, 1),
            range(3, 0, 1),
            range(1, 7, 1),
            range(1, 2, 1),
        ]);
        let clean = |version: Option<u32>, data: Option<&'static [u8]>| ReadPart::Clean {
            version: version.map(ChunkVer),
            data: data.map(Bytes::from_static),
        };
        assert_eq!(
            run(&r, request)?,
            Reply::Batch(vec![
                clean(Some(1), Some(b"c")),
                clean(Some(3), Some(b"hi")),
                clean(Some(2), None),
                clean(Some(1), Some(b"ef")),
                clean(None, None),
                clean(Some(1), Some(b"")),
                clean(Some(4), Some(b"")),
                clean(Some(1), Some(b"")),
                clean(Some(1), Some(b"c")),
            ])
        );
        Ok(())
    }

    #[test]
    fn grouped_and_permuted_replies_agree_with_individual_reads() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let first = image(1, b"001122");
        let deleted = update(Some(&first), crate::Mutation::Remove);
        for (id, value) in [(1, first), (2, deleted), (4, image(1, b"abc"))] {
            r.engine
                .put(ChunkId::new([id]), value.version, &value.bytes)?;
        }
        r.engine
            .stage(ChunkId::new([4]), ChunkVer(2), &image(2, b"next").bytes)?;
        let mut ranges = vec![
            range(1, 0, 1),
            range(1, 3, 4),
            range(2, 0, 9),
            range(3, 1, 2),
            range(4, 0, 1),
            range(4, 2, 1),
        ];
        let expected = ranges
            .iter()
            .map(|range| {
                let query =
                    Request::ReadBatch(vec![range.clone()]).packet(CHAIN, EPOCH, &range.id, 7)?;
                let bytes = r.handle(query)?.payload.bytes().clone();
                let request =
                    Request::ReadBatch(vec![range.clone()]).packet(CHAIN, EPOCH, &range.id, 7)?;
                let Reply::Batch(mut parts) = Reply::decode(&request.response(bytes))? else {
                    unreachable!()
                };
                Ok(parts.remove(0))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut parts = expected;
        for _ in 0..ranges.len() {
            let packet =
                Request::ReadBatch(ranges.clone()).packet(CHAIN, EPOCH, &ranges[0].id, 8)?;
            let reference = Reply::Batch(parts.clone()).packet(&packet)?;
            let actual = r.handle(packet)?;
            assert_eq!(actual.encode()?, reference.encode()?);
            ranges.rotate_left(1);
            parts.rotate_left(1);
        }
        Ok(())
    }

    #[test]
    fn batch_rejects_invalid_images_even_past_eof() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        run(&r, Request::Publish(image(1, b"ok")))?;
        // An extent CRC can be valid even when the value header is malformed.
        let mut bytes = image(1, b"bad").bytes.to_vec();
        bytes[5] = 1; // reserved
        let chunk = r.engine.put(ChunkId::new([2]), ChunkVer(1), &bytes)?;
        assert!(r.cache.read(&chunk).is_err());
        let batch = Request::ReadBatch(vec![range(1, 0, 2), range(2, 9, 1)]);
        assert_eq!(
            run(&r, batch).unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        assert!(r.locks.0.lock().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn dirty_read_does_not_access_either_extent_but_scrub_still_does() -> Result<()> {
        let disk = Disk::new();
        let replica = disk.open(false);
        assert_eq!(run(&replica, Request::Read)?, Reply::Visible(None));
        run(&replica, Request::Stage(image(1, b"old")))?;
        assert_eq!(run(&replica, Request::Read)?, Reply::Dirty(None));
        let batch = Request::ReadBatch(vec![range(1, 0, 1), range(1, 8, 1)]);
        assert_eq!(
            run(&replica, batch.clone())?,
            Reply::Batch(vec![ReadPart::Dirty(None); 2])
        );
        run(&replica, Request::Commit(ChunkVer(1)))?;
        run(&replica, Request::Stage(image(2, b"new")))?;
        // Corrupt both versions after staging. Dirty reads should ask the
        // tail, while scrub and recovery must check actual disk contents.
        let file = fs::OpenOptions::new()
            .write(true)
            .open(disk.0.join("extents.bin"))?;
        for slot in 0..2 {
            file.write_all_at(b"!", slot * 4096)?;
        }
        assert_eq!(
            run(&replica, Request::Read)?,
            Reply::Dirty(Some(ChunkVer(1)))
        );
        assert_eq!(
            run(&replica, batch)?,
            Reply::Batch(vec![ReadPart::Dirty(Some(ChunkVer(1))); 2])
        );
        for op in [Request::Verify, Request::Inspect] {
            assert_eq!(
                run(&replica, op).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        Ok(())
    }

    #[test]
    fn cache_tracks_handle_identity_and_scrubbing_rereads_disk() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        let first = image(1, b"one");
        run(&r, Request::Publish(first.clone()))?;
        run(&r, Request::Publish(first.clone()))?;
        let clean = Reply::View(View {
            committed: Some(first),
            pending: None,
        });
        assert_eq!(run(&r, Request::Inspect)?, clean);
        assert_eq!(run(&r, Request::Inspect)?, clean);
        let next = image(2, b"two");
        run(&r, Request::Publish(next.clone()))?;
        assert_eq!(r.engine.used_slots(), 1);
        assert_eq!(
            run(&r, Request::Inspect)?,
            Reply::View(View {
                committed: Some(next),
                pending: None
            })
        );

        let path = disk.0.join("extents.bin");
        let chunk = r.engine.get(&ChunkId::new([1]))?;
        let offset = r.engine.config().offset(chunk.meta().position);
        fs::OpenOptions::new()
            .write(true)
            .open(path)?
            .write_all_at(b"!", offset)?;
        let batch = Request::ReadBatch(vec![range(1, 1, 1)]);
        assert_eq!(
            run(&r, batch.clone())?,
            Reply::Batch(vec![ReadPart::Clean {
                version: Some(ChunkVer(2)),
                data: Some(Bytes::from_static(b"w")),
            }])
        );
        let Reply::Manifest(page) = run(&r, Request::Scrub { start: None })? else {
            panic!("not a manifest");
        };
        assert_eq!(page.rows[0].digest, Summary::DAMAGED);
        for request in [batch, Request::Read, Request::Verify, Request::Inspect] {
            assert_eq!(
                run(&r, request).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn equal_versions_lengths_and_crcs_cannot_hide_divergence() -> Result<()> {
        use crate::{Chain, Mutation, RequestId, value};
        use threefs_core::{ChannelId, ChannelSeqNum, ClientId, FeatureFlags, NodeId};
        use threefs_net::SimNetwork;

        // Equal-length values with the same CRC32C (0x19667885) also have
        // equal CRCs after prepending the same serialized value header.
        let values = [0x2b69_e79a_1db3_0736_u64, 0xbf94_ed5f_c742_a664];
        let net = SimNetwork::new(7, Default::default())?;
        let client = net.bind(NodeId(0), |_| Err(ThreeFsError::unimplemented("client")))?;
        let peers = [NodeId(1), NodeId(2)];
        let chain = Chain::new(CHAIN, EPOCH, peers.to_vec(), client)?;
        let disks = [Disk::new(), Disk::new()];
        let id = ChunkId::new(b"collision");
        let mut checksums = Vec::new();
        for ((disk, value), node) in disks.iter().zip(values).zip(peers) {
            let replica = disk.open(node == peers[1]);
            let write = Mutation::Write {
                offset: 0,
                data: value.to_be_bytes().to_vec().into(),
            };
            let request = RequestId {
                client: ClientId(5),
                channel: ChannelId(0),
                sequence: ChannelSeqNum(1),
            };
            let value::Outcome::Update(image) =
                value::apply(None, request, &write, FeatureFlags::SKIP_DEDUPLICATION)?
            else {
                unreachable!()
            };
            let chunk = replica
                .engine
                .put(id.clone(), image.version, &image.bytes)?;
            checksums.push(chunk.meta().checksum);
            net.bind(node, move |msg| replica.handle(msg))?;
        }
        assert_eq!(checksums[0], checksums[1]);
        assert_eq!(
            chain.verify().await.unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        assert_eq!(
            chain.resync(peers[0]).await.unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        for (node, value) in peers.into_iter().zip(values) {
            assert_eq!(
                chain.read(node, &id).await?.unwrap().as_ref(),
                value.to_be_bytes()
            );
        }
        Ok(())
    }

    #[test]
    fn resident_answers_match_disk_answers_and_never_wait_for_a_writer() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(false);
        let key = |k: u8| ChunkId::new([k]);
        let ask = |request: Request, k: u8| request.packet(CHAIN, EPOCH, &key(k), 9);
        let store = |k: u8, image: &Image| -> Result<()> {
            r.handle(ask(Request::Stage(image.clone()), k)?)?;
            r.handle(ask(Request::Commit(image.version), k)?)?;
            Ok(())
        };
        let first = image(1, b"value");
        let removed = update(Some(&first), crate::Mutation::Remove);
        // One: live. Two: tombstone. Three: dirty. Four: absent.
        for k in 1..=3 {
            store(k, &first)?;
        }
        store(2, &removed)?;
        r.handle(ask(Request::Stage(image(2, b"next")), 3)?)?;

        let requests = |k: u8| {
            [
                Request::Read,
                Request::Inspect,
                Request::InspectWrite(4),
                Request::InspectWrite(5),
                Request::ReadBatch(vec![range(k, 1, 2), range(1, 0, 9)]),
            ]
        };
        let mut answers = Vec::new();
        for k in 1..=4 {
            for request in requests(k) {
                let packet = ask(request.clone(), k)?;
                let resident = r.handle_resident(&packet).transpose()?;
                // Recovery must read a pending extent. Everything else that
                // was just written is answered from memory.
                let recovery =
                    k == 3 && matches!(request, Request::Inspect | Request::InspectWrite(_));
                assert_eq!(resident.is_none(), recovery, "{request:?} on key {k}");
                answers.push((packet, resident));
            }
        }
        r.clear_cache();
        for (packet, resident) in answers {
            let request = Request::decode(&packet)?.3;
            let live = !matches!(packet.payload.bytes()[11], 3 | 4);
            let cold = r.handle_resident(&packet).transpose()?;
            if live {
                assert!(cold.is_none(), "{request:?} must decline without the bytes");
            }
            let reference = r.handle(packet)?;
            for fast in [resident, cold].into_iter().flatten() {
                assert_eq!(fast.encode()?, reference.encode()?, "{request:?}");
            }
            r.clear_cache();
        }

        // Warm key one again. A writer inside its key lock makes the fast
        // path decline at once, while unrelated keys keep making progress.
        r.handle(ask(Request::Read, 1)?)?;
        r.locks.run(&key(1), false, || {
            for request in requests(1) {
                assert!(r.handle_resident(&ask(request, 1)?).is_none());
            }
            store(5, &first)?;
            assert!(r.handle_resident(&ask(Request::Read, 5)?).is_some());
            Ok(())
        })?;
        assert!(r.handle_resident(&ask(Request::Read, 1)?).is_some());
        for (request, epoch) in [(Request::Read, 11), (Request::Inspect, 13)] {
            let stale = request.packet(CHAIN, ChainVersion(epoch), &key(1), 9)?;
            let error = r.handle_resident(&stale).unwrap().unwrap_err();
            assert_eq!(error.code(), StatusCode::VersionMismatch);
        }
        for request in [
            Request::Verify,
            Request::Commit(ChunkVer(1)),
            Request::Scrub { start: None },
        ] {
            assert!(r.handle_resident(&ask(request, 1)?).is_none());
        }
        assert!(r.locks.0.lock().unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn a_sealed_key_never_yields_data_hot_or_cold() -> Result<()> {
        let disk = Disk::new();
        let r = disk.open(true);
        let sealed = update(
            Some(&image(1, b"longer than the descriptor")),
            crate::Mutation::Seal(Bytes::from_static(b"stub")),
        );
        let id = ChunkId::new([1]);
        r.engine
            .put(id.clone(), ChunkVer(1), &image(1, b"longer").bytes)?;
        run(&r, Request::Publish(sealed.clone()))?;
        let part = ReadPart::Sealed {
            version: ChunkVer(2),
            descriptor: Bytes::from_static(b"stub"),
        };
        let view = Reply::View(View {
            committed: Some(sealed.clone()),
            pending: None,
        });
        let small = vec![range(1, 0, 2), range(1, 3, 1)];
        // Interleaved ranges take the path that restores the caller's order.
        let mixed = vec![range(1, 0, 2), range(0, 0, 1), range(1, 3, 1)];
        let absent = ReadPart::Clean {
            version: None,
            data: None,
        };
        let cases = [
            (Request::Read, Reply::Visible(Some(sealed)), true),
            (Request::InspectWrite(4), view.clone(), true),
            (
                Request::InspectWrite(crate::MAX_VALUE as u32),
                view.clone(),
                true,
            ),
            (Request::Inspect, view, true),
            (
                Request::ReadBatch(small),
                Reply::Batch(vec![part.clone(); 2]),
                true,
            ),
            (
                Request::ReadBatch(mixed),
                Reply::Batch(vec![part.clone(), absent, part.clone()]),
                true,
            ),
            // The descriptors might exceed what a worker may copy.
            (
                Request::ReadBatch(vec![range(1, 0, 1); 64]),
                Reply::Batch(vec![part; 64]),
                false,
            ),
        ];
        for (request, expected, resident) in cases {
            let packet = request.packet(CHAIN, EPOCH, &id, 9)?;
            r.clear_cache();
            assert_eq!(Reply::decode(&r.handle(packet.clone())?)?, expected);
            run(&r, Request::Inspect)?;
            run(&r, Request::Read)?;
            assert_eq!(Reply::decode(&r.handle(packet.clone())?)?, expected);
            let hot = r.handle_resident(&packet).transpose()?;
            assert_eq!(hot.is_some(), resident, "{request:?}");
            if let Some(hot) = hot {
                assert_eq!(Reply::decode(&hot)?, expected);
            }
        }
        Ok(())
    }

    #[test]
    fn listings_describe_cached_and_uncached_keys_alike() -> Result<()> {
        let disk = Disk::new();
        let r = Replica::new(
            Arc::new(ChunkEngine::open_with_config(
                &disk.0,
                threefs_chunk::EngineConfig {
                    max_chunk: 1 << 20,
                    regions: 17,
                },
            )?),
            CHAIN,
            EPOCH,
            false,
        );
        let query = |limit, tombstones| Request::List {
            query: ListQuery {
                prefix: Bytes::new(),
                after: None,
                limit,
                tombstones,
                reverse: false,
                peek: None,
            },
            audit: false,
        };
        // The cache keeps only the header of a large written image.
        let large = Bytes::from(vec![7; crate::MAX_VALUE]);
        let first = image(1, b"one");
        let mut expected = Vec::new();
        for (key, op, state) in [
            (
                1,
                crate::Mutation::Put(large),
                EntryState::Live(crate::MAX_VALUE as u32),
            ),
            (2, crate::Mutation::Remove, EntryState::Removed),
            (
                3,
                crate::Mutation::Seal("s".into()),
                EntryState::Sealed("s".into()),
            ),
            (4, crate::Mutation::Put(Bytes::new()), EntryState::Live(0)),
        ] {
            let id = ChunkId::new([key]);
            for image in [first.clone(), update(Some(&first), op)] {
                for request in [
                    Request::Stage(image.clone()),
                    Request::Commit(image.version),
                ] {
                    r.handle(request.packet(CHAIN, EPOCH, &id, 1)?)?;
                }
            }
            expected.push(ListEntry {
                id,
                version: ChunkVer(2),
                state,
                unverified: Bytes::new(),
            });
        }
        let hot = run(&r, query(9, true))?;
        r.clear_cache();
        assert_eq!(run(&r, query(9, true))?, hot);
        let mut page = ListPage {
            entries: expected,
            next: None,
        };
        assert_eq!(hot, Reply::Listing(page.clone()));
        page.entries.remove(1);
        assert_eq!(run(&r, query(9, false))?, Reply::Listing(page.clone()));

        // Rows beyond the page do not make it dirty. A skipped row counts as
        // progress but not towards the limit.
        let pending = Request::Stage(first).packet(CHAIN, EPOCH, &ChunkId::new([5]), 1)?;
        r.handle(pending)?;
        page.entries.truncate(2);
        page.next = Some(ChunkId::new([3]));
        assert_eq!(run(&r, query(2, false))?, Reply::Listing(page));
        assert_eq!(
            run(&r, query(5, false))?,
            Reply::Unsettled((1..5).map(|k| (ChunkId::new([k]), ChunkVer(2))).collect())
        );
        Ok(())
    }

    /// A survey and an ordinary listing agree on intact values, from memory,
    /// from block checksums and from disk alone. They differ only in the damage
    /// that a survey is documented to miss.
    #[test]
    fn surveys_read_little_and_agree_with_whole_listings() -> Result<()> {
        let disk = Disk::new();
        let config = threefs_chunk::EngineConfig {
            max_chunk: 1 << 20,
            regions: 17,
        };
        let engine = Arc::new(ChunkEngine::open_with_config(&disk.0, config)?);
        let r = Replica::new(engine, CHAIN, EPOCH, true);
        let list = |peek| {
            let query = ListQuery {
                prefix: Bytes::new(),
                after: None,
                limit: 256,
                tombstones: true,
                reverse: false,
                peek,
            };
            let request = Request::List {
                query: query.clone(),
                audit: false,
            };
            let Reply::Listing(page) = run(&r, request).unwrap() else {
                panic!("expected a page")
            };
            query.check(&page, false).unwrap();
            page
        };
        let small = SURVEY_BYTES - 100;
        let mut values = Vec::new();
        for len in [0, 1, 4096, small, SURVEY_BYTES, 90_000, crate::MAX_VALUE] {
            values.push(Bytes::from_iter((0..len).map(|i| (i % 251) as u8)));
        }
        // Ordinary receipts, none at all, and more than a peek covers.
        let mut keys = 0;
        let mut sizes = BTreeMap::new();
        for receipts in [1, 0, 40] {
            for value in &values {
                let op = crate::Mutation::Put(value.clone());
                let image = if receipts == 0 {
                    let mut bytes = b"3FV\x01\x01\0\0\0".to_vec();
                    bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
                    bytes.extend_from_slice(value);
                    Image {
                        version: ChunkVer(1),
                        bytes: bytes.into(),
                    }
                } else {
                    let mut image = update(None, op.clone());
                    for channel in 2..=receipts {
                        image = update_from(channel, Some(&image), op.clone());
                    }
                    image
                };
                let id = ChunkId::new([keys]);
                r.engine.put(id.clone(), image.version, &image.bytes)?;
                sizes.insert(id, value.clone());
                keys += 1;
            }
        }
        for op in [crate::Mutation::Remove, crate::Mutation::Seal("s".into())] {
            let image = update(Some(&image(1, b"one")), op);
            r.engine
                .put(ChunkId::new([keys]), image.version, &image.bytes)?;
            keys += 1;
        }
        let survey = |peek: u32| {
            let mut page = list(Some(peek));
            for row in &mut page.entries {
                let start = std::mem::take(&mut row.unverified);
                if let EntryState::Live(len) = row.state {
                    assert_eq!(start, sizes[&row.id][..len.min(peek) as usize]);
                }
            }
            page
        };
        let peeks = [0, 1, 5000, crate::MAX_PEEK];
        let cold = peeks.map(survey);
        assert!(r.cache.is_empty(), "a survey leaves the cache alone");
        let whole = list(None);
        assert_eq!(whole.entries.len(), usize::from(keys));
        assert_eq!(cold, [(); 4].map(|()| whole.clone()));
        for id in sizes.keys() {
            r.cache.read(&r.engine.get(id)?)?;
        }
        assert_eq!(peeks.map(survey), cold);
        r.cache.forget_images();
        assert_eq!(peeks.map(survey), cold);

        // Damage at some position of a large value without receipts.
        let id = ChunkId::new([values.len() as u8 + 5]);
        assert_eq!(sizes[&id].len(), 90_000);
        let state = |peek| {
            let page = list(peek);
            let row = page.entries.into_iter().find(|row| row.id == id).unwrap();
            assert_eq!(row.version, ChunkVer(1));
            row.state
        };
        let extents = fs::File::options()
            .write(true)
            .open(disk.0.join("extents.bin"))?;
        let slot = r.engine.config().offset(r.engine.get(&id)?.meta().position);
        let live = EntryState::Live(90_000);
        extents.write_all_at(&[0xff], slot + 100)?;
        // Block checksums find it, although a survey does not promise that.
        assert_eq!(state(Some(5000)), EntryState::Damaged);
        r.clear_cache();
        assert_eq!(state(Some(5000)), live);
        assert_eq!(state(None), EntryState::Damaged);
        // The length must still agree with the index.
        extents.write_all_at(&[0xff], slot + 11)?;
        assert_eq!(state(Some(5000)), EntryState::Damaged);
        assert_eq!(state(Some(0)), EntryState::Damaged);
        Ok(())
    }

    #[test]
    fn a_page_stops_after_its_share_of_disk_reads() -> Result<()> {
        let disk = Disk::new();
        let config = threefs_chunk::EngineConfig {
            max_chunk: 1 << 20,
            regions: 17,
        };
        let engine = Arc::new(ChunkEngine::open_with_config(&disk.0, config)?);
        let r = Replica::new(engine, CHAIN, EPOCH, true);
        let op = crate::Mutation::Put(vec![1; crate::MAX_VALUE].into());
        let large = update(None, op);
        for key in 0..20 {
            r.engine
                .put(ChunkId::new([key]), large.version, &large.bytes)?;
        }
        let mut after = None;
        let mut sizes = Vec::new();
        loop {
            let query = ListQuery {
                prefix: Bytes::new(),
                after,
                limit: 256,
                tombstones: false,
                reverse: false,
                peek: None,
            };
            let list = Request::List {
                query,
                audit: false,
            };
            let Reply::Listing(page) = run(&r, list)? else {
                panic!("expected a page")
            };
            sizes.push(page.entries.len());
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(sizes, [9, 9, 2]);
        // A survey gets through all of them at once.
        let query = ListQuery {
            prefix: Bytes::new(),
            after: None,
            limit: 256,
            tombstones: false,
            reverse: false,
            peek: Some(crate::MAX_PEEK),
        };
        let list = Request::List {
            query,
            audit: false,
        };
        let Reply::Listing(page) = run(&r, list)? else {
            panic!("expected a page")
        };
        assert_eq!((page.entries.len(), page.next), (20, None));
        Ok(())
    }

    #[test]
    fn key_gates_share_reads_and_reclaim_after_errors() -> Result<()> {
        let locks = KeyLocks::default();
        let key = ChunkId::new([1]);
        locks.run(&key, true, || {
            let gate = locks.0.lock().unwrap()[&key].clone();
            assert!(gate.try_read().is_ok());
            assert!(gate.try_write().is_err());
            locks.run(&ChunkId::new([2]), false, || Ok(()))
        })?;
        let failed: Result<()> = locks.run(&key, false, || {
            let gate = locks.0.lock().unwrap()[&key].clone();
            assert!(gate.try_read().is_err());
            Err(mismatch("expected test failure"))
        });
        assert!(failed.is_err());
        assert!(locks.0.lock().unwrap().is_empty());
        Ok(())
    }

    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    mod direct {
        use super::*;
        use std::task::{Context, Waker};

        fn ask(request: Request, k: u8) -> MessagePacket {
            request.packet(CHAIN, EPOCH, &ChunkId::new([k]), 9).unwrap()
        }

        fn store(r: &Replica, k: u8, image: &Image) {
            r.handle(ask(Request::Stage(image.clone()), k)).unwrap();
            r.handle(ask(Request::Commit(image.version), k)).unwrap();
        }

        /// Forget the bytes everywhere but on disk.
        fn chill(r: &Replica, disk: &Disk) {
            r.clear_cache();
            let file = fs::File::open(disk.0.join("extents.bin")).unwrap();
            file.sync_all().unwrap();
            rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::DontNeed).unwrap();
        }

        fn available(r: &Replica, k: u8) -> bool {
            let works = r.engine.get(&ChunkId::new([k])).unwrap().has_direct_reads();
            if !works {
                eprintln!("skipped, no io_uring");
            }
            works
        }

        fn wait<T>(future: impl Future<Output = T>) -> T {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(future)
        }

        #[test]
        fn answers_match_the_blocking_path_or_decline() {
            let disk = Disk::new();
            let r = disk.open(false);
            let first = image(1, b"value");
            for k in 1..=4 {
                store(&r, k, &first);
            }
            // One and four: live. Two: tombstone. Three: dirty. Five: absent.
            store(&r, 2, &update(Some(&first), crate::Mutation::Remove));
            r.handle(ask(Request::Stage(image(2, b"next")), 3)).unwrap();
            if !available(&r, 1) {
                return;
            }
            let batch =
                |keys: &[u8]| Request::ReadBatch(keys.iter().map(|&k| range(k, 1, 3)).collect());
            for (request, k, answered) in [
                (Request::Read, 1, true),
                (Request::Read, 2, true),
                (Request::Read, 3, false),
                (Request::Read, 5, false),
                (Request::Inspect, 1, false),
                (Request::Verify, 1, false),
                (batch(&[1]), 1, true),
                // Out of order and repeated, over every kind of key.
                (batch(&[4, 1, 3, 1, 5, 2]), 4, true),
                (batch(&[3, 5]), 3, false),
            ] {
                let packet = ask(request.clone(), k);
                chill(&r, &disk);
                let direct = wait(r.handle_direct(&packet));
                assert_eq!(direct.is_some(), answered, "{request:?} on key {k}");
                if let Some(direct) = direct {
                    if matches!(request, Request::Read) {
                        assert!(r.handle_resident(&packet).is_some(), "cached for later");
                    }
                    r.clear_cache();
                    let reference = r.handle(packet).unwrap();
                    assert_eq!(direct.encode().unwrap(), reference.encode().unwrap());
                }
            }
            let stale = Request::Read
                .packet(CHAIN, ChainVersion(11), &ChunkId::new([1]), 9)
                .unwrap();
            assert!(wait(r.handle_direct(&stale)).is_none());
            r.locks
                .run(&ChunkId::new([1]), false, || {
                    r.clear_cache();
                    assert!(wait(r.handle_direct(&ask(Request::Read, 1))).is_none());
                    Ok(())
                })
                .unwrap();
            assert!(r.locks.0.lock().unwrap().is_empty());
        }

        #[test]
        fn a_read_overtaken_by_a_commit_answers_but_is_not_cached() {
            let disk = Disk::new();
            let r = disk.open(false);
            let mut current = image(1, b"value");
            store(&r, 1, &current);
            if !available(&r, 1) {
                return;
            }
            let (packet, mut overtaken) = (ask(Request::Read, 1), 0);
            for _ in 0..50 {
                chill(&r, &disk);
                let before = r.handle(packet.clone()).unwrap();
                chill(&r, &disk);
                let next = update(
                    Some(&current),
                    crate::Mutation::Write {
                        offset: 0,
                        data: Bytes::from_static(b"other"),
                    },
                );
                let mut read = Box::pin(r.handle_direct(&packet));
                let pending = read
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending();
                store(&r, 1, &next);
                if pending {
                    overtaken += 1;
                    let reply = wait(read).expect("the old extent is still pinned");
                    assert_eq!(reply.encode().unwrap(), before.encode().unwrap());
                }
                // Whatever is cached now must be the new version.
                let warm = r.handle(packet.clone()).unwrap();
                r.clear_cache();
                let cold = r.handle(packet.clone()).unwrap();
                assert_eq!(warm.encode().unwrap(), cold.encode().unwrap());
                assert_ne!(warm.encode().unwrap(), before.encode().unwrap());
                current = next;
            }
            assert!(overtaken > 0, "every read finished at once");
        }

        #[test]
        fn an_extent_that_holds_no_image_declines_and_is_not_cached() {
            let disk = Disk::new();
            let r = disk.open(false);
            let id = ChunkId::new([1]);
            r.engine.put(id, ChunkVer(1), b"not an image").unwrap();
            if !available(&r, 1) {
                return;
            }
            for request in [Request::Read, Request::ReadBatch(vec![range(1, 0, 4)])] {
                let packet = ask(request, 1);
                assert!(wait(r.handle_direct(&packet)).is_none());
                assert!(r.handle_resident(&packet).is_none());
                let error = r.handle(packet).unwrap_err();
                assert_eq!(error.code(), StatusCode::ChecksumMismatch);
            }
        }

        #[test]
        fn a_corrupt_extent_declines_and_the_blocking_path_reports_it() {
            let disk = Disk::new();
            let r = disk.open(false);
            store(&r, 1, &image(1, b"value"));
            if !available(&r, 1) {
                return;
            }
            chill(&r, &disk);
            let file = fs::File::options()
                .write(true)
                .open(disk.0.join("extents.bin"))
                .unwrap();
            file.write_all_at(b"X", 9).unwrap();
            chill(&r, &disk);
            let packet = ask(Request::Read, 1);
            assert!(wait(r.handle_direct(&packet)).is_none());
            let error = r.handle(packet).unwrap_err();
            assert_eq!(error.code(), StatusCode::ChecksumMismatch);
        }
    }
}
