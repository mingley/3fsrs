//! Forgetting removed chunks completely.
//!
//! A removal leaves a tombstone: the version of the key and the receipts of its
//! writers. Without it a replica that missed the removal could bring the value
//! back, and a new value could reuse old versions. This module replaces all old
//! tombstones of a chain by one number, its *floor*.
//!
//! # What the floor means
//!
//! Every member records a floor on disk. It says: **a key that is not in the
//! index here is absent at the version of the floor.** Also, a tombstone at or
//! below the floor means nothing more than that. Both read as absent, at the
//! higher of the two versions, and a new value starts above it. So dropping
//! such a tombstone changes no answer except for its receipts, and what is left
//! to show is that no older *live* version of the key is still around.
//!
//! # How a chain forgets
//!
//! The head picks tombstones that it has committed and that are old enough. Let
//! F be the highest of their versions, or the old floor if that is higher. Each
//! step begins only after the one before it has succeeded everywhere.
//!
//! 1. From now on the head starts new values above F. It waits for writes that
//!    began earlier.
//! 2. The head raises its own floor to F and finishes the first write of any
//!    value at or below F that is still pending.
//! 3. In the order of the chain, the other members raise theirs. To raise the
//!    floor means to make all earlier commits durable, to accept no new value at
//!    or below F any more, and to record F.
//! 4. From the tail to the head, everyone drops exactly the listed versions.
//!
//! # Why no removed value returns
//!
//! * **On serving members.** The head commits last, so all of them had committed
//!   the tombstones before step 1, durably since step 3, and only then does the
//!   first one drop any. At any instant, also after crashes at any point, each
//!   member holds the tombstone or a floor that covers it, and nothing older.
//! * **From a delayed message.** One of an earlier chain version is refused. One
//!   of this version would have to store a value at or below F for a key that is
//!   absent, which step 3 rules out. Steps 1 and 2 make sure that no write that
//!   is still going on needs that. A delayed step 4 names a version that the key
//!   never has again.
//! * **From a member that was away.** It may hold anything older. It serves only
//!   after its predecessor has compared all keys with it. If the predecessor
//!   lacks a key and its floor covers the version found there, the key was
//!   forgotten, and the returning member drops it. It cannot be a value that the
//!   predecessor should have, because such values are never dropped. Above the
//!   floor it is still an error. Then the member takes over the floor.
//!
//! So a member that is offline does not stop the others from forgetting. One
//! that catches up does: it accepts copies of old values, so a delayed copy could
//! arrive after a removal was forgotten.
//!
//! # Why versions never repeat
//!
//! The version that a key shows never falls, whether it is live, removed or
//! forgotten, no matter which member answers. New values start above the floor
//! of the head. A member that has raised its floor but does not know whether
//! all others have, asks the tail about absent keys. The tail raises last, so
//! nobody shows a floor that some serving member lacks, and every later head
//! starts at least as high. If a chain version begins with different floors,
//! because step 3 was interrupted, then absent keys have no answer until the
//! head has levelled them.
//!
//! Hence guards, block caches and stripes that name a version stay correct for
//! any time. In particular a delayed creation "if still absent at version V"
//! fails once the key was used in between, even if all of that is forgotten.
//!
//! # What time decides
//!
//! Only receipts depend on it. A retry of an unguarded write or removal, which
//! arrives after its key was removed *and* forgotten, is applied again. So the
//! age must exceed the time that clients retry for. Ages count from when this
//! process first saw the tombstone. They start again with it, which only keeps
//! tombstones for longer.
//!
//! # What it costs
//!
//! Members remember their tombstones in a queue, so nothing has to search for
//! them. It holds at most [`MAX_QUEUE`] of them. For more than that, and after a
//! start, a slow walk over the index in small pages finds the rest.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use threefs_chunk::{Chunk, ChunkEngine};
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError};
use threefs_net::Transport;
use tokio::sync::{OwnedRwLockReadGuard, RwLock as Gate};
use tokio::time::timeout;

use crate::Chain;
use crate::cache::{fetch, intact};
use crate::health::Health;
use crate::value;
use crate::wire::{Image, MAX_PAGE, Request};

/// Tombstones in one pass. The next one follows soon if there are more.
const PASS: usize = 16 << 10;
/// Tombstones to remember, with about 32 bytes each.
pub(crate) const MAX_QUEUE: usize = 1 << 20;
/// Keys in one page of the walk, and the bytes to read for one step.
const PAGE: usize = 1024;
const PAGES: usize = 8;
const STEP_BYTES: usize = 4 << 20;
/// A tombstone above this stays. A single key that was written billions of
/// times must not use up the versions of all others.
const MAX_FLOOR: ChunkVer = ChunkVer(1 << 31);
/// How long to wait for earlier writes before trying again later.
const DRAIN: Duration = Duration::from_secs(1);

/// Whether a chunk is a tombstone. A damaged one does not count. Reads only
/// chunks that have the size of one.
pub(crate) fn is_removed(chunk: &Chunk) -> Result<bool> {
    if !value::may_be_tombstone(chunk.meta().len) {
        return Ok(false);
    }
    let bytes = intact(fetch(chunk))?;
    Ok(bytes.is_some_and(|bytes| {
        value::is_tombstone(&Image {
            version: chunk.meta().version,
            bytes: bytes.into(),
        })
    }))
}

type Named = (ChunkId, ChunkVer);
type Save = Box<dyn Fn(ChunkVer) -> Result<()> + Send + Sync>;

#[derive(Default)]
struct Queue {
    /// Seen since the last pass.
    fresh: Vec<Named>,
    /// With the time of the pass that found them in `fresh`.
    aging: VecDeque<(u64, ChunkId, ChunkVer)>,
    /// Where the walk continues, unless it is over.
    walk: Option<Option<ChunkId>>,
    /// Some did not fit.
    lost: bool,
}

impl Queue {
    fn len(&self) -> usize {
        self.fresh.len() + self.aging.len()
    }
}

/// The floor of one member, and the tombstones that it knows of. Outlives the
/// chain versions that the member takes part in.
pub(crate) struct Graves {
    /// On disk.
    floor: AtomicU32,
    /// New values must be above this. Ahead of `floor` while recording it.
    barrier: AtomicU32,
    /// Held shared while accepting a new value, from the check to the end.
    accepting: RwLock<()>,
    save: Save,
    exact: bool,
    /// Someone wants the queue.
    used: AtomicBool,
    queue: Mutex<Queue>,
    forgotten: AtomicU64,
}

impl Default for Graves {
    /// For a chain that never forgets.
    fn default() -> Self {
        Self {
            exact: true,
            ..Self::new(ChunkVer(0), Box::new(|_| Ok(())))
        }
    }
}

/// Which versions a new value can have.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limit {
    above: ChunkVer,
    /// Only the first version above it. Otherwise the head may already have a
    /// higher floor than this member.
    exact: bool,
}

impl Graves {
    /// `save` records another floor durably.
    pub fn new(floor: ChunkVer, save: Save) -> Self {
        Self {
            floor: AtomicU32::new(floor.get()),
            barrier: AtomicU32::new(floor.get()),
            accepting: RwLock::default(),
            save,
            exact: false,
            used: AtomicBool::new(false),
            queue: Mutex::new(Queue {
                walk: Some(None),
                ..Queue::default()
            }),
            forgotten: AtomicU64::new(0),
        }
    }

    pub fn floor(&self) -> ChunkVer {
        ChunkVer(self.floor.load(Ordering::SeqCst))
    }

    /// Run `accept` with the version that a new value has to exceed. No floor
    /// rises past it meanwhile.
    pub fn accepting<T>(&self, accept: impl FnOnce(Limit) -> Result<T>) -> Result<T> {
        let _held = self.accepting.read().unwrap();
        accept(Limit {
            above: ChunkVer(self.barrier.load(Ordering::SeqCst)),
            exact: self.exact,
        })
    }

    pub fn raise(&self, engine: &ChunkEngine, floor: ChunkVer) -> Result<()> {
        if floor > self.floor() {
            self.set(floor)?;
        }
        engine.flush()
    }

    /// May also lower it, for a member that takes over all from another one.
    pub fn set(&self, floor: ChunkVer) -> Result<()> {
        {
            let _alone = self.accepting.write().unwrap();
            self.barrier.store(floor.get(), Ordering::SeqCst);
        }
        if floor != self.floor() {
            (self.save)(floor)?;
            self.floor.store(floor.get(), Ordering::SeqCst);
        }
        Ok(())
    }

    /// Note a tombstone. It need not be committed yet, nor ever.
    pub fn bury(&self, id: &ChunkId, image: &Image) {
        if value::is_tombstone(image) && self.used.load(Ordering::SeqCst) {
            self.remember(id.clone(), image.version);
        }
    }

    fn remember(&self, id: ChunkId, version: ChunkVer) {
        let mut queue = self.queue.lock().unwrap();
        if queue.len() < MAX_QUEUE {
            queue.fresh.push((id, version));
        } else {
            queue.lost = true;
        }
    }

    pub fn forget(&self, engine: &ChunkEngine, chunks: &[Named]) -> Result<()> {
        let count = engine.forget(chunks)?;
        self.forgotten.fetch_add(count as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Tombstones forgotten since the start, and those known at the moment.
    pub fn counts(&self) -> (u64, u64) {
        let waiting = self.queue.lock().unwrap().len();
        (self.forgotten.load(Ordering::Relaxed), waiting as u64)
    }

    /// Walk on through the index, if anything there may be unknown.
    fn explore(&self, engine: &ChunkEngine) -> Result<()> {
        // The walk begins after this and finds everything from before.
        self.used.store(true, Ordering::SeqCst);
        let mut read = 0;
        for _ in 0..PAGES {
            let start = {
                let mut queue = self.queue.lock().unwrap();
                if queue.walk.is_none() && queue.lost && queue.len() < MAX_QUEUE / 2 {
                    queue.lost = false;
                    queue.walk = Some(None);
                }
                let Some(start) = &queue.walk else {
                    return Ok(());
                };
                start.clone()
            };
            let page = engine.sync_page(&[], start.as_ref(), PAGE, 1 << 20)?;
            for entry in page.entries {
                let len = entry.meta.len;
                if entry.pending || !value::may_be_tombstone(len) {
                    continue;
                }
                read += len as usize;
                if let Ok(chunk) = engine.get(&entry.meta.id)
                    && is_removed(&chunk)?
                {
                    self.remember(chunk.meta().id.clone(), chunk.meta().version);
                }
            }
            self.queue.lock().unwrap().walk = page.next.map(Some);
            if read >= STEP_BYTES {
                break;
            }
        }
        Ok(())
    }

    /// Take tombstones out of the queue that are committed here since `age`.
    /// Drops outdated entries, and with `keep` puts the others back at the end.
    fn select(&self, engine: &ChunkEngine, now: u64, age: u64, keep: bool) -> Result<Vec<Named>> {
        let due: Vec<_> = {
            let mut queue = self.queue.lock().unwrap();
            let queue = &mut *queue;
            let fresh = std::mem::take(&mut queue.fresh);
            let stamped = fresh.into_iter().map(|(id, version)| (now, id, version));
            queue.aging.extend(stamped);
            let old = |(since, ..): &(u64, _, _)| now.saturating_sub(*since) >= age;
            let count = queue.aging.iter().take(PASS).take_while(|e| old(e)).count();
            let due = queue.aging.drain(..count).collect();
            if queue.aging.capacity() > 4 * queue.aging.len().max(PASS) {
                queue.aging.shrink_to(2 * queue.aging.len());
            }
            due
        };
        let (mut found, mut back) = (Vec::new(), Vec::new());
        for (since, id, version) in due {
            let committed = match engine.get(&id) {
                Err(error) if error.code() == StatusCode::NotFound => None,
                chunk => Some(chunk?),
            };
            let current = committed.as_ref().map(|chunk| chunk.meta().version);
            if let Some(pending) = engine.pending(&id) {
                if current <= Some(version) && pending.meta().version >= version {
                    back.push((since, id, version));
                }
            } else if current == Some(version)
                && version <= MAX_FLOOR
                && (keep || is_removed(&committed.expect("has a version"))?)
            {
                if keep {
                    back.push((since, id, version));
                } else {
                    found.push((id, version));
                }
            }
        }
        self.queue.lock().unwrap().aging.extend(back);
        Ok(found)
    }

    /// The next pass should try these again. They are old enough.
    fn put_back(&self, chunks: Vec<Named>) {
        let mut queue = self.queue.lock().unwrap();
        for (id, version) in chunks {
            queue.aging.push_front((0, id, version));
        }
    }
}

/// What the floor means for one replica in one chain version.
pub(crate) struct Shown {
    graves: Arc<Graves>,
    /// All serving members have the floor.
    open: AtomicBool,
}

impl Default for Shown {
    /// The floor is zero everywhere.
    fn default() -> Self {
        Self {
            graves: Arc::default(),
            open: AtomicBool::new(true),
        }
    }
}

impl Shown {
    pub fn new(graves: Arc<Graves>) -> Self {
        Self {
            graves,
            open: AtomicBool::new(false),
        }
    }

    pub fn graves(&self) -> &Graves {
        &self.graves
    }

    pub fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
    }

    pub fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    /// Take it after looking up the entry of a key, so that it covers one that
    /// was dropped. The key must not be written in between. Otherwise a version
    /// that it was live at in the meantime could pass for that of its absence.
    pub fn level(&self) -> Level {
        // In this order. A higher floor is never taken for an open one.
        let floor = self.graves.floor();
        let open = self.is_open();
        Level { floor, open }
    }

    /// The last one to raise it knows that all have it.
    pub fn raise(&self, engine: &ChunkEngine, floor: ChunkVer, last: bool) -> Result<()> {
        if !last && floor > self.graves.floor() {
            self.open.store(false, Ordering::SeqCst);
        }
        self.graves.raise(engine, floor)?;
        if last {
            self.open();
        }
        Ok(())
    }

    pub fn forget(&self, engine: &ChunkEngine, floor: ChunkVer, chunks: &[Named]) -> Result<()> {
        if chunks.iter().any(|(_, version)| *version > floor) {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "cannot forget chunks above the floor",
            ));
        }
        if self.graves.floor() == floor {
            self.open();
        }
        self.graves.forget(engine, chunks)
    }

    /// Whether `incoming` may follow what is committed here. `limit` comes from
    /// [`Graves::accepting`].
    pub fn follows(current: Option<&Chunk>, incoming: ChunkVer, limit: Limit) -> Result<bool> {
        let follows = Self::follows_directly(current, incoming, limit);
        if follows || limit.exact {
            return Ok(follows);
        }
        let previous = current.map_or(ChunkVer(0), |chunk| chunk.meta().version);
        let creates = match current {
            Some(current) => is_removed(current)?,
            None => true,
        };
        Ok(match creates {
            true => incoming > previous.max(limit.above),
            false => Self::is_next(current, incoming),
        })
    }

    fn is_next(current: Option<&Chunk>, incoming: ChunkVer) -> bool {
        let previous = current.map_or(0, |chunk| chunk.meta().version.get());
        previous.checked_add(1) == Some(incoming.get())
    }

    /// Whether `incoming` follows for sure. Never reads the disk.
    pub fn follows_directly(current: Option<&Chunk>, incoming: ChunkVer, limit: Limit) -> bool {
        if limit.exact {
            return Self::is_next(current, incoming);
        }
        // The chain may have forgotten versions of an absent key.
        incoming > limit.above && (current.is_none() || Self::is_next(current, incoming))
    }
}

/// The floor of a replica at one instant.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Level {
    floor: ChunkVer,
    open: bool,
}

impl Level {
    /// The version of a key that was found absent at `version`, with zero for no
    /// entry. `None` if only the tail can tell.
    pub fn absent(self, version: ChunkVer) -> Option<ChunkVer> {
        (version > self.floor || self.open).then_some(version.max(self.floor))
    }
}

struct Starts {
    /// New values get higher versions.
    above: ChunkVer,
    /// Held by every write that might create a value.
    running: Arc<Gate<()>>,
    /// Those that began before `above` rose.
    earlier: Vec<Arc<Gate<()>>>,
}

/// Where a head starts new values.
pub(crate) struct Floors(Mutex<Starts>);

impl Default for Floors {
    fn default() -> Self {
        Self(Mutex::new(Starts {
            above: ChunkVer(0),
            running: Arc::default(),
            earlier: Vec::new(),
        }))
    }
}

/// Keep it until the outcome of the write is known.
pub(crate) type Creating = OwnedRwLockReadGuard<()>;

impl Floors {
    pub fn enter(&self) -> (Creating, ChunkVer) {
        let starts = self.0.lock().unwrap();
        let running = Arc::clone(&starts.running).try_read_owned();
        // Someone waits only for those that can no longer be entered.
        (running.expect("open to all"), starts.above)
    }

    pub fn start_above(&self, floor: ChunkVer) {
        let mut starts = self.0.lock().unwrap();
        starts.above = starts.above.max(floor);
    }

    pub fn current(&self) -> ChunkVer {
        self.0.lock().unwrap().above
    }

    async fn raise(&self, floor: ChunkVer) -> Result<()> {
        let (before, earlier) = {
            let mut starts = self.0.lock().unwrap();
            let before = starts.above;
            starts.above = before.max(floor);
            let running = std::mem::take(&mut starts.running);
            starts.earlier.push(running);
            (before, starts.earlier.clone())
        };
        let drained = timeout(DRAIN, async {
            for writes in &earlier {
                drop(writes.write().await);
            }
        });
        let result = drained.await;
        let mut starts = self.0.lock().unwrap();
        if result.is_err() {
            // Otherwise clients would be told a floor that no longer fits.
            starts.above = before;
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "earlier writes are still running",
            ));
        }
        starts
            .earlier
            .retain(|g| !earlier.iter().any(|e| Arc::ptr_eq(e, g)));
        Ok(())
    }
}

/// The state of a key as a new value has to see it.
pub(crate) fn lift(previous: Option<Image>, floor: ChunkVer) -> Option<Image> {
    match previous {
        None if floor.get() > 0 => Some(value::tombstone(floor)),
        Some(image) if image.version < floor && value::is_tombstone(&image) => Some(Image {
            version: floor,
            ..image
        }),
        previous => previous,
    }
}

/// The head's own disk.
pub(crate) struct Disk {
    pub engine: Arc<ChunkEngine>,
    pub health: Arc<Health>,
    pub graves: Arc<Graves>,
}

impl Disk {
    async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce(&ChunkEngine, &Graves) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (engine, graves) = (Arc::clone(&self.engine), Arc::clone(&self.graves));
        self.health.run(move || work(&engine, &graves)).await
    }

    /// Keep the queue in order while someone else decides what to forget.
    pub async fn follow(&self, now: u64, age: u64) -> Result<()> {
        self.run(move |engine, graves| {
            graves.explore(engine)?;
            graves.select(engine, now, age, true).map(drop)
        })
        .await
    }
}

/// First writes of a value at or below the floor that are still pending.
fn unfinished(engine: &ChunkEngine, floor: ChunkVer) -> Result<Vec<ChunkId>> {
    let mut found = Vec::new();
    for meta in engine.handle_uncommitted_chunks(&[]) {
        if meta.version > floor {
            continue;
        }
        let creates = match engine.get(&meta.id) {
            Err(error) if error.code() == StatusCode::NotFound => true,
            chunk => is_removed(&*chunk?)?,
        };
        if creates {
            found.push(meta.id);
        }
    }
    Ok(found)
}

impl<T: Transport> Chain<T> {
    /// Forget tombstones that are committed since `age`, both in microseconds
    /// of the same clock. Call it at the head, while no member catches up, and
    /// not twice at once. Returns whether there may be more to do right away.
    pub(crate) async fn forget_old(&self, disk: &Disk, now: u64, age: u64) -> Result<bool> {
        let chunks = disk
            .run(move |engine, graves| {
                graves.explore(engine)?;
                graves.select(engine, now, age, false)
            })
            .await?;
        if chunks.is_empty() {
            return Ok(false);
        }
        let more = chunks.len() >= PASS / 2;
        let versions = chunks.iter().map(|(_, version)| *version);
        let floor = versions
            .max()
            .expect("not empty")
            .max(self.floors.current());
        let result = self.level(disk, floor, &chunks).await;
        if result.is_err() {
            disk.graves.put_back(chunks);
        }
        result.map(|()| more)
    }

    /// The four steps from the top of this file.
    pub(crate) async fn level(&self, disk: &Disk, floor: ChunkVer, chunks: &[Named]) -> Result<()> {
        self.floors.raise(floor).await?;
        let (head, others) = self.peers().split_first().expect("not empty");
        self.tell(*head, Request::Raise(floor)).await?;
        let pending = disk.run(move |engine, _| unfinished(engine, floor)).await?;
        for id in &pending {
            self.recover(id).await?;
        }
        if !pending.is_empty() {
            let left = disk.run(move |engine, _| unfinished(engine, floor)).await?;
            if !left.is_empty() {
                return Err(ThreeFsError::new(
                    StatusCode::Unavailable,
                    "an earlier write is still pending",
                ));
            }
        }
        let _serving = self.serving().await;
        for &peer in others {
            self.tell(peer, Request::Raise(floor)).await?;
        }
        let mut batches: Vec<_> = chunks.chunks(usize::from(MAX_PAGE)).collect();
        if batches.is_empty() {
            batches.push(&[]);
        }
        for batch in batches {
            for &peer in self.peers().iter().rev() {
                let chunks = batch.to_vec();
                self.tell(peer, Request::Forget { floor, chunks }).await?;
            }
        }
        Ok(())
    }
}
