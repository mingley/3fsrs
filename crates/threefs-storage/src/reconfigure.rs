//! Taking a replica from one chain version into the next.
//!
//! The argument for safety, given the promises in `membership.rs`:
//!
//! * **One version serves at a time.** A replica that left the chain has lost
//!   its lease before the new version exists. The others drain their old work
//!   and record the new version, and nobody serves it until all of its serving
//!   members have done so.
//! * **The head decides about unfinished writes.** Every replica stages before
//!   its successor hears of a write, and the write becomes visible at the last
//!   serving replica. So if any reader ever saw a write, every surviving
//!   serving replica holds it, staged or committed. If the new head does not
//!   hold it, nobody saw it and it can be dropped. If the head staged it, the
//!   head pushes it through the new chain. That is allowed even if the client
//!   saw an error, because an error leaves the outcome open. The write keeps
//!   its request identity, so a retry finds it.
//! * **Dropping comes first.** A replica takes no new write of a key before it
//!   has compared its own staged image with the head's. Two different images
//!   can therefore never meet under one version.
//!
//! A new tail does not commit what it staged by itself. After a reordering
//! its predecessors may lack that write and would still serve the old value.
//! It waits for the head, which reaches the predecessors first. Reads of such
//! a key fail until then.
//!
//! A replica that catches up receives every new write *before* the last
//! serving replica commits it, so it lacks nothing that anybody has read. In
//! parallel its predecessor lists the keys of both once and settles each with
//! new writes of that key held back. A settled key stays so under this version.
//! Hence one pass is enough whatever clients write, and after an error it goes
//! on where it stopped. A successor that restarts meanwhile still has what it
//! confirmed. If it comes with another disk, the chain gets a new version.
//! Writes staged under an earlier version are the exception. They may have
//! been visible at a tail that is gone, so the copy starts after the head has
//! finished all of them. Removals may have been forgotten in the meantime, see
//! `forget.rs`.

use std::collections::VecDeque;
use std::mem::take;
use std::sync::atomic::Ordering;

use threefs_chunk::ChunkEngine;
use threefs_core::{
    ChunkId, ChunkVer, NodeId, PublicTargetState, Result, StatusCode, ThreeFsError,
};
use threefs_proto::services::{ChainEpoch, EpochAdopted, FinishSync, QueryEpoch};

use crate::cache::load;
use crate::epoch::{Epoch, unavailable};
use crate::list::successor;
use crate::replica::{commit_image, same_bytes};
use crate::wire::{
    Held, Image, MAX_PAGE, MAX_SURVEY, Reply, Request, SURVEY_BYTES, Stamp, Summary,
};

/// What the serving members have in common.
struct Peers {
    /// The least of the largest chunks that they can hold.
    limit: u32,
    /// The lowest and the highest one.
    floors: (ChunkVer, ChunkVer),
}

type Loaded = (Option<([u8; 32], Image)>, Option<ChunkVer>);

fn diverged(id: &ChunkId, reason: &str) -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::ChecksumMismatch,
        format!("{reason} for chunk {:02x?}", id.as_bytes()),
    )
}

/// Run disk work on the engine away from the async workers. The caller owns
/// the target's transition lock, so no newer chain version is active yet.
pub(crate) async fn on_disk<T: Send + 'static>(
    epoch: &Epoch,
    work: impl FnOnce(&ChunkEngine) -> Result<T> + Send + 'static,
) -> Result<T> {
    let engine = std::sync::Arc::clone(&epoch.core.target.engine);
    let health = &epoch.core.target.health;
    health.run(move || work(&engine)).await
}

impl Epoch {
    fn at(&self) -> ChainEpoch {
        ChainEpoch {
            chain: self.core.chain,
            version: self.version(),
        }
    }

    /// Bring this version into service as far as possible. Repeating it is
    /// safe. An error means that something is missing for now.
    pub async fn advance(&self) -> Result<()> {
        self.check()?;
        if !self.joined() {
            let Peers { limit, floors } = self.await_peers().await?;
            if self.core.role == PublicTargetState::Syncing {
                // Every chunk of the chain fits into `limit`, because every
                // serving member holds it.
                let max = self.core.target.engine.config().max_chunk;
                if max < limit {
                    let reason = format!("chunks of up to {max} bytes, but its chain has {limit}");
                    self.core.target.health.fail(&reason);
                    return Err(unavailable(reason));
                }
                // The serving replicas know every write that matters.
                on_disk(self, |engine| engine.discard_uncommitted_chunks(&[])).await?;
            } else {
                self.coordinator.set_limit(limit as usize);
                self.resolve_staged().await?;
                let (least, most) = floors;
                self.coordinator.floors.start_above(most);
                if least == most {
                    self.show_floor().await;
                } else {
                    *self.uneven.lock().await = self.is_head();
                }
            }
            self.set_joined();
        }
        if self.is_head() && !self.leading() {
            // Not essential. The next regular question will do as well.
            let _ = self.measure().await;
        }
        if self.is_head() && (!self.leading() || self.unfinished.swap(false, Ordering::SeqCst)) {
            if let Err(error) = self.finish_staged().await {
                self.unfinished.store(true, Ordering::SeqCst);
                // A write that a full member refuses holds up its own key
                // only. The next write of that key finishes it first.
                if error.code() == StatusCode::NoSpace {
                    self.set_leading();
                }
                return Err(error);
            }
            self.level_floors().await?;
            self.set_leading();
        }
        if self.core.copies.is_some() && !self.fed.load(Ordering::SeqCst) {
            self.await_inherited().await?;
            self.settle().await;
            if !self.shows_floor().await {
                return Err(unavailable("waiting for the head to level the floors"));
            }
            self.feed_successor().await?;
            self.fed.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// After an interruption, some members may have a higher floor than others.
    async fn level_floors(&self) -> Result<()> {
        let mut uneven = self.uneven.lock().await;
        if *uneven {
            let floor = self.coordinator.floors.current();
            self.coordinator.level(&self.disk, floor, &[]).await?;
            *uneven = false;
        }
        Ok(())
    }

    /// Forget tombstones after this many microseconds, or never, if this
    /// replica leads the chain. Returns whether there may be more to do right
    /// away.
    pub async fn forget_old(&self, now: u64, age: Option<u64>) -> Result<bool> {
        self.check()?;
        let Some(age) = age else {
            if self.leading() {
                self.level_floors().await?;
            }
            return Ok(false);
        };
        if !self.leading() {
            self.disk.follow(now, age).await?;
            return Ok(false);
        }
        self.level_floors().await?;
        if self.core.route.syncing().is_some() {
            // It accepts old values, so a delayed one could follow a removal
            // that nobody remembers.
            self.disk.follow(now, age).await?;
            return Ok(false);
        }
        let mut uneven = self.uneven.lock().await;
        *uneven = true;
        let more = self.coordinator.forget_old(&self.disk, now, age).await?;
        *uneven = false;
        Ok(more)
    }

    /// No serving member may still answer under an earlier version.
    async fn await_peers(&self) -> Result<Peers> {
        let mut limit = u32::MAX;
        let mut floors = Vec::new();
        if self.core.role == PublicTargetState::Serving {
            limit = self.core.target.engine.config().max_chunk;
            floors.push(self.core.target.graves.floor());
        }
        for peer in self
            .core
            .route
            .serving()
            .filter(|m| m.node != self.core.node)
        {
            let adopted = self.query(peer.node).await?;
            limit = limit.min(adopted.max_chunk);
            floors.push(adopted.floor);
        }
        let least = floors.iter().min().copied().unwrap_or_default();
        let most = floors.iter().max().copied().unwrap_or_default();
        Ok(Peers {
            limit,
            floors: (least, most),
        })
    }

    pub async fn query(&self, node: NodeId) -> Result<EpochAdopted> {
        let query = QueryEpoch { at: self.at() };
        let adopted = self.core.links.ask(node, &query).await?;
        if adopted.version != self.version() {
            let version = adopted.version;
            return Err(unavailable(format!("{node} is at {version}")));
        }
        Ok(adopted)
    }

    /// Find out how much the members can still store. Without an answer from
    /// all of them, the last result stays in use.
    pub async fn measure(&self) -> Result<()> {
        let room = &self.coordinator.room;
        let mark = room.mark();
        let mut rooms = Vec::new();
        for member in self.core.route.serving() {
            rooms.push(self.query(member.node).await?.room);
        }
        room.learn(mark, rooms);
        Ok(())
    }

    /// Compare each staged image with the head and drop those it never had.
    async fn resolve_staged(&self) -> Result<()> {
        let staged = on_disk(self, |engine| Ok(engine.handle_uncommitted_chunks(&[]))).await?;
        if self.core.route.serving().count() == 1 && self.core.copies.is_none() {
            // Head and tail in one. Its commit is the only one required.
            return on_disk(self, move |engine| {
                for meta in staged {
                    engine.commit(&meta.id, meta.version)?;
                }
                Ok(())
            })
            .await;
        }
        if self.core.copies.is_some() {
            *self.inherited.lock().unwrap() =
                staged.iter().map(|m| (m.id.clone(), m.version)).collect();
        }
        if self.is_head() {
            return Ok(());
        }
        let head = self
            .core
            .route
            .serving()
            .next()
            .expect("serving chain")
            .node;
        for meta in staged {
            let (id, version) = (meta.id, meta.version);
            let theirs = self.holding(head, &id).await?;
            if theirs.committed > Some(version) {
                return Err(diverged(&id, "head moved past a staged write"));
            }
            let finished = theirs.committed == Some(version);
            let reference = if !finished {
                theirs.intact.pending.filter(|i| i.version == version)
            } else if theirs.intact.committed.is_some() {
                theirs.intact.committed
            } else {
                // The head's copy is damaged. What it committed was published.
                Some(self.find_published(&id, version).await?)
            };
            let damaged_intent = theirs.damaged_intent;
            on_disk(self, move |engine| {
                let mine = engine
                    .pending(&id)
                    .ok_or_else(|| diverged(&id, "staged write disappeared"))?;
                let same = match &reference {
                    Some(image) => same_bytes(&mine, image)?,
                    None => damaged_intent == Some(Stamp::of(mine.meta())),
                };
                match reference {
                    _ if !same => engine.discard(&id, version),
                    Some(image) if finished => commit_image(engine, &id, &image),
                    _ => Ok(()),
                }
            })
            .await?;
        }
        Ok(())
    }

    /// Find the bytes of a version that the head committed. Published versions
    /// are unique, so any member that committed it has the right ones.
    async fn find_published(&self, id: &ChunkId, version: ChunkVer) -> Result<Image> {
        let others = self.core.route.serving().map(|m| m.node);
        for node in others.filter(|&node| node != self.core.node) {
            let committed = self.holding(node, id).await?.intact.committed;
            if let Some(image) = committed.filter(|image| image.version == version) {
                return Ok(image);
            }
        }
        // Neither proven equal nor safe to drop.
        Err(diverged(id, "head's copy of a staged write is damaged"))
    }

    /// A write staged under an earlier version may have been visible at a tail
    /// that is gone. The head has to finish it before this replica answers
    /// for the key, and before the successor can count as complete.
    async fn await_inherited(&self) -> Result<()> {
        let mut staged = take(&mut *self.inherited.lock().unwrap());
        let left = on_disk(self, move |engine| {
            staged.retain(|(id, version)| {
                engine
                    .pending(id)
                    .is_some_and(|chunk| chunk.meta().version == *version)
            });
            Ok(staged)
        })
        .await?;
        let done = left.is_empty();
        *self.inherited.lock().unwrap() = left;
        if !done {
            return Err(unavailable("waiting for the head to finish earlier writes"));
        }
        Ok(())
    }

    /// Push every write staged at the head through the chain.
    async fn finish_staged(&self) -> Result<()> {
        let staged = on_disk(self, |engine| Ok(engine.handle_uncommitted_chunks(&[]))).await?;
        let mut result: Result<()> = Ok(());
        for meta in staged {
            self.check()?;
            let finished = self.coordinator.recover(&meta.id).await;
            result = match (result, finished) {
                // The others matter more.
                (Err(old), Err(new)) if old.code() == StatusCode::NoSpace => Err(new),
                (result, finished) => result.and(finished),
            };
        }
        result
    }

    /// Copy everything the successor lacks while writes continue, then tell
    /// it. Nobody forgets a removal meanwhile.
    async fn feed_successor(&self) -> Result<()> {
        let to = self.core.route.syncing().expect("syncing successor").node;
        let mut progress = self.feed.lock().await;
        match self.feed(to, &mut progress).await {
            // A server of an older build.
            Err(error) if error.code() == StatusCode::Unimplemented => self.merge(to).await?,
            result => result?,
        }
        // The successor may have a higher one that nobody else has. Keys that it
        // is about to receive can be below that.
        let floor = self.core.target.graves.floor();
        self.order(to, Request::Raise(floor)).await?;
        self.core
            .links
            .ask(to, &FinishSync { at: self.at() })
            .await?;
        *progress = Feed::default();
        Ok(())
    }

    /// Settle every key that either side held when this began. It takes one
    /// pass, whatever clients write in the meantime, because all that they write
    /// under this version reaches the successor before it is committed here. For
    /// the same reason a key stays settled, so after an error this goes on where
    /// it stopped.
    async fn feed(&self, to: NodeId, progress: &mut Feed) -> Result<()> {
        // First, as it frees space that the copies may need. No key that the
        // successor gets from now on is unknown here. Its index takes far less
        // time to list than to fill, so new keys cannot keep this going.
        while !progress.cleared {
            self.check()?;
            let after = progress.after.clone();
            let request = Request::Survey { after };
            let Reply::Survey(page) = self.ask(to, &ChunkId::new(b"_"), request).await? else {
                return Err(unavailable("expected a survey"));
            };
            self.settle_unknown(to, page.rows).await?;
            progress.cleared = page.next.is_none();
            progress.after = page.next;
        }
        while !progress.listed {
            let start = progress.keys.last().map(successor);
            let page = on_disk(self, move |engine| {
                engine.sync_page(&[], start.as_ref(), usize::from(MAX_SURVEY), SURVEY_BYTES)
            })
            .await?;
            progress.listed = page.next.is_none();
            let ids = page.entries.into_iter().map(|entry| entry.meta.id);
            progress.keys.extend(ids);
        }
        while progress.copied < progress.keys.len() {
            self.check()?;
            let keys = &progress.keys[progress.copied..];
            let keys = &keys[..keys.len().min(usize::from(MAX_PAGE))];
            let request = Request::Digest(keys.to_vec());
            let Reply::Digests(held) = self.ask(to, &keys[0], request).await? else {
                return Err(unavailable("expected digests"));
            };
            if held.len() > keys.len() {
                return Err(unavailable("more digests than keys"));
            }
            for (id, held) in keys.iter().zip(held) {
                self.copy(to, id, held).await?;
                progress.copied += 1;
            }
        }
        Ok(())
    }

    /// Like [`Self::feed`], for a successor that only knows scrubs. Both sides
    /// are sorted by key. A scrub fails if a key changes while it reads a page,
    /// and then this begins again, so it needs a quiet moment.
    async fn merge(&self, to: NodeId) -> Result<()> {
        let mut theirs = Remote::default();
        let mut start = None;
        loop {
            let page = on_disk(self, move |engine| {
                engine.sync_page(&[], start.as_ref(), usize::from(MAX_PAGE), 1 << 20)
            })
            .await?;
            for entry in page.entries {
                let id = entry.meta.id;
                while let Some(row) = theirs.next_before(self, to, Some(&id)).await? {
                    self.settle_unknown(to, vec![(row.id, row.version)]).await?;
                }
                let row = theirs.take(&id);
                let held = row.map(|row| (row.version, row.digest));
                self.copy(to, &id, held).await?;
            }
            start = page.next;
            if start.is_none() {
                break;
            }
        }
        while let Some(row) = theirs.next_before(self, to, None).await? {
            self.settle_unknown(to, vec![(row.id, row.version)]).await?;
        }
        Ok(())
    }

    /// Look for keys at the successor that are not known here. Each was either
    /// written since it was listed, or this chain has removed and forgotten it
    /// while the successor was away.
    async fn settle_unknown(&self, to: NodeId, rows: Vec<(ChunkId, ChunkVer)>) -> Result<()> {
        let unknown = on_disk(self, move |engine| {
            let mut rows = rows;
            rows.retain(|(id, _)| engine.get(id).is_err());
            Ok(rows)
        })
        .await?;
        let floor = self.core.target.graves.floor();
        let (forgotten, strange): (Vec<_>, Vec<_>) = unknown
            .into_iter()
            .partition(|(_, version)| *version <= floor);
        for (id, _) in strange {
            self.settle_strange(&id).await?;
        }
        for chunks in forgotten.chunks(usize::from(MAX_PAGE)) {
            self.check()?;
            // New versions are above the floor. So this has no effect if the
            // next write of a key has arrived there, and is necessary if that
            // write never does.
            let chunks = chunks.to_vec();
            self.order(to, Request::Forget { floor, chunks }).await?;
        }
        Ok(())
    }

    /// A version that only the successor seems to have. It may be ahead by a
    /// write in progress.
    async fn settle_strange(&self, id: &ChunkId) -> Result<()> {
        let gates = self.core.copies.as_ref().expect("feeding replica");
        let _key = gates.lock(id).await;
        self.check()?;
        let key = id.clone();
        let known = on_disk(self, move |engine| {
            Ok(engine.get(&key).is_ok() || engine.pending(&key).is_some())
        })
        .await?;
        if !known {
            return Err(diverged(id, "unknown data at the successor"));
        }
        Ok(())
    }

    /// Send a request without a key of its own to the successor.
    async fn order(&self, to: NodeId, request: Request) -> Result<()> {
        match self.ask(to, &ChunkId::new(b"_"), request).await? {
            Reply::Ack => Ok(()),
            _ => Err(unavailable("invalid acknowledgement of the successor")),
        }
    }

    async fn copy(&self, to: NodeId, id: &ChunkId, held: Held) -> Result<()> {
        // Excludes forwarded writes of this key, so an old image can never
        // follow a newer one.
        let gates = self.core.copies.as_ref().expect("feeding replica");
        let _key = gates.lock(id).await;
        self.check()?;
        let mut mine = self.load(id).await;
        if mine
            .as_ref()
            .is_err_and(|error| error.code() == StatusCode::ChecksumMismatch)
        {
            // Another replica may have it, even the one that catches up.
            self.repair(id).await?;
            mine = self.load(id).await;
        }
        let (committed, pending) = mine?;
        // A key without a committed version only has a write in progress. It
        // reaches the successor when the head completes it.
        let Some((digest, image)) = committed else {
            return Ok(());
        };
        let mut known = held;
        if pending.is_some() || known.is_some_and(|(version, _)| version > image.version) {
            // An interrupted write may have reached the successor already.
            let theirs = self.holding(to, id).await?;
            let intact = theirs.intact.committed;
            let digest = intact.map_or(Summary::DAMAGED, |image| image.digest());
            known = theirs.committed.map(|version| (version, digest));
        }
        match known {
            Some((version, Summary::DAMAGED)) if version == image.version => {
                self.send_copy(to, id, image).await
            }
            Some((version, theirs)) if version == image.version => {
                if theirs != digest {
                    return Err(diverged(id, "different data at the successor"));
                }
                Ok(())
            }
            Some((version, _)) if version > image.version => {
                if pending != Some(version) {
                    return Err(diverged(id, "newer data at the successor"));
                }
                Ok(())
            }
            _ => self.send_copy(to, id, image).await,
        }
    }

    async fn send_copy(&self, to: NodeId, id: &ChunkId, image: Image) -> Result<()> {
        match self.ask(to, id, Request::Install(image)).await? {
            Reply::Ack => Ok(()),
            _ => Err(unavailable("invalid copy acknowledgement")),
        }
    }

    /// The committed image of a key with its digest, and the version of a
    /// write in progress.
    async fn load(&self, id: &ChunkId) -> Result<Loaded> {
        let id = id.clone();
        on_disk(self, move |engine| {
            let committed = match engine.get(&id) {
                Ok(chunk) => {
                    let image = load(&chunk)?;
                    Some((image.digest(), image))
                }
                Err(error) if error.code() == StatusCode::NotFound => None,
                Err(error) => return Err(error),
            };
            Ok((committed, engine.pending(&id).map(|c| c.meta().version)))
        })
        .await
    }
}

/// How far [`Epoch::feed`] has come.
#[derive(Default)]
pub(crate) struct Feed {
    /// The successor's keys up to this one are known here.
    after: Option<ChunkId>,
    cleared: bool,
    /// Our own keys. They share their bytes with the index.
    keys: Vec<ChunkId>,
    listed: bool,
    /// The successor has so many of them.
    copied: usize,
}

/// The index of a successor of an older build, read one page at a time. Rows
/// may be outdated by the time they are used, but only in favour of newer
/// versions.
#[derive(Default)]
struct Remote {
    rows: VecDeque<Summary>,
    next: Option<ChunkId>,
    started: bool,
}

impl Remote {
    /// The next row in front of `limit`, or any row without a limit. Leaves
    /// a row for `limit` itself at the front.
    async fn next_before(
        &mut self,
        epoch: &Epoch,
        at: NodeId,
        limit: Option<&ChunkId>,
    ) -> Result<Option<Summary>> {
        while self.rows.is_empty() && (!self.started || self.next.is_some()) {
            epoch.check()?;
            let start = self.next.take();
            let scrub = Request::Scrub {
                start: start.clone(),
            };
            let packet = scrub.packet(epoch.core.chain, epoch.version(), &ChunkId::new(b"_"), 1)?;
            let reply = epoch.core.links.send(at, packet).await?;
            let Reply::Manifest(page) = Reply::decode(&reply)? else {
                return Err(unavailable("expected an index page"));
            };
            if start.is_some() && page.rows.front().map(|row| &row.id) != start.as_ref() {
                return Err(unavailable("index cursor disappeared"));
            }
            self.started = true;
            self.rows = page.rows;
            self.next = page.next;
        }
        Ok(self
            .rows
            .pop_front_if(|row| limit.is_none_or(|limit| row.id < *limit)))
    }

    fn take(&mut self, id: &ChunkId) -> Option<Summary> {
        self.rows.pop_front_if(|row| row.id == *id)
    }
}
