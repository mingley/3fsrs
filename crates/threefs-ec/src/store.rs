//! Reading and writing values that may be striped.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c};

use tokio::time::Instant;

use crate::chains::{Chains, Change, State, Versioned};
use crate::join::{first, join};
use crate::stripe::{Descriptor, Layout, Nonce, StripeName};
use crate::{EncodingArgs, ReedSolomon};

/// A stripe can be replaced while a reader collects it. Each retry follows a
/// change that really happened, so only constant overwriting can use these up.
const READ_ATTEMPTS: usize = 8;

/// For a fragment whose key is absent, but at another version than expected.
const FRAGMENT_ATTEMPTS: usize = 4;

/// Outcome of an attempt to make a stripe the value of its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sealed {
    /// The key now refers to this stripe.
    Yes,
    /// Another update came first and won. Nothing changed.
    Superseded,
}

/// A stripe whose fragments are all stored, but that no key refers to yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared(Descriptor);

/// A key's value with its version, wherever the bytes are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Value {
    pub version: ChunkVer,
    pub data: Option<Bytes>,
}

fn unavailable(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, reason)
}

fn superseded(error: &ThreeFsError) -> bool {
    error.code() == StatusCode::PreconditionFailed
}

/// Reads replicated and striped keys alike, and writes stripes.
pub struct EcStore<C> {
    chains: C,
    codes: Mutex<HashMap<EncodingArgs, Arc<ReedSolomon>>>,
    /// The version that an absent key last had on a chain. A guess, which saves
    /// a read for each new fragment.
    absent: Mutex<HashMap<ChainId, ChunkVer>>,
    hedge: Option<Hedge>,
}

/// After a chain was slow, how long until another read tries it again.
const AVOID: Duration = Duration::from_secs(10);
/// How long that read waits. A chain that is back answers sooner.
const PROBE: Duration = Duration::from_millis(50);

/// When to stop waiting for a fragment and rebuild it from others.
struct Hedge {
    after: Duration,
    /// Chains that were too slow, with when to try them again.
    slow: Mutex<HashMap<ChainId, Instant>>,
}

impl Hedge {
    /// How long to wait for the chain. None while it is avoided. One caller at
    /// a time tries it again.
    fn patience(&self, chain: ChainId) -> Option<Duration> {
        let mut slow = self.slow.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(retry) = slow.get_mut(&chain) else {
            return Some(self.after);
        };
        let now = Instant::now();
        (now >= *retry).then(|| {
            *retry = now + AVOID;
            PROBE.min(self.after)
        })
    }

    fn note(&self, chain: ChainId, answered: bool) {
        let mut slow = self.slow.lock().unwrap_or_else(PoisonError::into_inner);
        if answered {
            slow.remove(&chain);
        } else {
            slow.insert(chain, Instant::now() + AVOID);
        }
    }
}

impl<C: Chains> EcStore<C> {
    pub fn new(chains: C) -> Self {
        Self {
            chains,
            codes: Mutex::default(),
            absent: Mutex::default(),
            hedge: None,
        }
    }

    /// Rebuild a fragment from others if its chain has not answered after
    /// this time. For chains that wait patiently for a lost server: most
    /// fragments have no other replica. If too few chains answer in time, a
    /// read still waits for as long as they do. Needs a Tokio timer.
    #[must_use]
    pub fn hedged(mut self, after: Duration) -> Self {
        self.hedge = Some(Hedge {
            after,
            slow: Mutex::default(),
        });
        self
    }

    pub fn chains(&self) -> &C {
        &self.chains
    }

    fn code(&self, args: EncodingArgs) -> Result<Arc<ReedSolomon>> {
        let mut codes = self.codes.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(code) = codes.get(&args) {
            return Ok(code.clone());
        }
        let code = Arc::new(ReedSolomon::new(args)?);
        codes.insert(args, code.clone());
        Ok(code)
    }

    /// Store new data as a stripe without replicating it first. Applies only
    /// if the key is still at `expected`. After an error, read the key to learn
    /// the outcome. Fragments of a failed attempt are left for the worker.
    pub async fn write_striped(
        &self,
        source: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        data: &Bytes,
        layout: &Layout,
        unique: u64,
    ) -> Result<Sealed> {
        let stripe = self
            .prepare(source, id, expected, data, layout, unique)
            .await?;
        self.seal(source, id, &stripe).await
    }

    /// The first half of [`Self::write_striped`]: store every fragment. No key
    /// refers to them yet, so this can fail or be cancelled at any point
    /// without an effect on the value.
    pub async fn prepare(
        &self,
        source: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        data: &Bytes,
        layout: &Layout,
        unique: u64,
    ) -> Result<Prepared> {
        let nonce = Nonce::direct(unique);
        let stripe = self.encode(id, expected, data, layout, nonce)?;
        let stored = self.store(source, id, stripe).await;
        if let Err((error, stripe)) = &stored
            && error.code() == StatusCode::NoSpace
        {
            // Do not let failed attempts fill up the chains that have room.
            self.abandon(source, id, stripe).await;
        }
        stored.map_err(|(error, _)| error)
    }

    /// Replace version `base` of a key with a stripe holding the same data.
    pub(crate) async fn convert(
        &self,
        source: ChainId,
        id: &ChunkId,
        base: ChunkVer,
        data: &Bytes,
        layout: &Layout,
    ) -> Result<Sealed> {
        // After a failure the fragments stay. The next attempt has the same
        // names, and another worker may be about to use them.
        let stripe = self.encode(id, base, data, layout, Nonce::conversion(layout))?;
        let stored = self.store(source, id, stripe).await;
        let stripe = stored.map_err(|(error, _)| error)?;
        self.seal(source, id, &stripe).await
    }

    fn encode(
        &self,
        id: &ChunkId,
        base: ChunkVer,
        data: &Bytes,
        layout: &Layout,
        nonce: Nonce,
    ) -> Result<(Descriptor, Vec<Bytes>)> {
        let len = u32::try_from(data.len())
            .map_err(|_| ThreeFsError::new(StatusCode::InvalidArgument, "value too long"))?;
        let fragments = self.code(layout.encoding)?.split(data)?;
        let stripe = Descriptor::new(layout, id, base, nonce, len, &fragments);
        Ok((stripe, fragments))
    }

    /// Returns only after every write has ended.
    async fn store(
        &self,
        source: ChainId,
        id: &ChunkId,
        (stripe, fragments): (Descriptor, Vec<Bytes>),
    ) -> std::result::Result<Prepared, (ThreeFsError, Descriptor)> {
        let name = stripe.name(source, id);
        let writes =
            stripe
                .fragments
                .iter()
                .zip(fragments)
                .enumerate()
                .map(|(index, (placed, bytes))| {
                    let key = name.fragment(index);
                    async move { self.put_fragment(placed.chain, &key, bytes).await }
                });
        // Every fragment must be durable before the key can refer to them.
        let written = join(usize::MAX, writes).await;
        // A full chain matters more to the caller than one that is away.
        let mut errors: Vec<_> = written.into_iter().filter_map(Result::err).collect();
        let full = errors.iter().position(|e| e.code() == StatusCode::NoSpace);
        if errors.is_empty() {
            return Ok(Prepared(stripe));
        }
        Err((errors.swap_remove(full.unwrap_or(0)), stripe))
    }

    /// Remove the fragments of a stripe that will not be sealed, as far as
    /// possible. The worker finds the rest.
    async fn abandon(&self, source: ChainId, id: &ChunkId, stripe: &Descriptor) {
        // Unless an earlier call with the same number has sealed it.
        match self.chains.read(source, id, 0, 0).await {
            Ok(Versioned {
                state: State::Sealed(current),
                ..
            }) if current == stripe.encode() => return,
            Ok(_) => {}
            Err(_) => return,
        }
        self.remove_fragments(source, id, stripe).await;
    }

    async fn remove_fragments(&self, source: ChainId, id: &ChunkId, stripe: &Descriptor) {
        let name = stripe.name(source, id);
        let removals = stripe.fragments.iter().enumerate().map(|(index, placed)| {
            let key = name.fragment(index);
            async move { self.remove_fragment(placed.chain, &key, None).await }
        });
        join(usize::MAX, removals).await;
    }

    /// Make a prepared stripe the value of its key, if the key is still at the
    /// version that it was prepared for.
    pub async fn seal(&self, source: ChainId, id: &ChunkId, stripe: &Prepared) -> Result<Sealed> {
        let Prepared(stripe) = stripe;
        let seal = Change::Seal(stripe.encode());
        let Err(error) = self.chains.update(source, id, stripe.base, seal).await else {
            return Ok(Sealed::Yes);
        };
        // A lost reply, or another worker sealing this very stripe, also counts.
        if let Versioned {
            state: State::Sealed(current),
            ..
        } = self.chains.read(source, id, 0, 0).await?
            && Descriptor::decode(&current)? == *stripe
        {
            return Ok(Sealed::Yes);
        }
        if !superseded(&error) {
            return Err(error);
        }
        // The version has moved on, so nothing can seal this stripe any more.
        // The worker finds whatever this best effort leaves behind.
        self.remove_fragments(source, id, stripe).await;
        Ok(Sealed::Superseded)
    }

    /// Idempotent. A name always stands for the same bytes, so a fragment left
    /// by an earlier attempt is as good as a new one.
    pub(crate) async fn put_fragment(
        &self,
        chain: ChainId,
        key: &ChunkId,
        bytes: Bytes,
    ) -> Result<()> {
        let put = |expected| {
            let bytes = Change::Put(bytes.clone());
            self.chains.update(chain, key, expected, bytes)
        };
        let guess = self.absent.lock().unwrap().get(&chain).copied();
        let mut expected = guess.unwrap_or(ChunkVer(0));
        let mut attempts = 0..FRAGMENT_ATTEMPTS;
        loop {
            let Err(error) = put(expected).await else {
                return Ok(());
            };
            if !superseded(&error) || attempts.next().is_none() {
                return Err(error);
            }
            let found = self.chains.read(chain, key, 0, u32::MAX).await?;
            match found.state {
                State::Absent => {
                    // Absent keys change their version when a chain forgets
                    // removals.
                    expected = found.version;
                    self.absent.lock().unwrap().insert(chain, expected);
                }
                State::Data(old) if old == bytes => return Ok(()),
                _ => {
                    return Err(ThreeFsError::new(
                        StatusCode::ChecksumMismatch,
                        "a fragment name holds different bytes",
                    ));
                }
            }
        }
    }

    /// `listed` is the version to remove if the fragment cannot be read.
    pub(crate) async fn remove_fragment(
        &self,
        chain: ChainId,
        key: &ChunkId,
        listed: Option<ChunkVer>,
    ) -> Result<()> {
        let version = match self.chains.read(chain, key, 0, 0).await {
            Ok(found) if found.state == State::Absent => return Ok(()),
            Ok(found) => found.version,
            Err(error) if error.code() == StatusCode::ChecksumMismatch => listed.ok_or(error)?,
            Err(error) => return Err(error),
        };
        let removed = self.chains.update(chain, key, version, Change::Remove);
        removed.await.map(|_| ())
    }

    /// The whole value.
    pub async fn read(&self, source: ChainId, id: &ChunkId) -> Result<Value> {
        self.read_range(source, id, 0, u32::MAX).await
    }

    /// Up to `len` bytes from `offset`, short at the end of the value.
    pub async fn read_range(
        &self,
        source: ChainId,
        id: &ChunkId,
        offset: u32,
        len: u32,
    ) -> Result<Value> {
        let mut found = self.chains.read(source, id, offset, len).await?;
        for _ in 0..READ_ATTEMPTS {
            let error = match self.open(source, id, &found, offset, len).await {
                Ok(data) => {
                    let version = found.version;
                    return Ok(Value { version, data });
                }
                Err(error) => error,
            };
            // Fragments disappear once their key moves on. A failure counts
            // only if the key still says the same.
            let now = self.chains.read(source, id, offset, len).await?;
            if now == found {
                return Err(error);
            }
            found = now;
        }
        Err(unavailable("value kept changing during the read"))
    }

    async fn open(
        &self,
        source: ChainId,
        id: &ChunkId,
        found: &Versioned,
        offset: u32,
        len: u32,
    ) -> Result<Option<Bytes>> {
        match &found.state {
            State::Absent => Ok(None),
            State::Data(data) => Ok(Some(data.clone())),
            State::Sealed(bytes) => {
                let stripe = Descriptor::decode(bytes)?;
                let end = offset.saturating_add(len).min(stripe.len);
                let range = offset.min(end)..end;
                self.collect(source, id, &stripe, range).await.map(Some)
            }
        }
    }

    async fn collect(
        &self,
        source: ChainId,
        id: &ChunkId,
        stripe: &Descriptor,
        range: Range<u32>,
    ) -> Result<Bytes> {
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let size = stripe.fragment_len();
        let wanted = (range.start / size..range.end.div_ceil(size)).map(|index| {
            let first = index * size;
            let start = range.start.max(first) - first;
            (index as usize, start..range.end.min(first + size) - first)
        });
        let pieces = self
            .fragments(&stripe.name(source, id), stripe, wanted.collect())
            .await?;
        if let [piece] = &pieces[..] {
            return Ok(piece.clone());
        }
        let mut out = BytesMut::with_capacity(range.len());
        for piece in pieces {
            out.extend_from_slice(&piece);
        }
        Ok(out.freeze())
    }

    /// One byte range of one fragment, checked end to end if it is complete.
    async fn fetch(
        &self,
        name: &StripeName,
        stripe: &Descriptor,
        index: usize,
        range: Range<u32>,
        patient: bool,
    ) -> Result<Bytes> {
        let placed = stripe.fragments[index];
        let (key, len) = (name.fragment(index), range.end - range.start);
        let read = self.chains.read(placed.chain, &key, range.start, len);
        let found = match &self.hedge {
            Some(hedge) if !patient => {
                let Some(limit) = hedge.patience(placed.chain) else {
                    return Err(unavailable("the chain was slow a moment ago"));
                };
                let found = tokio::time::timeout(limit, read).await;
                let answered = found.as_ref().is_ok_and(|found| {
                    !found.as_ref().is_err_and(|error| {
                        matches!(error.code(), StatusCode::Unavailable | StatusCode::TimedOut)
                    })
                });
                hedge.note(placed.chain, answered);
                found.map_err(|_| unavailable("no answer in time"))??
            }
            _ => read.await?,
        };
        let State::Data(bytes) = found.state else {
            return Err(unavailable("missing fragment"));
        };
        if bytes.len() != len as usize {
            return Err(unavailable("truncated fragment"));
        }
        check(stripe, index, &bytes)?;
        Ok(bytes)
    }

    /// Fetch pieces of fragments, rebuilding any that cannot be read from the
    /// same bytes of others.
    pub(crate) async fn fragments(
        &self,
        name: &StripeName,
        stripe: &Descriptor,
        wanted: Vec<(usize, Range<u32>)>,
    ) -> Result<Vec<Bytes>> {
        let reads = wanted
            .iter()
            .map(|(index, range)| self.fetch(name, stripe, *index, range.clone(), false));
        let mut pieces = join(usize::MAX, reads).await;
        let lost: Vec<usize> = (0..pieces.len()).filter(|&i| pieces[i].is_err()).collect();
        if !lost.is_empty() {
            let span = lost
                .iter()
                .map(|&i| wanted[i].1.clone())
                .reduce(|a, b| a.start.min(b.start)..a.end.max(b.end))
                .unwrap_or(0..0);
            let missing: Vec<usize> = lost.iter().map(|&i| wanted[i].0).collect();
            // Reuse what already arrived if it covers the bytes needed.
            let at_hand = wanted
                .iter()
                .zip(&pieces)
                .filter_map(|((index, range), piece)| {
                    let piece = piece.as_ref().ok()?;
                    (range.start <= span.start && span.end <= range.end).then(|| {
                        let start = (span.start - range.start) as usize;
                        (*index, piece.slice(start..start + span.len()))
                    })
                });
            let at_hand = at_hand.collect();
            let rebuilt = match self
                .rebuild(name, stripe, &missing, span.clone(), at_hand)
                .await
            {
                Err(error) if self.hedge.is_some() && error.code() == StatusCode::Unavailable => {
                    self.await_enough(name, stripe, &missing, span.clone())
                        .await?
                }
                rebuilt => rebuilt?,
            };
            for (&i, bytes) in lost.iter().zip(rebuilt) {
                let range = &wanted[i].1;
                let start = (range.start - span.start) as usize;
                pieces[i] = Ok(bytes.slice(start..start + range.len()));
            }
        }
        pieces.into_iter().collect()
    }

    /// Rebuild one byte range of the `missing` fragments from any `k` others.
    async fn rebuild(
        &self,
        name: &StripeName,
        stripe: &Descriptor,
        missing: &[usize],
        range: Range<u32>,
        mut at_hand: Vec<(usize, Bytes)>,
    ) -> Result<Vec<Bytes>> {
        let code = self.code(stripe.encoding)?;
        let needed = code.data_fragments();
        let mut candidates = (0..code.total_fragments())
            .filter(|i| !missing.contains(i) && at_hand.iter().all(|(have, _)| have != i))
            .collect::<Vec<_>>()
            .into_iter();
        at_hand.truncate(needed);
        while at_hand.len() < needed {
            let batch: Vec<_> = candidates.by_ref().take(needed - at_hand.len()).collect();
            if batch.is_empty() {
                return Err(unavailable(
                    "too few fragments survive to rebuild the value",
                ));
            }
            let reads = batch
                .iter()
                .map(|&index| self.fetch(name, stripe, index, range.clone(), false));
            let results = join(usize::MAX, reads).await;
            at_hand.extend(
                batch
                    .into_iter()
                    .zip(results)
                    .filter_map(|(index, result)| Some((index, result.ok()?))),
            );
        }
        self.decode(stripe, missing, range, &at_hand)
    }

    /// Like [`Self::rebuild`], but asks every chain, also the slow ones, and
    /// takes the first `k` answers.
    async fn await_enough(
        &self,
        name: &StripeName,
        stripe: &Descriptor,
        missing: &[usize],
        range: Range<u32>,
    ) -> Result<Vec<Bytes>> {
        let needed = stripe.encoding.data_fragments as usize;
        let reads = (0..stripe.fragments.len()).map(|index| {
            let range = range.clone();
            async move {
                let bytes = self.fetch(name, stripe, index, range, true).await?;
                Ok::<_, ThreeFsError>((index, bytes))
            }
        });
        let found = first(needed, reads).await;
        if found.len() < needed {
            return Err(unavailable(
                "too few fragments survive to rebuild the value",
            ));
        }
        let arrived = |index| found.iter().find(|(have, _)| *have == index);
        let lost: Vec<_> = missing
            .iter()
            .copied()
            .filter(|&i| arrived(i).is_none())
            .collect();
        let mut decoded = self.decode(stripe, &lost, range, &found)?.into_iter();
        let pieces = missing.iter().map(|&index| match arrived(index) {
            Some((_, bytes)) => bytes.clone(),
            None => decoded.next().expect("one piece per lost fragment"),
        });
        Ok(pieces.collect())
    }

    /// The `missing` fragments from exactly `k` others.
    fn decode(
        &self,
        stripe: &Descriptor,
        missing: &[usize],
        range: Range<u32>,
        at_hand: &[(usize, Bytes)],
    ) -> Result<Vec<Bytes>> {
        if missing.is_empty() {
            return Ok(Vec::new());
        }
        let code = self.code(stripe.encoding)?;
        let present: Vec<_> = at_hand.iter().map(|(index, _)| *index).collect();
        let sources: Vec<_> = at_hand.iter().map(|(_, bytes)| bytes.as_ref()).collect();
        let mut out = vec![0; range.len() * missing.len()];
        code.recovery(&present, missing)?.apply(
            &sources,
            &mut out.chunks_mut(range.len()).collect::<Vec<_>>(),
        )?;
        let out = Bytes::from(out);
        let pieces = missing.iter().enumerate().map(|(i, &index)| {
            let bytes = out.slice(i * range.len()..(i + 1) * range.len());
            check(stripe, index, &bytes)?;
            Ok(bytes)
        });
        pieces.collect()
    }

    /// Turn a striped key back into a replicated one, for example before a
    /// partial write. Returns the version to continue from. The stripe's
    /// fragments are left for the worker.
    pub async fn replicate(&self, source: ChainId, id: &ChunkId) -> Result<ChunkVer> {
        for _ in 0..READ_ATTEMPTS {
            let found = self.chains.read(source, id, 0, 0).await?;
            if !matches!(found.state, State::Sealed(_)) {
                return Ok(found.version);
            }
            let value = self.read(source, id).await?;
            let Some(data) = value.data else {
                return Ok(value.version);
            };
            let put = Change::Put(data);
            match self.chains.update(source, id, value.version, put).await {
                Err(error) if superseded(&error) => {}
                result => return result,
            }
        }
        Err(unavailable("value kept changing"))
    }
}

/// Complete fragments must match the checksum taken when they were encoded.
fn check(stripe: &Descriptor, index: usize, bytes: &[u8]) -> Result<()> {
    if bytes.len() == stripe.fragment_len() as usize
        && crc32c(bytes) != stripe.fragments[index].crc32c
    {
        return Err(ThreeFsError::new(
            StatusCode::ChecksumMismatch,
            "fragment differs from its descriptor",
        ));
    }
    Ok(())
}
