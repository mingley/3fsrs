//! Reading and writing values that may be striped.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::{Bytes, BytesMut};
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c};

use crate::chains::{Chains, Change, State, Versioned};
use crate::join::join;
use crate::stripe::{Descriptor, Layout, Nonce, StripeName};
use crate::{EncodingArgs, ReedSolomon};

/// A stripe can be replaced while a reader collects it. Each retry follows a
/// change that really happened, so only constant overwriting can use these up.
const READ_ATTEMPTS: usize = 8;

/// Outcome of an attempt to make a stripe the value of its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sealed {
    /// The key now refers to this stripe.
    Yes,
    /// Another update came first and won. Nothing changed.
    Superseded,
}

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
    error.code() == StatusCode::VersionMismatch
}

/// Reads replicated and striped keys alike, and writes stripes.
pub struct EcStore<C> {
    chains: C,
    codes: Mutex<HashMap<EncodingArgs, Arc<ReedSolomon>>>,
}

impl<C: Chains> EcStore<C> {
    pub fn new(chains: C) -> Self {
        Self {
            chains,
            codes: Mutex::default(),
        }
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
        self.stripe(source, id, expected, data, layout, Nonce::direct(unique))
            .await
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
        self.stripe(source, id, base, data, layout, Nonce::conversion(layout))
            .await
    }

    async fn stripe(
        &self,
        source: ChainId,
        id: &ChunkId,
        base: ChunkVer,
        data: &Bytes,
        layout: &Layout,
        nonce: Nonce,
    ) -> Result<Sealed> {
        let len = u32::try_from(data.len())
            .map_err(|_| ThreeFsError::new(StatusCode::InvalidArgument, "value too long"))?;
        let fragments = self.code(layout.encoding)?.split(data)?;
        let stripe = Descriptor::new(layout, id, base, nonce, len, &fragments);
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
        for written in join(usize::MAX, writes).await {
            written?;
        }
        let seal = Change::Seal(stripe.encode());
        let Err(error) = self.chains.update(source, id, base, seal).await else {
            return Ok(Sealed::Yes);
        };
        // A lost reply, or another worker sealing this very stripe, also counts.
        if let Versioned {
            state: State::Sealed(current),
            ..
        } = self.chains.read(source, id).await?
            && Descriptor::decode(&current)? == stripe
        {
            return Ok(Sealed::Yes);
        }
        if !superseded(&error) {
            return Err(error);
        }
        // The version has moved on, so nothing can seal this stripe any more.
        // The worker finds whatever this best effort leaves behind.
        let removals = stripe.fragments.iter().enumerate().map(|(index, placed)| {
            let key = name.fragment(index);
            async move { self.remove_fragment(placed.chain, &key).await }
        });
        join(usize::MAX, removals).await;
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
        let Err(error) = put(ChunkVer(0)).await else {
            return Ok(());
        };
        if !superseded(&error) {
            return Err(error);
        }
        let found = self.chains.read(chain, key).await?;
        match found.state {
            State::Absent => put(found.version).await.map(|_| ()),
            State::Data(old) if old == bytes => Ok(()),
            _ => Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                "a fragment name holds different bytes",
            )),
        }
    }

    pub(crate) async fn remove_fragment(&self, chain: ChainId, key: &ChunkId) -> Result<()> {
        let found = self.chains.read(chain, key).await?;
        if found.state != State::Absent {
            let removed = self
                .chains
                .update(chain, key, found.version, Change::Remove);
            removed.await?;
        }
        Ok(())
    }

    /// The whole value.
    pub async fn read(&self, source: ChainId, id: &ChunkId) -> Result<Value> {
        self.attempt(source, id, async |found: &Versioned| {
            let State::Sealed(bytes) = &found.state else {
                return Ok(match &found.state {
                    State::Data(data) => Some(data.clone()),
                    _ => None,
                });
            };
            let stripe = Descriptor::decode(bytes)?;
            let whole = 0..stripe.len;
            self.collect(source, id, &stripe, whole).await.map(Some)
        })
        .await
    }

    /// Up to `len` bytes from `offset`, short at the end of the value.
    pub async fn read_range(
        &self,
        source: ChainId,
        id: &ChunkId,
        offset: u32,
        len: u32,
    ) -> Result<Value> {
        self.attempt(source, id, async |found: &Versioned| {
            let clip = |total: u32| {
                let start = offset.min(total);
                start..offset.saturating_add(len).min(total)
            };
            match &found.state {
                State::Absent => Ok(None),
                State::Data(data) => {
                    let range = clip(data.len() as u32);
                    let range = range.start as usize..range.end as usize;
                    Ok(Some(data.slice(range)))
                }
                State::Sealed(bytes) => {
                    let stripe = Descriptor::decode(bytes)?;
                    let range = clip(stripe.len);
                    self.collect(source, id, &stripe, range).await.map(Some)
                }
            }
        })
        .await
    }

    /// Fragments disappear once their key moves on. A failure counts only if
    /// the key still says the same.
    async fn attempt(
        &self,
        source: ChainId,
        id: &ChunkId,
        fetch: impl AsyncFn(&Versioned) -> Result<Option<Bytes>>,
    ) -> Result<Value> {
        let mut found = self.chains.read(source, id).await?;
        for _ in 0..READ_ATTEMPTS {
            let error = match fetch(&found).await {
                Ok(data) => {
                    let version = found.version;
                    return Ok(Value { version, data });
                }
                Err(error) => error,
            };
            let now = self.chains.read(source, id).await?;
            if now == found {
                return Err(error);
            }
            found = now;
        }
        Err(unavailable("value kept changing during the read"))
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
    ) -> Result<Bytes> {
        let placed = stripe.fragments[index];
        let (key, len) = (name.fragment(index), range.end - range.start);
        let bytes = self
            .chains
            .read_range(placed.chain, &key, range.start, len)
            .await?
            .filter(|bytes| bytes.len() == len as usize)
            .ok_or_else(|| unavailable("missing fragment"))?;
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
            .map(|(index, range)| self.fetch(name, stripe, *index, range.clone()));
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
            let rebuilt = self
                .rebuild(name, stripe, &missing, span.clone(), at_hand.collect())
                .await?;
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
                .map(|&index| self.fetch(name, stripe, index, range.clone()));
            let results = join(usize::MAX, reads).await;
            at_hand.extend(
                batch
                    .into_iter()
                    .zip(results)
                    .filter_map(|(index, result)| Some((index, result.ok()?))),
            );
        }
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
            let found = self.chains.read(source, id).await?;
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
