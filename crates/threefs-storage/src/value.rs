//! Atomic per-key state for chain replication. A single physical chunk holds
//! both the logical value (or tombstone) and the last successful receipt for
//! each client channel. Tail commit, recovery and resync therefore cannot
//! publish a mutation without its retry decision.
//!
//! Version 1, network byte order. After the magic, a state byte (0 removed,
//! 1 live data, 2 sealed descriptor), reserved zero, u16 receipt count and u32
//! logical length precede sorted fixed-width rows and the logical bytes. The
//! outer chunk and RPC provide CRC32C protection. Readers that predate state 2
//! reject it as corrupt.

use std::ops::Range;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use sha2::{Digest, Sha256};
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkVer, ClientId, FeatureFlags, Result, StatusCode, ThreeFsError,
    crc64,
};

use crate::cache::INLINE_BYTES;
use crate::list::EntryState;
use crate::wire::{Image, MAX_IMAGE, Outline, Patch, Sums};

/// Reserve enough metadata space even when a full-size value gains new writers.
pub const MAX_VALUE: usize = MAX_IMAGE - 16 * 1024;
/// Never evict a channel while an old request might still arrive.
pub const MAX_RECEIPTS: usize = 256;
/// The largest descriptor that [`Mutation::Seal`] accepts.
pub const MAX_DESCRIPTOR: usize = 4096;

const MAGIC: &[u8; 4] = b"3FV\x01";
pub(crate) const HEADER_LEN: usize = 12;
const REMOVED: u8 = 0;
const LIVE: u8 = 1;
const SEALED: u8 = 2;
// Client, channel, sequence, resulting chunk version, SHA-256 of the mutation.
const ROW_LEN: usize = 16 + 2 + 8 + 4 + 32;
type Row = [u8; ROW_LEN];
const _: () = assert!(HEADER_LEN + MAX_RECEIPTS * ROW_LEN + MAX_VALUE <= MAX_IMAGE);
/// A full disk accepts any tombstone.
const _: () = assert!(HEADER_LEN + MAX_RECEIPTS * ROW_LEN <= threefs_chunk::RESERVE_LIMIT as usize);

/// A client advances sequence numbers monotonically within each channel.
/// Only the latest successful sequence per key and channel can be replayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestId {
    pub client: ClientId,
    pub channel: ChannelId,
    pub sequence: ChannelSeqNum,
}

impl RequestId {
    fn key(self) -> (ClientId, ChannelId) {
        (self.client, self.channel)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation {
    /// Creates if absent. Partial writes preserve the suffix and zero-fill gaps.
    /// The resulting length is max(previous length, offset + data length).
    Write { offset: u32, data: Bytes },
    /// Set the exact length. Growth zero-fills the new range.
    Truncate(u32),
    /// Increase to at least the given length, without shrinking.
    Extend(u32),
    /// Set the exact length like [`Self::Truncate`]. Creates if absent.
    Resize(u32),
    /// Retain the chunk version and receipts in a durable tombstone. Fails
    /// with `NotFound` when there is nothing to remove, except under a
    /// matching [`Guard::Version`]. That writes a tombstone at the next
    /// version, so a late commit guarded by the same version cannot succeed.
    Remove,
    /// Replace the entire value, even by a shorter one. Creates if absent.
    Put(Bytes),
    /// Replace the entire value by an opaque descriptor of at most
    /// [`MAX_DESCRIPTOR`] bytes, which only versioned reads and listings
    /// return. Creates if absent. A sealed key accepts only `Put`, `Seal`
    /// and `Remove`. Other mutations and plain reads fail with
    /// `InvalidArgument`.
    Seal(Bytes),
}

/// A condition on the state that a mutation replaces. The coordinator checks
/// it under the key's serialization, after looking for the request's receipt.
/// An identical retry of a successful request therefore returns the original
/// version even though its guard no longer holds. A failed guard returns
/// `PreconditionFailed` and leaves no trace.
///
/// The guard is part of the request. Its receipt covers both, so reusing a
/// sequence number with another guard is a conflict like any other reuse.
///
/// # Damaged images
///
/// If the head can no longer read the current image, `Put`, `Seal` and
/// `Remove` still work under a `Version` guard that matches the version in the
/// engine's metadata. The receipts are lost with the image, and the new one
/// starts without any. That cannot apply the guarded request twice. Had it
/// taken effect before, the version would be past its guard, and versions
/// never go back. A guard that does not match fails with `ChecksumMismatch`
/// instead of `PreconditionFailed`, because the lost receipts might have shown
/// that the request succeeded.
///
/// Losing the receipts does have a cost once the key was replaced. A late
/// retry of a request that had succeeded before the damage gets
/// `PreconditionFailed` instead of its version if it has a `Version` guard.
/// Without one it can take effect again. Clients that repair damage must
/// therefore treat the outcome of other requests in flight as unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Guard {
    #[default]
    Any,
    /// Never written, or removed.
    Absent,
    /// The current version, including that of a tombstone. A key without one
    /// has the version up to which its chain has forgotten tombstones, as reads
    /// report it. That is zero if the chain never did.
    Version(ChunkVer),
}

/// What a key holds at one version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Content {
    Absent,
    Data(Bytes),
    Sealed(Bytes),
}

/// The committed state of one key. A removed key is absent at a version that
/// never falls, even once its tombstone is forgotten. Other absent keys then
/// have a version above zero as well.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versioned {
    pub version: ChunkVer,
    pub content: Content,
}

impl Versioned {
    /// The answer for callers that expect plain data.
    pub(crate) fn into_data(self) -> Result<Option<Bytes>> {
        match self.content {
            Content::Absent => Ok(None),
            Content::Data(data) => Ok(Some(data)),
            Content::Sealed(_) => Err(sealed()),
        }
    }
}

fn digest_data(hash: &mut Sha256, data: &[u8], whole: bool) {
    if whole {
        hash.update(data);
    } else {
        hash.update((data.len() as u64).to_be_bytes());
        hash.update(crc64(data).to_be_bytes());
    }
}

impl Mutation {
    // Tags and fixed-width arguments distinguish operations even when they
    // happen to produce identical bytes. Transport flags do not change intent.
    // An unguarded mutation hashes exactly as it did before guards existed.
    // Guard tags are distinct from all operation tags, which come first there.
    //
    // This finds clients that reuse a number for something else by mistake. One
    // that does it on purpose only fools itself. So of data, a fast checksum and
    // the length are enough. Hashing 512 KiB took a sixth of a replicated write.
    fn digest(&self, guard: Guard) -> [u8; 32] {
        self.hash(guard, false)
    }

    /// Whether a receipt is for this very request. Builds of protocol 1 and the
    /// first of protocol 2 hashed all data.
    fn matches(&self, guard: Guard, receipt: &[u8]) -> bool {
        receipt == self.digest(guard) || receipt == self.hash(guard, true)
    }

    fn hash(&self, guard: Guard, whole: bool) -> [u8; 32] {
        let mut hash = Sha256::new();
        match guard {
            Guard::Any => {}
            Guard::Absent => hash.update([7]),
            Guard::Version(version) => {
                hash.update([8]);
                hash.update(version.get().to_be_bytes());
            }
        }
        match self {
            Self::Write { offset, data } => {
                hash.update([if whole { 1 } else { 10 }]);
                hash.update(offset.to_be_bytes());
                digest_data(&mut hash, data, whole);
            }
            Self::Truncate(len) => {
                hash.update([2]);
                hash.update(len.to_be_bytes());
            }
            Self::Extend(len) => {
                hash.update([3]);
                hash.update(len.to_be_bytes());
            }
            Self::Remove => hash.update([4]),
            Self::Resize(len) => {
                hash.update([9]);
                hash.update(len.to_be_bytes());
            }
            Self::Put(data) => {
                hash.update([if whole { 5 } else { 11 }]);
                digest_data(&mut hash, data, whole);
            }
            Self::Seal(descriptor) => {
                hash.update([6]);
                hash.update(descriptor);
            }
        }
        hash.finalize().into()
    }

    pub(crate) fn checked_end(&self) -> Result<usize> {
        let end = match self {
            Self::Write { offset, data } => (*offset as usize).checked_add(data.len()),
            Self::Truncate(n) | Self::Extend(n) | Self::Resize(n) => Some(*n as usize),
            Self::Remove => Some(0),
            Self::Put(data) => Some(data.len()),
            Self::Seal(descriptor) => Some(descriptor.len()).filter(|&len| len <= MAX_DESCRIPTOR),
        };
        end.filter(|&n| n <= MAX_VALUE).ok_or_else(|| {
            ThreeFsError::new(StatusCode::InvalidArgument, "mutation exceeds chunk limit")
        })
    }

    /// The length up to which this mutation replaces a data value outright,
    /// and so needs none of its bytes.
    pub(crate) fn coverage(&self) -> Option<u32> {
        match self {
            Self::Write { offset: 0, data } if (1..=MAX_VALUE).contains(&data.len()) => {
                Some(data.len() as u32)
            }
            Self::Put(_) | Self::Seal(_) => Some(MAX_VALUE as u32),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome<T = Image> {
    Duplicate(ChunkVer),
    Update(T),
}

/// A request body built in place around the next image. `prefix` holds the
/// fields that precede it on the wire.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Draft {
    pub version: ChunkVer,
    pub body: Bytes,
}

fn receipt(row: &Row) -> (RequestId, ChunkVer, &[u8]) {
    let mut input = &row[..];
    let id = RequestId {
        client: ClientId(input.get_u128()),
        channel: ChannelId(input.get_u16()),
        sequence: ChannelSeqNum(input.get_u64()),
    };
    (id, ChunkVer(input.get_u32()), input)
}

fn corrupt() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::ChecksumMismatch,
        "invalid replicated chunk image",
    )
}

fn sealed() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::InvalidArgument,
        "key is sealed and holds a descriptor instead of data",
    )
}

#[derive(Default)]
struct Value<'a> {
    rows: &'a [Row],
    /// The logical bytes unless removed. A descriptor if `sealed`.
    data: Option<&'a [u8]>,
    sealed: bool,
}

impl<'a> Value<'a> {
    fn parse(image: &'a Image) -> Result<Self> {
        Self::decode(image, None)
    }

    // Nonzero coverage is valid only for the metadata-only response to a
    // covering mutation. Ordinary data paths insist on a full image. A
    // descriptor never counts as covered, because a write must not replace it.
    fn decode(image: &'a Image, coverage: Option<usize>) -> Result<Self> {
        let mut input = image.bytes.as_ref();
        if input.len() < HEADER_LEN || !input.starts_with(MAGIC) || image.version.get() == 0 {
            return Err(corrupt());
        }
        input.advance(MAGIC.len());
        let state = input.get_u8();
        let reserved = input.get_u8();
        let count = usize::from(input.get_u16());
        let len = input.get_u32() as usize;
        if state > SEALED
            || reserved != 0
            || (state == REMOVED && len != 0)
            || (state == SEALED && len > MAX_DESCRIPTOR)
            || count > MAX_RECEIPTS
            || count > image.version.get() as usize
            || len > MAX_VALUE
            || match coverage {
                None => input.len() != count * ROW_LEN + len,
                Some(n) => state != LIVE || len == 0 || len > n || input.len() != count * ROW_LEN,
            }
        {
            return Err(corrupt());
        }
        let (table, data) = input.split_at(count * ROW_LEN);
        let rows = table.as_chunks::<ROW_LEN>().0;
        let mut last = None;
        for row in rows {
            let (id, version, _) = receipt(row);
            if last.is_some_and(|key| key >= id.key())
                || version.get() == 0
                || version > image.version
            {
                return Err(corrupt());
            }
            last = Some(id.key());
        }
        Ok(Self {
            rows,
            data: (state != REMOVED).then_some(data),
            sealed: state == SEALED,
        })
    }
}

/// Validate an image without regard to what it holds.
pub(crate) fn check(image: &Image) -> Result<()> {
    Value::parse(image).map(|_| ())
}

/// Share the immutable bytes without copying the table or logical value.
pub(crate) fn open(image: &Image) -> Result<Versioned> {
    let value = Value::parse(image)?;
    let bytes = value.data.map(|data| image.bytes.slice_ref(data));
    Ok(Versioned {
        version: image.version,
        content: match bytes {
            None => Content::Absent,
            Some(descriptor) if value.sealed => Content::Sealed(descriptor),
            Some(data) => Content::Data(data),
        },
    })
}

#[cfg(test)]
pub(crate) fn read(image: &Image) -> Result<Option<Bytes>> {
    open(image)?.into_data()
}

/// Describe a full image, or one whose covered data was cut off, for a
/// listing. A descriptor is copied so that it does not pin the image.
pub(crate) fn describe(image: &Image, full: bool) -> Result<EntryState> {
    let value = Value::decode(image, (!full).then_some(MAX_VALUE))?;
    Ok(match value.data {
        None => EntryState::Removed,
        Some(descriptor) if value.sealed => EntryState::Sealed(Bytes::copy_from_slice(descriptor)),
        // A prefix lacks the bytes. Its validated header has the length.
        Some(_) => EntryState::Live((&image.bytes[8..HEADER_LEN]).get_u32()),
    })
}

/// Where the value begins in a live image of `total` bytes, and its length, from
/// the first bytes of the image. `None` if this header is not one of a live
/// image of that size, or if `start` is too short to tell.
pub(crate) fn locate(start: &[u8], total: usize) -> Option<(usize, usize)> {
    let (header, _) = start.split_at_checked(HEADER_LEN)?;
    let mut input = header.strip_prefix(MAGIC)?;
    let (state, reserved) = (input.get_u8(), input.get_u8());
    let (count, len) = (usize::from(input.get_u16()), input.get_u32() as usize);
    let at = HEADER_LEN + count * ROW_LEN;
    let fits = count <= MAX_RECEIPTS && len <= MAX_VALUE && at + len == total;
    (state == LIVE && reserved == 0 && fits).then_some((at, len))
}

/// Reads only the state byte. The caller validates the image before use.
pub(crate) fn is_sealed(image: &Image) -> bool {
    image.bytes.get(MAGIC.len()) == Some(&SEALED)
}

/// A key that was removed at some earlier version, by nobody in particular.
pub(crate) fn tombstone(version: ChunkVer) -> Image {
    let mut bytes = [0; HEADER_LEN];
    bytes[..MAGIC.len()].copy_from_slice(MAGIC);
    Image {
        version,
        bytes: Bytes::copy_from_slice(&bytes),
    }
}

/// Whether an image of this length can be a tombstone.
pub(crate) fn may_be_tombstone(len: u32) -> bool {
    let rows = (len as usize).checked_sub(HEADER_LEN);
    rows.is_some_and(|len| len.is_multiple_of(ROW_LEN) && len <= MAX_RECEIPTS * ROW_LEN)
}

/// Whether the image is no value at all. Reads only the state byte.
pub(crate) fn is_tombstone(image: &Image) -> bool {
    image.bytes.get(MAGIC.len()) == Some(&REMOVED)
}

/// Keep the original header and every retry receipt. The resulting prefix
/// is intentionally invalid as an ordinary image because data is missing.
pub(crate) fn covered_prefix(image: &Image, coverage: u32) -> Result<Option<Image>> {
    let value = Value::parse(image)?;
    let data = value.data.unwrap_or_default();
    if value.sealed || data.is_empty() || data.len() > coverage as usize {
        return Ok(None);
    }
    Ok(Some(Image {
        version: image.version,
        bytes: image.bytes.slice(..image.bytes.len() - data.len()),
    }))
}

/// The size of the image that this valid prefix was cut from.
pub(crate) fn stored_len(prefix: &Image) -> usize {
    prefix.bytes.len() + (&prefix.bytes[8..HEADER_LEN]).get_u32() as usize
}

/// Whether an omitted value is live, non-empty and at most `coverage` bytes.
pub(crate) fn is_covered(prefix: &Image, coverage: u32) -> bool {
    Value::decode(prefix, Some(coverage as usize)).is_ok()
}

pub(crate) fn draft_covered(
    old: &Image,
    prefix: BytesMut,
    request: RequestId,
    guard: Guard,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Draft>> {
    let coverage = op.coverage().ok_or_else(corrupt)?;
    // The mutation replaces every old byte, so applying it to an empty live
    // data slice produces exactly the same bytes and decision as a full read.
    let previous = Value::decode(old, Some(coverage as usize))?;
    let version = old.version.get();
    apply_to(version, previous, prefix, request, guard, op, flags)
}

pub(crate) fn damaged() -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, "current image is damaged")
}

/// Replace an image of which only the version is known. See [`Guard`].
pub(crate) fn draft_damaged(
    version: ChunkVer,
    prefix: BytesMut,
    request: RequestId,
    guard: Guard,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Draft>> {
    let replaces = matches!(op, Mutation::Put(_) | Mutation::Seal(_) | Mutation::Remove);
    if !replaces || guard != Guard::Version(version) {
        return Err(damaged());
    }
    let current = version.get();
    apply_to(current, Value::default(), prefix, request, guard, op, flags)
}

pub(crate) fn draft(
    previous: Option<&Image>,
    prefix: BytesMut,
    request: RequestId,
    guard: Guard,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Draft>> {
    let current = previous.map_or(0, |image| image.version.get());
    let value = previous.map(Value::parse).transpose()?.unwrap_or_default();
    apply_to(current, value, prefix, request, guard, op, flags)
}

fn apply_to(
    current: u32,
    value: Value<'_>,
    prefix: BytesMut,
    request: RequestId,
    guard: Guard,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Draft>> {
    let len = value.data.map(<[u8]>::len);
    let plan = match plan(current, &value, len, request, guard, op, flags)? {
        Outcome::Duplicate(version) => return Ok(Outcome::Duplicate(version)),
        Outcome::Update(plan) => plan,
    };
    let old = value.data.unwrap_or_default();
    let (version, len) = (plan.version, plan.len);
    let size = plan.head_len() + len;
    let total = prefix.len() + 8 + size;
    let mut out = prefix;
    out.reserve(total - out.len());
    out.put_u32(version.get());
    out.put_u32(size as u32);
    plan.put_head(value.rows, request, guard, op, &mut out);

    // Build the new value once. Avoid copying any overwritten bytes.
    match op {
        Mutation::Write { offset, data } => {
            let start = *offset as usize;
            let end = start + data.len();
            out.put_slice(&old[..start.min(old.len())]);
            out.resize(total - len + start, 0);
            out.put_slice(data);
            out.put_slice(&old[end.min(old.len())..]);
        }
        Mutation::Put(bytes) | Mutation::Seal(bytes) => out.put_slice(bytes),
        _ => {
            out.put_slice(&old[..len.min(old.len())]);
            out.resize(total, 0);
        }
    }
    debug_assert_eq!(out.len(), total);
    Ok(Outcome::Update(Draft {
        version,
        body: out.freeze(),
    }))
}

/// Everything about the next image but the bytes of its value.
#[derive(Debug, PartialEq, Eq)]
struct Plan {
    version: ChunkVer,
    state: u8,
    /// Of the value.
    len: usize,
    count: usize,
    /// The rows that the receipt of this request replaces, if it leaves one. An
    /// empty range inserts it there.
    replaces: Option<Range<usize>>,
}

impl Plan {
    fn head_len(&self) -> usize {
        HEADER_LEN + self.count * ROW_LEN
    }

    fn put_head(
        &self,
        rows: &[Row],
        request: RequestId,
        guard: Guard,
        op: &Mutation,
        out: &mut BytesMut,
    ) {
        out.put_slice(MAGIC);
        out.put_u8(self.state);
        out.put_u8(0);
        out.put_u16(self.count as u16);
        out.put_u32(self.len as u32);
        if let Some(range) = &self.replaces {
            out.put_slice(rows[..range.start].as_flattened());
            out.put_u128(request.client.get());
            out.put_u16(request.channel.get());
            out.put_u64(request.sequence.get());
            out.put_u32(self.version.get());
            out.put_slice(&op.digest(guard));
            out.put_slice(rows[range.end..].as_flattened());
        } else {
            out.put_slice(rows.as_flattened());
        }
    }
}

/// Decide about a request without looking at the bytes of the value, of which
/// there are `old`, or `None` if there is no value.
fn plan(
    current: u32,
    Value { rows, sealed, .. }: &Value<'_>,
    old: Option<usize>,
    request: RequestId,
    guard: Guard,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Plan>> {
    let end = op.checked_end()?;
    // Decide retries before checking liveness. In particular a retried remove
    // succeeds with its original version, even after the key was recreated.
    let replaces = if flags.contains(FeatureFlags::SKIP_DEDUPLICATION) {
        None
    } else {
        Some(
            match rows.binary_search_by_key(&request.key(), |r| receipt(r).0.key()) {
                Ok(index) => {
                    let (prior, version, expected) = receipt(&rows[index]);
                    if request.sequence == prior.sequence && op.matches(guard, expected) {
                        return Ok(Outcome::Duplicate(version));
                    }
                    if request.sequence <= prior.sequence {
                        return Err(ThreeFsError::new(
                            StatusCode::VersionMismatch,
                            "stale or conflicting channel sequence",
                        ));
                    }
                    index..index + 1
                }
                // An empty range inserts a new channel at this position.
                Err(index) => index..index,
            },
        )
    };

    let holds = match guard {
        Guard::Any => true,
        Guard::Absent => old.is_none(),
        Guard::Version(version) => version.get() == current,
    };
    if !holds {
        return Err(ThreeFsError::new(
            StatusCode::PreconditionFailed,
            format!("guard {guard:?} does not hold at version {current}"),
        ));
    }
    let allowed = match op {
        Mutation::Put(_) | Mutation::Seal(_) => true,
        Mutation::Remove => old.is_some() || matches!(guard, Guard::Version(_)),
        _ if *sealed => return Err(self::sealed()),
        Mutation::Write { .. } | Mutation::Resize(_) => true,
        Mutation::Truncate(_) | Mutation::Extend(_) => old.is_some(),
    };
    if !allowed {
        return Err(ThreeFsError::new(StatusCode::NotFound, "chunk not found"));
    }
    let count = rows.len() + usize::from(replaces.as_ref().is_some_and(|r| r.is_empty()));
    if count > MAX_RECEIPTS {
        return Err(ThreeFsError::new(
            StatusCode::Unavailable,
            "chunk receipt table full",
        ));
    }
    let len = match op {
        Mutation::Write { .. } | Mutation::Extend(_) => old.unwrap_or(0).max(end),
        _ => end,
    };
    let state = match op {
        Mutation::Remove => REMOVED,
        Mutation::Seal(_) => SEALED,
        _ => LIVE,
    };
    let version = ChunkVer(current.checked_add(1).ok_or_else(|| {
        ThreeFsError::new(StatusCode::VersionMismatch, "chunk version exhausted")
    })?);
    Ok(Outcome::Update(Plan {
        version,
        state,
        len,
        count,
        replaces,
    }))
}

/// Whether [`suits_patch`] can hold for any image at all.
pub(crate) fn may_be_patch(len: usize) -> bool {
    (1..=MAX_VALUE / 4).contains(&len)
}

/// Whether [`suits_patch`] can hold for an image of `total` bytes. Not worth it
/// for one that is kept in memory as a whole.
pub(crate) fn may_suit_patch(total: u32, len: u32) -> bool {
    total as usize > INLINE_BYTES && len > 0 && len <= total / 4
}

/// Whether a write of `len` bytes at `offset` changes little enough of a large
/// value to do it with a patch. `prefix` is a live image without its value.
pub(crate) fn suits_patch(prefix: &Image, offset: u32, len: u32) -> bool {
    let total = stored_len(prefix) - prefix.bytes.len();
    len > 0 && offset as usize <= total && len as usize <= total / 4
}

/// The same decision as [`draft`] for a write, as a change of the old image.
/// `None` if the write moves the value, because it adds a receipt.
pub(crate) fn draft_patch(
    old: &Outline,
    request: RequestId,
    guard: Guard,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Option<Patch>>> {
    let Mutation::Write { offset, data } = op else {
        return Err(corrupt());
    };
    let prefix = &old.prefix;
    let value = Value::decode(prefix, Some(MAX_VALUE))?;
    let len = stored_len(prefix) - prefix.bytes.len();
    let version = prefix.version;
    let plan = match plan(version.get(), &value, Some(len), request, guard, op, flags)? {
        Outcome::Duplicate(version) => return Ok(Outcome::Duplicate(version)),
        Outcome::Update(plan) => plan,
    };
    let head = plan.head_len();
    if head != prefix.bytes.len() || !suits_patch(prefix, *offset, data.len() as u32) {
        return Ok(Outcome::Update(None));
    }
    let mut changes = Vec::with_capacity(2);
    let mut new = BytesMut::with_capacity(head);
    plan.put_head(value.rows, request, guard, op, &mut new);
    let differs = |(a, b): (&u8, &u8)| a != b;
    if let Some(first) = new.iter().zip(&prefix.bytes).position(differs) {
        let last = new.iter().zip(&prefix.bytes).rposition(differs);
        let part = first..last.unwrap_or(first) + 1;
        changes.push((first as u32, new.freeze().slice(part)));
    }
    changes.push(((head + *offset as usize) as u32, data.clone()));
    Ok(Outcome::Update(Some(Patch {
        base: version,
        base_checksum: old.checksum,
        version: plan.version,
        len: (head + plan.len) as u32,
        sums: Sums::default(),
        changes,
    })))
}

// Models and replica fixtures compare bare images.
#[cfg(test)]
impl Outcome<Draft> {
    fn image(self) -> Outcome {
        match self {
            Self::Duplicate(version) => Outcome::Duplicate(version),
            Self::Update(Draft { version, body }) => Outcome::Update(Image {
                version,
                bytes: body.slice(8..),
            }),
        }
    }
}

#[cfg(test)]
pub(crate) fn apply(
    previous: Option<&Image>,
    request: RequestId,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome> {
    apply_guarded(previous, request, Guard::Any, op, flags)
}

#[cfg(test)]
pub(crate) fn apply_guarded(
    previous: Option<&Image>,
    request: RequestId,
    guard: Guard,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome> {
    Ok(draft(previous, BytesMut::new(), request, guard, op, flags)?.image())
}

#[cfg(test)]
pub(crate) fn apply_covered(
    old: &Image,
    request: RequestId,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome> {
    Ok(draft_covered(old, BytesMut::new(), request, Guard::Any, op, flags)?.image())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(client: u128, channel: u16, sequence: u64) -> RequestId {
        RequestId {
            client: ClientId(client),
            channel: ChannelId(channel),
            sequence: ChannelSeqNum(sequence),
        }
    }

    fn write(offset: u32, data: &'static str) -> Mutation {
        Mutation::Write {
            offset,
            data: data.into(),
        }
    }

    fn update(old: Option<&Image>, request: RequestId, op: Mutation) -> Image {
        let outcome = apply(old, request, &op, FeatureFlags::DEFAULT).unwrap();
        let Outcome::Update(image) = outcome else {
            panic!("expected new image")
        };
        assert_eq!(image.version.get(), old.map_or(1, |i| i.version.get() + 1));
        image
    }

    #[test]
    fn sparse_and_partial_writes_preserve_only_unmodified_ranges() {
        let seq = |n| id(u128::MAX, u16::MAX, n);
        let mut image = update(None, seq(0), write(2, "abcd"));
        for (n, (op, expected)) in [
            (write(3, "z"), "\0\0azcd"),
            (write(1, "123456"), "\x00123456"),
            (Mutation::Truncate(3), "\x0012"),
            (Mutation::Extend(2), "\x0012"),
            (Mutation::Extend(5), "\x0012\0\0"),
            (Mutation::Truncate(6), "\x0012\0\0\0"),
            (Mutation::Truncate(0), ""),
        ]
        .into_iter()
        .enumerate()
        {
            image = update(Some(&image), seq(n as u64 + 1), op);
            assert_eq!(read(&image).unwrap().unwrap(), expected);
        }
        image = update(Some(&image), seq(8), Mutation::Remove);
        assert_eq!(read(&image).unwrap(), None);
        for old in [None, Some(&image)] {
            for op in [Mutation::Extend(5), Mutation::Truncate(0), Mutation::Remove] {
                assert_eq!(
                    apply(old, seq(9), &op, FeatureFlags::DEFAULT)
                        .unwrap_err()
                        .code(),
                    StatusCode::NotFound
                );
            }
        }
    }

    #[test]
    fn projected_and_full_overwrites_agree_even_with_all_receipts_used() -> Result<()> {
        let mut prior = None;
        for n in 1..=MAX_RECEIPTS {
            let next = update(prior.as_ref(), id(n as u128, 1, 7), write(0, "data"));
            let prefix = covered_prefix(&next, 4)?.unwrap();
            assert_eq!(prefix.bytes.len(), HEADER_LEN + ROW_LEN * n);
            assert!(read(&prefix).is_err());
            assert!(covered_prefix(&next, 3)?.is_none());
            assert!(is_covered(&prefix, 4) && !is_covered(&prefix, 3));
            for (request, op) in [
                (id(1, 1, 7), write(0, "data")),
                (id(1, 1, 7), write(0, "diff")),
                (id(1, 1, 6), write(0, "data")),
                (id(1, 1, 8), write(0, "longer")),
                (id(1, 2, 1), write(0, "more")),
            ] {
                for flags in [FeatureFlags::DEFAULT, FeatureFlags::SKIP_DEDUPLICATION] {
                    assert_eq!(
                        apply_covered(&prefix, request, &op, flags).map_err(|e| e.code()),
                        apply(Some(&next), request, &op, flags).map_err(|e| e.code())
                    );
                }
            }
            prior = Some(next);
        }
        Ok(())
    }

    #[test]
    fn receipt_prefix_is_valid_only_for_a_covering_write() -> Result<()> {
        let req = id(1, 1, 2);
        let original = update(None, id(1, 1, 1), write(0, "value"));
        let prefix = covered_prefix(&original, 5)?.unwrap();
        let rejected = |image: &Image, op: Mutation| {
            let err = apply_covered(image, req, &op, FeatureFlags::DEFAULT).unwrap_err();
            assert_eq!(err.code(), StatusCode::ChecksumMismatch);
        };
        for op in [write(0, "four"), write(1, "longer"), Mutation::Remove] {
            rejected(&prefix, op);
        }
        for len in 0..=original.bytes.len() {
            if len != prefix.bytes.len() {
                let bad = Image {
                    bytes: original.bytes.slice(..len),
                    version: original.version,
                };
                rejected(&bad, write(0, "valid"));
            }
        }
        for op in [Mutation::Remove, Mutation::Truncate(0)] {
            let empty = update(Some(&original), req, op);
            assert!(covered_prefix(&empty, 5)?.is_none());
            rejected(&empty, write(0, "valid"));
        }
        Ok(())
    }

    #[test]
    fn resize_sets_the_length_of_any_unsealed_key() -> Result<()> {
        let flags = FeatureFlags::DEFAULT;
        let live = update(None, id(1, 1, 1), write(0, "abc"));
        let gone = update(Some(&live), id(1, 1, 2), Mutation::Remove);
        for (old, len, expected) in [
            (None, 2, "\0\0"),
            (None, 0, ""),
            (Some(&gone), 1, "\0"),
            (Some(&live), 5, "abc\0\0"),
            (Some(&live), 1, "a"),
        ] {
            let next = update(old, id(1, 1, 3), Mutation::Resize(len));
            assert_eq!(read(&next)?.unwrap(), expected);
            // Neither of these is a retry of the other.
            for op in [Mutation::Truncate(len), Mutation::Extend(len)] {
                assert_eq!(
                    code(apply(Some(&next), id(1, 1, 3), &op, flags)),
                    StatusCode::VersionMismatch
                );
            }
        }
        assert_eq!(
            code(apply(None, id(1, 1, 1), &Mutation::Resize(u32::MAX), flags)),
            StatusCode::InvalidArgument
        );
        Ok(())
    }

    #[test]
    fn small_writes_match_a_resize_then_overwrite_model() {
        let original = update(None, id(1, 1, 1), write(0, "abcdefgh"));
        for offset in 0..=10 {
            for len in 0..=10 {
                let data = vec![0xff; len];
                let mut model = b"abcdefgh".to_vec();
                model.resize(model.len().max(offset + len), 0);
                model[offset..offset + len].copy_from_slice(&data);
                let op = Mutation::Write {
                    offset: offset as u32,
                    data: data.into(),
                };
                let next = update(Some(&original), id(1, 1, 2), op);
                assert_eq!(read(&next).unwrap().unwrap(), model);
            }
        }
        assert_eq!(read(&original).unwrap().unwrap(), "abcdefgh");
    }

    #[test]
    fn receipts_survive_tombstones_recreation_and_writes_from_other_channels() {
        let first = id(1, 1, 4);
        let remove = id(1, 2, 4);
        let create = id(2, 1, 4);
        let a = update(None, first, write(0, "abc"));
        let b = update(Some(&a), remove, Mutation::Remove);
        let c = update(Some(&b), create, write(0, "xyz"));
        for image in [b, c] {
            // Reconstruct from persisted bytes alone, with no side table.
            let restored = Image {
                version: image.version,
                bytes: Bytes::copy_from_slice(&image.bytes),
            };
            for (req, op, version) in [(first, write(0, "abc"), 1), (remove, Mutation::Remove, 2)] {
                assert_eq!(
                    apply(Some(&restored), req, &op, FeatureFlags::SEND_DATA_INLINE).unwrap(),
                    Outcome::Duplicate(ChunkVer(version))
                );
            }
        }
    }

    #[test]
    fn stale_and_conflicting_operations_cannot_reuse_a_receipt() {
        let seq = |n| id(1, 1, n);
        let image = update(None, seq(5), write(0, "ok"));
        for (n, op) in [
            (4, write(0, "ok")),
            (5, write(1, "ok")),
            (5, write(0, "no")),
            (5, Mutation::Truncate(2)),
            (5, Mutation::Extend(2)),
        ] {
            let err = apply(Some(&image), seq(n), &op, FeatureFlags::DEFAULT).unwrap_err();
            assert_eq!(err.code(), StatusCode::VersionMismatch);
        }
        let mut bypassed = image;
        for version in [2, 3] {
            let outcome = apply(
                Some(&bypassed),
                seq(5),
                &write(0, "no"),
                FeatureFlags::SKIP_DEDUPLICATION,
            )
            .unwrap();
            let Outcome::Update(next) = outcome else {
                panic!("bypass respected a receipt")
            };
            assert_eq!(next.version, ChunkVer(version));
            bypassed = next;
        }
        assert_eq!(
            apply(
                Some(&bypassed),
                seq(5),
                &write(0, "ok"),
                FeatureFlags::DEFAULT
            )
            .unwrap(),
            Outcome::Duplicate(ChunkVer(1))
        );
        assert_eq!(read(&bypassed).unwrap().unwrap(), "no");
    }

    #[test]
    fn capacity_never_evicts_an_old_channel_or_shrinks_the_data_limit() {
        let mut image = None;
        for channel in (1..=MAX_RECEIPTS as u16).rev() {
            image = Some(update(image.as_ref(), id(77, channel, 1), write(0, "a")));
        }
        let image = image.unwrap();
        let err = apply(
            Some(&image),
            id(78, 1, 1),
            &write(0, "b"),
            FeatureFlags::DEFAULT,
        )
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        let image = update(
            Some(&image),
            id(77, 1, 2),
            Mutation::Extend(MAX_VALUE as u32),
        );
        assert!(image.bytes.len() <= MAX_IMAGE);
        assert_eq!(read(&image).unwrap().unwrap().len(), MAX_VALUE);
        let oldest = id(77, MAX_RECEIPTS as u16, 1);
        assert_eq!(
            apply(Some(&image), oldest, &write(0, "a"), FeatureFlags::DEFAULT).unwrap(),
            Outcome::Duplicate(ChunkVer(1))
        );
    }

    #[test]
    fn oversize_and_version_wrap_are_rejected_before_allocating() {
        let mut image = update(None, id(1, 1, 1), write(0, "a"));
        let flags = FeatureFlags::DEFAULT;
        let req = id(1, 1, 2);
        for op in [
            write(u32::MAX, "xx"),
            write(MAX_VALUE as u32, "x"),
            Mutation::Extend(u32::MAX),
            Mutation::Truncate(u32::MAX),
        ] {
            assert_eq!(
                apply(Some(&image), req, &op, flags).unwrap_err().code(),
                StatusCode::InvalidArgument
            );
        }
        image.version = ChunkVer(u32::MAX);
        assert_eq!(
            apply(Some(&image), req, &Mutation::Remove, flags)
                .unwrap_err()
                .code(),
            StatusCode::VersionMismatch
        );
    }

    #[test]
    fn malformed_headers_and_duplicate_channels_fail_closed() {
        let a = update(None, id(1, 1, 1), write(0, "abc"));
        let image = update(Some(&a), id(1, 2, 1), write(0, "def"));
        let reject = |bytes| {
            let bad = Image {
                version: image.version,
                bytes,
            };
            assert_eq!(read(&bad).unwrap_err().code(), StatusCode::ChecksumMismatch);
            assert_eq!(
                apply(
                    Some(&bad),
                    id(1, 1, 2),
                    &Mutation::Remove,
                    FeatureFlags::DEFAULT
                )
                .unwrap_err()
                .code(),
                StatusCode::ChecksumMismatch
            );
        };
        for n in 0..image.bytes.len() {
            reject(image.bytes.slice(..n));
        }
        for i in 0..HEADER_LEN {
            let mut bytes = image.bytes.to_vec();
            bytes[i] ^= 1;
            reject(bytes.into());
        }
        let mut bytes = image.bytes.to_vec();
        let second = HEADER_LEN + ROW_LEN;
        bytes.copy_within(HEADER_LEN..second, second);
        reject(bytes.into());
    }
    // Written by the version that knew neither guards nor sealed keys: a write
    // of "abc" at offset two, then a truncate, an extend and a remove.
    const OLD_IMAGES: [&str; 4] = [
        "3346560101000001000000050000000000000000000000000000000100020000000000000003000000015e60ca67b5cf4a036a82d8d345a3bf8315be06d2a2df4a3ac751efea9989ead10000616263",
        "3346560101000002000000040000000000000000000000000000000100020000000000000003000000015e60ca67b5cf4a036a82d8d345a3bf8315be06d2a2df4a3ac751efea9989ead1000000000000000000000000000000010004000000000000000100000002dc3098e400618330f38b19e9200adf7ffb96843fa83c491cf67f34a790bbcfe100006162",
        "3346560101000002000000060000000000000000000000000000000100020000000000000003000000015e60ca67b5cf4a036a82d8d345a3bf8315be06d2a2df4a3ac751efea9989ead100000000000000000000000000000001000400000000000000020000000398a76d32dc75c1aa15c05110efdfe87181e13cb1650213061c43d84786d2498a000061620000",
        "3346560100000002000000000000000000000000000000000000000100020000000000000003000000015e60ca67b5cf4a036a82d8d345a3bf8315be06d2a2df4a3ac751efea9989ead1000000000000000000000000000000010004000000000000000300000004e52d9c508c502347344d8c07ad91cbd6068afc75ff6292f062a09ca381c89e71",
    ];

    #[test]
    fn images_from_before_guards_and_seals_read_and_retry_as_ever() -> Result<()> {
        let steps = [
            (id(1, 2, 3), write(2, "abc"), Some("\0\0abc")),
            (id(1, 4, 1), Mutation::Truncate(4), Some("\0\0ab")),
            (id(1, 4, 2), Mutation::Extend(6), Some("\0\0ab\0\0")),
            (id(1, 4, 3), Mutation::Remove, None),
        ];
        let mut previous: Option<Image> = None;
        for (n, (hex, (request, op, value))) in OLD_IMAGES.into_iter().zip(steps).enumerate() {
            let bytes: Vec<_> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect();
            let old = Image {
                version: ChunkVer(n as u32 + 1),
                bytes: bytes.into(),
            };
            assert_eq!(read(&old)?.as_deref(), value.map(str::as_bytes));
            let mut new = update(previous.as_ref(), request, op.clone());
            if let Mutation::Write { .. } = op {
                // Receipts for data have another digest now.
                let digest = HEADER_LEN + ROW_LEN - 32..HEADER_LEN + ROW_LEN;
                let mut bytes = new.bytes.to_vec();
                assert_eq!(bytes[digest.clone()], op.digest(Guard::Any));
                bytes[digest].copy_from_slice(&op.hash(Guard::Any, true));
                new.bytes = bytes.into();
            }
            assert_eq!(new, old);
            assert_eq!(
                apply(Some(&old), request, &op, FeatureFlags::DEFAULT)?,
                Outcome::Duplicate(old.version)
            );
            previous = Some(old);
        }
        Ok(())
    }

    fn code(result: Result<Outcome>) -> StatusCode {
        result.unwrap_err().code()
    }

    #[test]
    fn guards_hold_only_for_the_state_they_name() -> Result<()> {
        let live = update(None, id(1, 1, 1), write(0, "x"));
        let gone = update(Some(&live), id(1, 1, 2), Mutation::Remove);
        let stub = update(Some(&gone), id(1, 1, 3), Mutation::Seal("s".into()));
        for (previous, version, absent) in [
            (None, 0, true),
            (Some(&live), 1, false),
            (Some(&gone), 2, true),
            (Some(&stub), 3, false),
        ] {
            for op in [Mutation::Put("y".into()), Mutation::Seal("y".into())] {
                let run =
                    |guard| apply_guarded(previous, id(1, 1, 9), guard, &op, FeatureFlags::DEFAULT);
                assert!(run(Guard::Any).is_ok());
                assert_eq!(run(Guard::Absent).is_ok(), absent);
                for v in 0..5 {
                    let result = run(Guard::Version(ChunkVer(v)));
                    if v == version {
                        assert!(matches!(result?, Outcome::Update(_)));
                    } else {
                        assert_eq!(code(result), StatusCode::PreconditionFailed);
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn a_damaged_image_yields_only_to_a_matching_version_guard() -> Result<()> {
        let flags = FeatureFlags::DEFAULT;
        let version = ChunkVer(7);
        let run = |guard, op: &Mutation| {
            draft_damaged(version, BytesMut::new(), id(1, 1, 1), guard, op, flags)
                .map(Outcome::image)
        };
        let exact = Guard::Version(version);
        for (op, expected) in [
            (Mutation::Put("p".into()), Content::Data("p".into())),
            (Mutation::Seal("s".into()), Content::Sealed("s".into())),
            (Mutation::Remove, Content::Absent),
        ] {
            for guard in [
                Guard::Any,
                Guard::Absent,
                Guard::Version(ChunkVer(0)),
                Guard::Version(ChunkVer(6)),
                Guard::Version(ChunkVer(8)),
            ] {
                assert_eq!(code(run(guard, &op)), StatusCode::ChecksumMismatch);
            }
            let Outcome::Update(next) = run(exact, &op)? else {
                panic!("nothing to deduplicate against")
            };
            assert_eq!(next.version, ChunkVer(8));
            assert_eq!(open(&next)?.content, expected);
            // Just the receipt of this request. It works as usual.
            assert_eq!(Value::parse(&next)?.rows.len(), 1);
            assert_eq!(
                apply_guarded(Some(&next), id(1, 1, 1), exact, &op, flags)?,
                Outcome::Duplicate(ChunkVer(8))
            );
        }
        for op in [
            write(0, "x"),
            Mutation::Truncate(0),
            Mutation::Extend(0),
            Mutation::Resize(0),
        ] {
            assert_eq!(code(run(exact, &op)), StatusCode::ChecksumMismatch);
        }
        Ok(())
    }

    #[test]
    fn a_receipt_outlives_its_guard_and_covers_it() -> Result<()> {
        let flags = FeatureFlags::DEFAULT;
        let op = Mutation::Put("a".into());
        let first = id(1, 1, 1);
        let guard = Guard::Version(ChunkVer(0));
        let Outcome::Update(image) = apply_guarded(None, first, guard, &op, flags)? else {
            panic!("expected an update")
        };
        // Neither the first write nor one from another channel holds it now.
        let later = update(Some(&image), id(2, 1, 1), write(0, "b"));
        for current in [&image, &later] {
            assert_eq!(
                apply_guarded(Some(current), first, guard, &op, flags)?,
                Outcome::Duplicate(ChunkVer(1))
            );
            for other in [Guard::Any, Guard::Absent, Guard::Version(ChunkVer(1))] {
                assert_eq!(
                    code(apply_guarded(Some(current), first, other, &op, flags)),
                    StatusCode::VersionMismatch
                );
            }
            assert_eq!(
                code(apply_guarded(
                    Some(current),
                    first,
                    guard,
                    &op,
                    FeatureFlags::SKIP_DEDUPLICATION
                )),
                StatusCode::PreconditionFailed
            );
        }
        Ok(())
    }

    #[test]
    fn a_version_guarded_remove_fences_even_an_absent_key() -> Result<()> {
        let flags = FeatureFlags::DEFAULT;
        let remove = |old: Option<&Image>, guard| {
            apply_guarded(old, id(1, 1, 9), guard, &Mutation::Remove, flags)
        };
        let at = |v| Guard::Version(ChunkVer(v));
        let live = update(None, id(1, 1, 1), write(0, "x"));
        let gone = update(Some(&live), id(1, 1, 2), Mutation::Remove);
        for (old, version) in [(None, 0), (Some(&gone), 2)] {
            for guard in [Guard::Any, Guard::Absent] {
                assert_eq!(code(remove(old, guard)), StatusCode::NotFound);
            }
            assert_eq!(code(remove(old, at(7))), StatusCode::PreconditionFailed);
            let Outcome::Update(fence) = remove(old, at(version))? else {
                panic!("expected a tombstone")
            };
            assert_eq!(fence.version, ChunkVer(version + 1));
            assert_eq!(read(&fence)?, None);
            let commit = Mutation::Seal("late".into());
            assert_eq!(
                code(apply_guarded(
                    Some(&fence),
                    id(5, 5, 5),
                    at(version),
                    &commit,
                    flags
                )),
                StatusCode::PreconditionFailed
            );
        }
        for op in [Mutation::Truncate(1), Mutation::Extend(1)] {
            assert_eq!(
                code(apply_guarded(None, id(1, 1, 1), at(0), &op, flags)),
                StatusCode::NotFound
            );
        }
        Ok(())
    }

    #[test]
    fn a_sealed_key_accepts_only_whole_replacements_and_removal() -> Result<()> {
        let flags = FeatureFlags::DEFAULT;
        let next = id(1, 1, 9);
        let live = update(None, id(1, 1, 1), write(0, "a longer value"));
        for descriptor in [Bytes::new(), vec![3; MAX_DESCRIPTOR].into()] {
            let image = update(Some(&live), id(1, 1, 2), Mutation::Seal(descriptor.clone()));
            assert_eq!(image.bytes[4], SEALED);
            assert_eq!(open(&image)?.content, Content::Sealed(descriptor.clone()));
            assert_eq!(
                read(&image).unwrap_err().code(),
                StatusCode::InvalidArgument
            );
            check(&image)?;
            assert!(covered_prefix(&image, u32::MAX)?.is_none());
            // Even a header with the data cut off must not pass for covered.
            let cut = Image {
                version: image.version,
                bytes: image.bytes.slice(..image.bytes.len() - descriptor.len()),
            };
            assert!(!is_covered(&cut, MAX_VALUE as u32));
            for op in [
                write(0, "a value that covers a small descriptor"),
                write(0, ""),
                write(3, "x"),
                Mutation::Resize(1),
                Mutation::Truncate(0),
                Mutation::Extend(0),
            ] {
                assert_eq!(
                    code(apply(Some(&image), next, &op, flags)),
                    StatusCode::InvalidArgument
                );
            }
            let put = update(Some(&image), next, Mutation::Put("ok".into()));
            assert_eq!(read(&put)?.unwrap(), "ok");
            let seal = update(Some(&image), next, Mutation::Seal("new".into()));
            assert_eq!(open(&seal)?.content, Content::Sealed("new".into()));
            assert_eq!(read(&update(Some(&image), next, Mutation::Remove))?, None);
        }
        for op in [
            Mutation::Seal(vec![0; MAX_DESCRIPTOR + 1].into()),
            Mutation::Put(vec![0; MAX_VALUE + 1].into()),
        ] {
            assert_eq!(
                code(apply(None, next, &op, flags)),
                StatusCode::InvalidArgument
            );
        }
        // An image cannot claim a longer descriptor either.
        let mut bytes = update(
            None,
            next,
            Mutation::Put(vec![0; MAX_DESCRIPTOR + 1].into()),
        )
        .bytes
        .to_vec();
        bytes[4] = SEALED;
        let bad = Image {
            version: ChunkVer(1),
            bytes: bytes.into(),
        };
        assert_eq!(
            check(&bad).unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        Ok(())
    }

    #[test]
    fn replacements_agree_with_and_without_the_old_bytes() -> Result<()> {
        let flags = FeatureFlags::DEFAULT;
        let old = update(None, id(1, 1, 5), write(0, "a longer value"));
        let prefix = covered_prefix(&old, MAX_VALUE as u32)?.unwrap();
        for op in [Mutation::Put("new".into()), Mutation::Seal("new".into())] {
            for request in [id(1, 1, 5), id(1, 1, 6), id(2, 1, 1)] {
                for guard in [
                    Guard::Any,
                    Guard::Absent,
                    Guard::Version(ChunkVer(0)),
                    Guard::Version(ChunkVer(1)),
                ] {
                    let covered =
                        draft_covered(&prefix, BytesMut::new(), request, guard, &op, flags);
                    assert_eq!(
                        covered.map(Outcome::image).map_err(|e| e.code()),
                        apply_guarded(Some(&old), request, guard, &op, flags).map_err(|e| e.code())
                    );
                }
            }
        }
        Ok(())
    }

    /// A patch is another way to write the same image.
    #[test]
    fn patches_lead_to_the_image_that_a_full_draft_builds() -> Result<()> {
        let mut image = update(None, id(1, 1, 1), Mutation::Put(vec![1; 100_000].into()));
        let (mut sequence, mut patches) = (1, 0);
        let texts = [
            Bytes::from(vec![7; 5000]),
            Bytes::from_static(b"x"),
            Bytes::from(vec![8; 26_000]),
        ];
        for n in 0..60u32 {
            let len = image.bytes.len() as u32;
            let offset = [0, 40_000, n * 1000, len - 74, len + 5][n as usize % 5];
            let op = Mutation::Write {
                offset,
                data: texts[n as usize % 3].clone(),
            };
            let flags = match n % 4 {
                0 => FeatureFlags::SKIP_DEDUPLICATION,
                _ => FeatureFlags::DEFAULT,
            };
            sequence += 1;
            // The first request of a channel adds a receipt.
            let request = id(1, 1 + (n / 20) as u16, sequence);
            let guard = [Guard::Any, Guard::Version(image.version)][n as usize % 2];
            let outline = Outline {
                prefix: covered_prefix(&image, u32::MAX)?.unwrap(),
                checksum: 5,
            };
            let patch = draft_patch(&outline, request, guard, &op, flags)?;
            let Outcome::Update(whole) = apply_guarded(Some(&image), request, guard, &op, flags)?
            else {
                panic!("not a repetition");
            };
            let Outcome::Update(patch) = patch else {
                panic!("not a repetition");
            };
            if let Some(patch) = patch {
                patches += 1;
                assert_eq!((patch.base, patch.base_checksum), (image.version, 5));
                assert_eq!(patch.version, whole.version);
                let mut bytes = image.bytes.to_vec();
                bytes.resize(patch.len as usize, 0);
                for (at, data) in &patch.changes {
                    bytes[*at as usize..][..data.len()].copy_from_slice(data);
                }
                assert_eq!(bytes, whole.bytes);
                assert!(patch.size() < 26_100);
            }
            image = whole;
            // Decisions without a new image are the same as well.
            let outline = Outline {
                prefix: covered_prefix(&image, u32::MAX)?.unwrap(),
                checksum: 6,
            };
            for guard in [guard, Guard::Absent, Guard::Version(ChunkVer(999))] {
                let whole = apply_guarded(Some(&image), request, guard, &op, flags);
                match (draft_patch(&outline, request, guard, &op, flags), whole) {
                    (Ok(Outcome::Duplicate(a)), Ok(Outcome::Duplicate(b))) => assert_eq!(a, b),
                    (Err(a), Err(b)) => assert_eq!(a.code(), b.code()),
                    (Ok(Outcome::Update(_)), Ok(Outcome::Update(_))) => {}
                    (a, b) => panic!("{a:?} but {b:?}"),
                }
            }
        }
        assert!(patches > 30, "{patches}");
        Ok(())
    }

    #[test]
    fn a_request_is_recognized_by_its_contents_and_by_older_receipts() {
        let data = |text: &'static str| Bytes::from_static(text.as_bytes());
        let write = |offset, text| Mutation::Write {
            offset,
            data: data(text),
        };
        let all = [
            write(0, "a"),
            write(1, "a"),
            write(0, "b"),
            write(0, "ab"),
            write(0, ""),
            Mutation::Put(data("a")),
            Mutation::Put(data("b")),
            Mutation::Seal(data("a")),
            Mutation::Remove,
        ];
        let guards = [Guard::Any, Guard::Absent, Guard::Version(ChunkVer(1))];
        let requests: Vec<_> = all
            .iter()
            .flat_map(|op| guards.map(|guard| (op, guard)))
            .collect();
        for (n, (op, guard)) in requests.iter().enumerate() {
            for (m, (other, theirs)) in requests.iter().enumerate() {
                for whole in [false, true] {
                    let receipt = other.hash(*theirs, whole);
                    assert_eq!(op.matches(*guard, &receipt), n == m, "{op:?} {other:?}");
                }
            }
        }
        // What those builds stored.
        let old = Sha256::digest(b"\x01\0\0\0\0a");
        assert!(write(0, "a").matches(Guard::Any, &old));
    }
}
