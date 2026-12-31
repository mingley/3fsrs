//! Atomic per-key state for chain replication. A single physical chunk holds
//! both the logical value (or tombstone) and the last successful receipt for
//! each client channel. Tail commit, recovery and resync therefore cannot
//! publish a mutation without its retry decision.
//!
//! Version 1, network byte order. After the magic, a live bit, reserved zero,
//! u16 receipt count and u32 logical length precede sorted fixed-width rows
//! and the logical bytes. The outer chunk and RPC provide CRC32C protection.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use sha2::{Digest, Sha256};
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkVer, ClientId, FeatureFlags, Result, StatusCode, ThreeFsError,
};

use crate::wire::{Image, MAX_IMAGE};

/// Reserve enough metadata space even when a full-size value gains new writers.
pub const MAX_VALUE: usize = MAX_IMAGE - 16 * 1024;
/// Never evict a channel while an old request might still arrive.
pub const MAX_RECEIPTS: usize = 256;

const MAGIC: &[u8; 4] = b"3FV\x01";
const HEADER_LEN: usize = 12;
// Client, channel, sequence, resulting chunk version, SHA-256 of the mutation.
const ROW_LEN: usize = 16 + 2 + 8 + 4 + 32;
type Row = [u8; ROW_LEN];
const _: () = assert!(HEADER_LEN + MAX_RECEIPTS * ROW_LEN + MAX_VALUE <= MAX_IMAGE);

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
    /// Retain the chunk version and receipts in a durable tombstone.
    Remove,
}

impl Mutation {
    // Tags and fixed-width arguments distinguish operations even when they
    // happen to produce identical bytes. Transport flags do not change intent.
    fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        match self {
            Self::Write { offset, data } => {
                hash.update([1]);
                hash.update(offset.to_be_bytes());
                hash.update(data);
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
        }
        hash.finalize().into()
    }

    pub(crate) fn checked_end(&self) -> Result<usize> {
        let end = match self {
            Self::Write { offset, data } => (*offset as usize).checked_add(data.len()),
            Self::Truncate(n) | Self::Extend(n) => Some(*n as usize),
            Self::Remove => Some(0),
        };
        end.filter(|&n| n <= MAX_VALUE).ok_or_else(|| {
            ThreeFsError::new(StatusCode::InvalidArgument, "mutation exceeds chunk limit")
        })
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

#[derive(Default)]
struct Value<'a> {
    rows: &'a [Row],
    data: Option<&'a [u8]>,
}

impl<'a> Value<'a> {
    fn parse(image: &'a Image) -> Result<Self> {
        Self::decode(image, None)
    }

    // Nonzero coverage is valid only for the metadata-only response to
    // an offset-zero write. Ordinary data paths insist on a full image.
    fn decode(image: &'a Image, coverage: Option<usize>) -> Result<Self> {
        let mut input = image.bytes.as_ref();
        if input.len() < HEADER_LEN || !input.starts_with(MAGIC) || image.version.get() == 0 {
            return Err(corrupt());
        }
        input.advance(MAGIC.len());
        let live = input.get_u8();
        let reserved = input.get_u8();
        let count = usize::from(input.get_u16());
        let len = input.get_u32() as usize;
        if live > 1
            || reserved != 0
            || (live == 0 && len != 0)
            || count > MAX_RECEIPTS
            || count > image.version.get() as usize
            || len > MAX_VALUE
            || match coverage {
                None => input.len() != count * ROW_LEN + len,
                Some(n) => len == 0 || len > n || input.len() != count * ROW_LEN,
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
            data: (live == 1).then_some(data),
        })
    }
}

/// Share the immutable data slice without copying the table or logical value.
pub(crate) fn read(image: &Image) -> Result<Option<Bytes>> {
    Ok(Value::parse(image)?
        .data
        .map(|data| image.bytes.slice_ref(data)))
}

/// Keep the original header and every retry receipt. The resulting prefix
/// is intentionally invalid as an ordinary image because data is missing.
pub(crate) fn covered_prefix(image: &Image, coverage: u32) -> Result<Option<Image>> {
    let data = Value::parse(image)?.data.unwrap_or_default();
    if data.is_empty() || data.len() > coverage as usize {
        return Ok(None);
    }
    Ok(Some(Image {
        version: image.version,
        bytes: image.bytes.slice(..image.bytes.len() - data.len()),
    }))
}

/// Whether an omitted value is live, non-empty and at most `coverage` bytes.
pub(crate) fn is_covered(prefix: &Image, coverage: u32) -> bool {
    Value::decode(prefix, Some(coverage as usize)).is_ok()
}

pub(crate) fn draft_covered(
    old: &Image,
    prefix: BytesMut,
    request: RequestId,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Draft>> {
    let Mutation::Write { offset: 0, data } = op else {
        return Err(corrupt());
    };
    // Since old.len() <= data.len(), applying to an empty live data slice
    // produces exactly the same bytes and retry decision as a full read.
    let previous = Value::decode(old, Some(data.len()))?;
    apply_to(old.version.get(), previous, prefix, request, op, flags)
}

pub(crate) fn draft(
    previous: Option<&Image>,
    prefix: BytesMut,
    request: RequestId,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Draft>> {
    let current = previous.map_or(0, |image| image.version.get());
    let value = previous.map(Value::parse).transpose()?.unwrap_or_default();
    apply_to(current, value, prefix, request, op, flags)
}

fn apply_to(
    current: u32,
    Value { rows, data }: Value<'_>,
    prefix: BytesMut,
    request: RequestId,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome<Draft>> {
    let end = op.checked_end()?;
    // Decide retries before checking liveness. In particular a retried remove
    // succeeds with its original version, even after the key was recreated.
    let replacement = if flags.contains(FeatureFlags::SKIP_DEDUPLICATION) {
        None
    } else {
        Some(
            match rows.binary_search_by_key(&request.key(), |r| receipt(r).0.key()) {
                Ok(index) => {
                    let (prior, version, expected) = receipt(&rows[index]);
                    if request.sequence == prior.sequence && expected == op.digest() {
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

    if data.is_none() && !matches!(op, Mutation::Write { .. }) {
        return Err(ThreeFsError::new(StatusCode::NotFound, "chunk not found"));
    }
    let count = rows.len() + usize::from(replacement.as_ref().is_some_and(|r| r.is_empty()));
    if count > MAX_RECEIPTS {
        return Err(ThreeFsError::new(
            StatusCode::Unavailable,
            "chunk receipt table full",
        ));
    }
    let old = data.unwrap_or_default();
    let len = match op {
        Mutation::Write { .. } | Mutation::Extend(_) => old.len().max(end),
        Mutation::Truncate(_) | Mutation::Remove => end,
    };
    let version = ChunkVer(current.checked_add(1).ok_or_else(|| {
        ThreeFsError::new(StatusCode::VersionMismatch, "chunk version exhausted")
    })?);
    let size = HEADER_LEN + count * ROW_LEN + len;
    let total = prefix.len() + 8 + size;
    let mut out = prefix;
    out.reserve(total - out.len());
    out.put_u32(version.get());
    out.put_u32(size as u32);
    out.put_slice(MAGIC);
    out.put_u8(u8::from(!matches!(op, Mutation::Remove)));
    out.put_u8(0);
    out.put_u16(count as u16);
    out.put_u32(len as u32);
    if let Some(range) = replacement {
        out.put_slice(rows[..range.start].as_flattened());
        out.put_u128(request.client.get());
        out.put_u16(request.channel.get());
        out.put_u64(request.sequence.get());
        out.put_u32(version.get());
        out.put_slice(&op.digest());
        out.put_slice(rows[range.end..].as_flattened());
    } else {
        out.put_slice(rows.as_flattened());
    }

    // Build the new value once. Avoid copying any overwritten bytes.
    if let Mutation::Write { offset, data } = op {
        let start = *offset as usize;
        out.put_slice(&old[..start.min(old.len())]);
        out.resize(total - len + start, 0);
        out.put_slice(data);
        out.put_slice(&old[end.min(old.len())..]);
    } else {
        out.put_slice(&old[..len.min(old.len())]);
        out.resize(total, 0);
    }
    debug_assert_eq!(out.len(), total);
    Ok(Outcome::Update(Draft {
        version,
        body: out.freeze(),
    }))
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
    Ok(draft(previous, BytesMut::new(), request, op, flags)?.image())
}

#[cfg(test)]
pub(crate) fn apply_covered(
    old: &Image,
    request: RequestId,
    op: &Mutation,
    flags: FeatureFlags,
) -> Result<Outcome> {
    Ok(draft_covered(old, BytesMut::new(), request, op, flags)?.image())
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
}
