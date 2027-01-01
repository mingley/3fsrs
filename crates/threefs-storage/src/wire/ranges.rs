//! Method 111. The common request key is range zero's ID. After a u16
//! count, each row has an ID (omitted for row zero), u32 offset and u32
//! length. Replies preserve order. Only live rows include a data length
//! and logical bytes. A zero-length read at EOF remains a live result. A
//! sealed row has a version, a length and its complete descriptor.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{ChunkId, ChunkVer, Result};
use threefs_proto::RawPayload;

use super::{MAX_KEY, SCHEMA, get_id, invalid, put_id};
use crate::{MAX_BATCH_READS, MAX_DESCRIPTOR, MAX_VALUE, ReadRange, batch};

const ABSENT: u8 = 0;
const LIVE: u8 = 1;
const DIRTY: u8 = 2;
const DIRTY_FLOOR: u8 = 3;
const TOMBSTONE: u8 = 4;
const SEALED: u8 = 5;

// Schema, chain, epoch, count, then the IDs (including the first) and ranges.
const REQUEST_HEADER: usize = 1 + 4 + 4 + 2;
const _: () = {
    assert!(MAX_BATCH_READS <= u16::MAX as usize);
    assert!(REQUEST_HEADER + MAX_BATCH_READS * (10 + MAX_KEY) <= threefs_proto::MAX_PAYLOAD_LEN);
    assert!(
        3 + MAX_BATCH_READS * (9 + MAX_DESCRIPTOR) + MAX_VALUE <= threefs_proto::MAX_PAYLOAD_LEN
    );
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadPart {
    Dirty(Option<ChunkVer>),
    Clean {
        version: Option<ChunkVer>,
        data: Option<Bytes>,
    },
    /// Clean, but the ranges do not apply to what the key holds.
    Sealed {
        version: ChunkVer,
        descriptor: Bytes,
    },
}

fn count(input: &mut impl Buf) -> Result<usize> {
    let n = usize::from(input.try_get_u16().map_err(|_| invalid())?);
    if !(1..=MAX_BATCH_READS).contains(&n) {
        return Err(invalid());
    }
    Ok(n)
}

pub(super) fn request_size(first: &ChunkId, ranges: &[ReadRange]) -> Result<usize> {
    batch::validate(ranges)?;
    if &ranges[0].id != first {
        return Err(invalid());
    }
    Ok(REQUEST_HEADER
        + ranges
            .iter()
            .map(|r| 10 + r.id.as_bytes().len())
            .sum::<usize>())
}

pub(super) fn write_ranges(out: &mut BytesMut, ranges: &[ReadRange]) -> Result<()> {
    out.put_u16(ranges.len() as u16);
    for (index, row) in ranges.iter().enumerate() {
        if index != 0 {
            put_id(out, Some(&row.id))?;
        }
        out.put_u32(row.offset);
        out.put_u32(row.len);
    }
    Ok(())
}

pub(super) fn read_ranges(first: &[u8], input: &mut Bytes) -> Result<Vec<ReadRange>> {
    let n = count(input)?;
    let mut ranges = Vec::with_capacity(n);
    for index in 0..n {
        let id = if index == 0 {
            ChunkId::new(first)
        } else {
            get_id(input)?.ok_or_else(invalid)?
        };
        ranges.push(ReadRange {
            id,
            offset: input.try_get_u32().map_err(|_| invalid())?,
            len: input.try_get_u32().map_err(|_| invalid())?,
        });
    }
    batch::validate(&ranges)?;
    Ok(ranges)
}

/// Append one reply per validated range directly into the outgoing frame.
/// A partial frame never leaves the replica, even if the last lookup fails.
pub struct BatchEncoder<'a> {
    remaining: &'a [ReadRange],
    /// What comes before `out`.
    done: Vec<Bytes>,
    out: BytesMut,
}

/// Larger data is not copied into the reply.
pub const SHARED_BYTES: usize = 8 << 10;

impl<'a> BatchEncoder<'a> {
    pub fn new(ranges: &'a [ReadRange]) -> Result<Self> {
        batch::validate(ranges)?;
        let copied = ranges.iter().map(|r| r.len as usize);
        let payload: usize = copied.filter(|len| *len < SHARED_BYTES).sum();
        let mut out = BytesMut::with_capacity(3 + 9 * ranges.len() + payload);
        out.put_u8(SCHEMA);
        out.put_u16(ranges.len() as u16);
        Ok(Self {
            remaining: ranges,
            done: Vec::new(),
            out,
        })
    }

    pub fn push(&mut self, part: &ReadPart) -> Result<()> {
        let (range, rest) = self.remaining.split_first().ok_or_else(invalid)?;
        let out = &mut self.out;
        let (tag, version, bytes) = match part {
            ReadPart::Dirty(None) => (DIRTY, None, None),
            ReadPart::Dirty(Some(ver)) => (DIRTY_FLOOR, Some(ver), None),
            ReadPart::Clean {
                version: None,
                data: None,
            } => (ABSENT, None, None),
            ReadPart::Clean {
                version: Some(ver),
                data: None,
            } => (TOMBSTONE, Some(ver), None),
            ReadPart::Clean {
                version: Some(ver),
                data: Some(data),
            } => (LIVE, Some(ver), Some(data)),
            ReadPart::Sealed {
                version,
                descriptor,
            } => (SEALED, Some(version), Some(descriptor)),
            ReadPart::Clean {
                version: None,
                data: Some(_),
            } => return Err(invalid()),
        };
        let limit = if tag == SEALED {
            MAX_DESCRIPTOR
        } else {
            (range.len as usize).min(MAX_VALUE - range.offset as usize)
        };
        if bytes.is_some_and(|data| data.len() > limit) {
            return Err(invalid());
        }
        if version.is_some_and(|ver| ver.get() == 0) {
            return Err(invalid());
        }
        out.put_u8(tag);
        if let Some(ver) = version {
            out.put_u32(ver.get());
        }
        if let Some(data) = bytes {
            out.put_u32(data.len() as u32);
            if data.len() < SHARED_BYTES {
                out.put_slice(data);
            } else {
                self.done.extend([out.split().freeze(), data.clone()]);
            }
        }
        self.remaining = rest;
        Ok(())
    }

    /// Most replies stay within the process, so nothing is checksummed yet.
    pub fn finish(mut self) -> Result<RawPayload> {
        if !self.remaining.is_empty() {
            return Err(invalid());
        }
        self.done.push(self.out.freeze());
        Ok(RawPayload::from_pieces(self.done))
    }
}

pub(super) fn decode_reply(input: &mut impl Buf) -> Result<Vec<ReadPart>> {
    let n = count(input)?;
    let mut parts = Vec::with_capacity(n);
    let mut remaining = MAX_VALUE;
    for _ in 0..n {
        let tag = input.try_get_u8().map_err(|_| invalid())?;
        let version = match tag {
            ABSENT | DIRTY => None,
            LIVE | DIRTY_FLOOR | TOMBSTONE | SEALED => {
                let raw = input.try_get_u32().map_err(|_| invalid())?;
                if raw == 0 {
                    return Err(invalid());
                }
                Some(ChunkVer(raw))
            }
            _ => return Err(invalid()),
        };
        let part = match tag {
            DIRTY | DIRTY_FLOOR => ReadPart::Dirty(version),
            SEALED => {
                let len = input.try_get_u32().map_err(|_| invalid())? as usize;
                if len > MAX_DESCRIPTOR || len > input.remaining() {
                    return Err(invalid());
                }
                ReadPart::Sealed {
                    version: version.ok_or_else(invalid)?,
                    descriptor: input.copy_to_bytes(len),
                }
            }
            LIVE => {
                let len = input.try_get_u32().map_err(|_| invalid())? as usize;
                remaining = remaining.checked_sub(len).ok_or_else(invalid)?;
                if len > input.remaining() {
                    return Err(invalid());
                }
                ReadPart::Clean {
                    version,
                    data: Some(input.copy_to_bytes(len)),
                }
            }
            _ => ReadPart::Clean {
                version,
                data: None,
            },
        };
        parts.push(part);
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{Reply, Request};
    use threefs_core::{ChainId, ChainVersion};
    use threefs_proto::MessagePacket;

    fn row(id: u8, offset: u32, len: u32) -> ReadRange {
        ReadRange {
            id: ChunkId::new([id]),
            offset,
            len,
        }
    }

    fn packet(ranges: Vec<ReadRange>) -> Result<MessagePacket> {
        Request::ReadBatch(ranges).packet(ChainId(3), ChainVersion(2), &ChunkId::new([1]), 7)
    }

    fn live(bytes: Bytes) -> ReadPart {
        ReadPart::Clean {
            version: Some(ChunkVer(1)),
            data: Some(bytes),
        }
    }

    #[test]
    fn batch_request_checks_count_budget_and_common_key() -> Result<()> {
        let first = row(1, 0, 1);
        let last = row(2, MAX_VALUE as u32, 1);
        assert!(packet(Vec::new()).is_err());
        assert!(packet(vec![first.clone(); MAX_BATCH_READS + 1]).is_err());
        assert!(packet(vec![last.clone()]).is_err());
        let mut req = packet(vec![first, last])?;
        let bytes = req.payload.as_bytes().to_vec();
        assert_eq!(bytes.len(), REQUEST_HEADER + 2 * 11);
        // The first key is encoded only in the request header.
        assert_eq!(&bytes[9..14], &[0, 1, 1, 0, 2]);
        for (pos, bad) in [
            (12, 0u16),
            (12, MAX_BATCH_READS as u16 + 1),
            (22, 0),
            (22, MAX_KEY as u16 + 1),
        ] {
            let mut copy = bytes.clone();
            copy[pos..pos + 2].copy_from_slice(&bad.to_be_bytes());
            req.payload = copy.into();
            assert!(Request::decode(&req).is_err());
        }
        for (pos, bad) in [
            (14, MAX_VALUE as u32 + 1),
            (18, 0),
            (18, MAX_VALUE as u32),
            (29, u32::MAX),
        ] {
            let mut copy = bytes.clone();
            copy[pos..pos + 4].copy_from_slice(&bad.to_be_bytes());
            req.payload = copy.into();
            assert!(Request::decode(&req).is_err());
        }
        Ok(())
    }

    #[test]
    fn batch_encoder_rejects_invalid_parts_and_overlong_reads() -> Result<()> {
        let req = packet(vec![row(1, MAX_VALUE as u32 - 1, 2)])?;
        for parts in [
            vec![],
            vec![ReadPart::Dirty(None); 2],
            vec![ReadPart::Dirty(Some(ChunkVer(0)))],
            vec![ReadPart::Clean {
                version: None,
                data: Some(Bytes::new()),
            }],
            vec![ReadPart::Clean {
                version: Some(ChunkVer(0)),
                data: None,
            }],
            vec![live("xy".into())],
        ] {
            assert!(Reply::Batch(parts).packet(&req).is_err());
        }
        let small = packet(vec![row(1, 0, 1)])?;
        assert!(
            Reply::Batch(vec![live("xy".into())])
                .packet(&small)
                .is_err()
        );
        let valid = Reply::Batch(vec![live("x".into())]);
        assert_eq!(Reply::decode(&valid.packet(&req)?)?, valid);
        Ok(())
    }

    #[test]
    fn batch_decoder_rejects_unknown_tags_zero_versions_and_excess_bytes() -> Result<()> {
        let req = packet(vec![row(1, 0, 1)])?;
        for tag in 6..=u8::MAX {
            assert!(Reply::decode(&req.response(vec![SCHEMA, 0, 1, tag])).is_err());
        }
        for tag in [LIVE, DIRTY_FLOOR, TOMBSTONE, SEALED] {
            let mut payload = vec![SCHEMA, 0, 1, tag, 0, 0, 0, 0];
            if matches!(tag, LIVE | SEALED) {
                payload.extend_from_slice(&0u32.to_be_bytes());
            }
            assert!(Reply::decode(&req.response(payload)).is_err());
        }
        for n in [0, MAX_BATCH_READS as u16 + 1] {
            let mut payload = vec![SCHEMA];
            payload.extend_from_slice(&n.to_be_bytes());
            payload.resize(3 + n as usize, ABSENT);
            assert!(Reply::decode(&req.response(payload)).is_err());
        }
        let mut payload = BytesMut::new();
        payload.put_u8(SCHEMA);
        payload.put_u16(2);
        for size in [MAX_VALUE, 1] {
            payload.put_u8(LIVE);
            payload.put_u32(1);
            payload.put_u32(size as u32);
            payload.resize(payload.len() + size, 0);
        }
        assert!(Reply::decode(&req.response(payload.freeze())).is_err());
        Ok(())
    }

    #[test]
    fn full_width_batch_shares_the_decoded_payload() -> Result<()> {
        let len = MAX_VALUE / MAX_BATCH_READS;
        let ranges: Vec<_> = (0..MAX_BATCH_READS)
            .map(|n| ReadRange {
                id: ChunkId::new(vec![n as u8; MAX_KEY]),
                offset: 0,
                len: len as u32,
            })
            .collect();
        let id = ranges[0].id.clone();
        let op = Request::ReadBatch(ranges);
        let req = op.packet(ChainId(3), ChainVersion(2), &id, 7)?;
        assert_eq!(
            req.payload.bytes().len(),
            REQUEST_HEADER + (10 + MAX_KEY) * MAX_BATCH_READS
        );
        assert_eq!(Request::decode(&req)?.3, op);
        let reply = Reply::Batch(vec![live(vec![5; len].into()); MAX_BATCH_READS]);
        let message = MessagePacket::decode(reply.packet(&req)?.encode()?)?;
        assert_eq!(
            message.payload.bytes().len(),
            3 + 9 * MAX_BATCH_READS + MAX_VALUE
        );
        let decoded = Reply::decode(&message)?;
        assert_eq!(decoded, reply);
        let Reply::Batch(parts) = decoded else {
            unreachable!()
        };
        let ReadPart::Clean {
            data: Some(data), ..
        } = &parts[0]
        else {
            unreachable!()
        };
        assert_eq!(data.as_ptr(), message.payload.as_bytes()[12..].as_ptr());
        Ok(())
    }
}
