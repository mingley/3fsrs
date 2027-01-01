//! Internal schema codecs. Every variable field checks its size before copying.

use std::ops::{Deref, DerefMut};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ChainVersion, ChannelId, ChannelSeqNum, ChunkId,
    ChunkVer, ClientId, Gid, InodeId, NodeId, Result, RoutingInfoVersion, StatusCode, TargetId,
    ThreeFsError, Uid,
};

use crate::{MAX_PAYLOAD_LEN, RawPayload, invalid, protocol, too_old};

#[cfg(test)]
use super::golden::Seed;

/// The oldest format. Stores keep messages for longer than peers speak it.
const FIRST: u8 = 1;

pub trait Body: Sized {
    fn write(&self, out: &mut Writer) -> Result<()>;
    fn read(input: &mut Reader) -> Result<Self>;
    /// A value for the recorded messages in `tests/messages.txt`.
    #[cfg(test)]
    fn sample(seed: &mut super::golden::Seed) -> Self;
}

/// What a field of a later protocol number means to a peer that lacks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Added {
    /// The peer can act without it as if it had its default value. Leave it
    /// out if the peer is too old.
    Hint,
    /// Acting without it would be wrong. Unless it has its default value,
    /// fail instead of sending the message to a peer that is too old.
    #[allow(dead_code)] // not needed yet
    Must,
}

/// Collects a body in the format of one protocol number.
pub struct Writer {
    bytes: BytesMut,
    /// What comes before `bytes`, and its length.
    done: Vec<Bytes>,
    before: usize,
    /// Refer to data of at least this length instead of copying it.
    share: usize,
    format: u8,
    reader: u8,
    needs: u8,
}

/// Copying less than this costs no more than handling another piece.
const SHARED: usize = 8 << 10;

impl Writer {
    fn size(&self) -> usize {
        self.before + self.bytes.len()
    }

    fn into_payload(mut self) -> RawPayload {
        if self.done.is_empty() {
            return self.bytes.freeze().into();
        }
        self.done.push(self.bytes.freeze());
        RawPayload::from_pieces(self.done)
    }

    fn put_data(&mut self, data: &Bytes) {
        if data.len() < self.share {
            self.bytes.extend_from_slice(data);
            return;
        }
        let before = self.bytes.split().freeze();
        self.before += before.len() + data.len();
        self.done.extend([before, data.clone()]);
    }

    /// Say that only peers with this protocol number understand the message.
    pub fn need(&mut self, number: u8) {
        self.needs = self.needs.max(number);
    }

    pub fn added<T: Body + Default + PartialEq>(
        &mut self,
        since: u8,
        kind: Added,
        value: &T,
    ) -> Result<()> {
        if self.format >= since {
            return value.write(self);
        }
        if *value != T::default() && (kind == Added::Must || self.reader >= since) {
            self.need(since);
        }
        Ok(())
    }
}

impl Deref for Writer {
    type Target = BytesMut;

    fn deref(&self) -> &BytesMut {
        &self.bytes
    }
}

impl DerefMut for Writer {
    fn deref_mut(&mut self) -> &mut BytesMut {
        &mut self.bytes
    }
}

/// The rest of a body in the format of one protocol number.
pub struct Reader {
    bytes: Bytes,
    format: u8,
}

impl Reader {
    /// A field that is absent from older formats.
    pub fn added<T: Body + Default>(&mut self, since: u8) -> Result<T> {
        if self.format >= since {
            T::read(self)
        } else {
            Ok(T::default())
        }
    }
}

impl Deref for Reader {
    type Target = Bytes;

    fn deref(&self) -> &Bytes {
        &self.bytes
    }
}

impl DerefMut for Reader {
    fn deref_mut(&mut self) -> &mut Bytes {
        &mut self.bytes
    }
}

/// Uses the oldest format that can express the message, so that most changes
/// do not concern older readers at all. That format is the first byte.
///
/// `reader` is the number of whoever reads this, and `since` the lowest one
/// with which it makes sense.
pub(super) fn encode(reader: u8, since: u8, message: &impl Body) -> Result<Bytes> {
    let out = write(reader, since, message, usize::MAX)?;
    Ok(out.bytes.freeze())
}

/// Like [`encode`], for sending it. Large data is not copied. Also returns the
/// format.
pub(super) fn encode_payload(
    reader: u8,
    since: u8,
    message: &impl Body,
) -> Result<(u8, RawPayload)> {
    let out = write(reader, since, message, SHARED)?;
    Ok((out.format, out.into_payload()))
}

/// Like [`encode_payload`], without copying anything.
#[cfg(test)]
pub(super) fn pieces(reader: u8, since: u8, message: &impl Body) -> Result<RawPayload> {
    Ok(write(reader, since, message, 0)?.into_payload())
}

fn write(reader: u8, since: u8, message: &impl Body, share: usize) -> Result<Writer> {
    let mut format = since.max(FIRST);
    loop {
        let mut out = Writer {
            bytes: BytesMut::with_capacity(32),
            done: Vec::new(),
            before: 0,
            share,
            format,
            reader,
            needs: format,
        };
        out.put_u8(format);
        message.write(&mut out)?;
        if out.needs > reader {
            return Err(too_old(out.needs, reader));
        }
        if out.needs == format {
            if out.size() > MAX_PAYLOAD_LEN {
                return Err(invalid("oversized RPC body"));
            }
            return Ok(out);
        }
        format = out.needs;
    }
}

pub(super) fn decode<T: Body>(payload: &Bytes) -> Result<T> {
    let mut bytes = payload.clone();
    let format = bytes
        .try_get_u8()
        .map_err(|_| invalid("missing message format"))?;
    if !(FIRST..=protocol::CURRENT).contains(&format) {
        return Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            format!(
                "message has format {format}, this build reads {FIRST} to {}",
                protocol::CURRENT
            ),
        ));
    }
    let mut input = Reader { bytes, format };
    let message = T::read(&mut input)?;
    if !input.is_empty() {
        return Err(invalid("trailing bytes in RPC body"));
    }
    Ok(message)
}

macro_rules! integer {
    ($ty:ty, $put:ident, $get:ident) => {
        impl Body for $ty {
            fn write(&self, out: &mut Writer) -> Result<()> {
                out.$put(*self);
                Ok(())
            }

            fn read(input: &mut Reader) -> Result<Self> {
                input.$get().map_err(|_| invalid("truncated RPC integer"))
            }

            #[cfg(test)]
            fn sample(seed: &mut Seed) -> Self {
                seed.number() as $ty
            }
        }
    };
}

integer!(u8, put_u8, try_get_u8);
integer!(u16, put_u16, try_get_u16);
integer!(u32, put_u32, try_get_u32);
integer!(u64, put_u64, try_get_u64);
integer!(u128, put_u128, try_get_u128);
integer!(i64, put_i64, try_get_i64);

macro_rules! id {
    ($($name:ident),+) => {$(
        impl Body for $name {
            fn write(&self, out: &mut Writer) -> Result<()> {
                self.get().write(out)
            }

            fn read(input: &mut Reader) -> Result<Self> {
                Ok(Self(Body::read(input)?))
            }

            #[cfg(test)]
            fn sample(seed: &mut Seed) -> Self {
                Self(Body::sample(seed))
            }
        }
    )+};
}

id!(
    ChainId,
    ChainTableId,
    ChainTableVersion,
    ChainVersion,
    ChannelId,
    ChannelSeqNum,
    ChunkVer,
    ClientId,
    Gid,
    InodeId,
    NodeId,
    RoutingInfoVersion,
    TargetId,
    Uid
);

impl Body for Bytes {
    fn write(&self, out: &mut Writer) -> Result<()> {
        if self.len() > MAX_PAYLOAD_LEN.saturating_sub(out.size() + 4) {
            return Err(invalid("oversized RPC bytes"));
        }
        out.put_u32(self.len() as u32);
        out.put_data(self);
        Ok(())
    }

    fn read(input: &mut Reader) -> Result<Self> {
        let len = u32::read(input)? as usize;
        if len > input.len() {
            return Err(invalid("truncated RPC bytes"));
        }
        Ok(input.split_to(len))
    }

    #[cfg(test)]
    fn sample(seed: &mut Seed) -> Self {
        Self::from(String::sample(seed))
    }
}

impl Body for ChunkId {
    fn write(&self, out: &mut Writer) -> Result<()> {
        let bytes = self.as_bytes();
        if bytes.is_empty() || bytes.len() > u16::MAX as usize {
            return Err(invalid("invalid chunk ID length"));
        }
        out.put_u16(bytes.len() as u16);
        out.extend_from_slice(bytes);
        Ok(())
    }

    fn read(input: &mut Reader) -> Result<Self> {
        let len = input
            .try_get_u16()
            .map_err(|_| invalid("missing chunk ID length"))? as usize;
        if len == 0 || len > input.len() {
            return Err(invalid("invalid chunk ID length"));
        }
        Ok(ChunkId::new(input.split_to(len).to_vec()))
    }

    #[cfg(test)]
    fn sample(seed: &mut Seed) -> Self {
        Self::new(String::sample(seed).as_bytes())
    }
}

impl Body for bool {
    fn write(&self, out: &mut Writer) -> Result<()> {
        u8::from(*self).write(out)
    }

    fn read(input: &mut Reader) -> Result<Self> {
        match u8::read(input)? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid("invalid RPC boolean")),
        }
    }

    #[cfg(test)]
    fn sample(seed: &mut Seed) -> Self {
        seed.pick(2) == 0
    }
}

impl Body for String {
    fn write(&self, out: &mut Writer) -> Result<()> {
        if self.len() > MAX_PAYLOAD_LEN.saturating_sub(out.size() + 4) {
            return Err(invalid("oversized RPC string"));
        }
        out.put_u32(self.len() as u32);
        out.extend_from_slice(self.as_bytes());
        Ok(())
    }

    fn read(input: &mut Reader) -> Result<Self> {
        String::from_utf8(Bytes::read(input)?.to_vec())
            .map_err(|_| invalid("RPC string is not UTF-8"))
    }

    #[cfg(test)]
    fn sample(seed: &mut Seed) -> Self {
        format!("s{}", seed.number())
    }
}

/// A presence flag followed by the value, if any.
impl<T: Body> Body for Option<T> {
    fn write(&self, out: &mut Writer) -> Result<()> {
        self.is_some().write(out)?;
        self.as_ref().map_or(Ok(()), |value| value.write(out))
    }

    fn read(input: &mut Reader) -> Result<Self> {
        bool::read(input)?.then(|| T::read(input)).transpose()
    }

    #[cfg(test)]
    fn sample(seed: &mut Seed) -> Self {
        (seed.pick(2) == 0).then(|| T::sample(seed))
    }
}

/// A u32 count followed by the items.
impl<T: Body> Body for Vec<T> {
    fn write(&self, out: &mut Writer) -> Result<()> {
        let count = u32::try_from(self.len()).map_err(|_| invalid("oversized RPC list"))?;
        count.write(out)?;
        for item in self {
            item.write(out)?;
            if out.size() > MAX_PAYLOAD_LEN {
                return Err(invalid("oversized RPC list"));
            }
        }
        Ok(())
    }

    fn read(input: &mut Reader) -> Result<Self> {
        let count = u32::read(input)?;
        // Grow with the decoded items. The peer's count is not a safe size,
        // and an item that uses no input could repeat for free.
        let mut items = Vec::new();
        for _ in 0..count {
            let before = input.len();
            items.push(T::read(input)?);
            if input.len() == before {
                return Err(invalid("empty item in RPC list"));
            }
        }
        Ok(items)
    }

    #[cfg(test)]
    fn sample(seed: &mut Seed) -> Self {
        (0..2).map(|_| T::sample(seed)).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip<T: Body + PartialEq + std::fmt::Debug>(value: T) {
        let bytes = encode(1, 1, &value).unwrap();
        assert_eq!(decode::<T>(&bytes).unwrap(), value);
        for cut in 0..bytes.len() {
            assert!(decode::<T>(&bytes.slice(..cut)).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn composite_fields_round_trip_and_reject_every_truncation() {
        round_trip(vec![Some("a".to_owned()), None, Some(String::new())]);
        round_trip(Vec::<u64>::new());
        round_trip(vec![true, false]);
        round_trip(-3_i64);
        round_trip((1_u16..4).collect::<Vec<_>>());
    }

    #[test]
    fn malformed_composites_fail_without_large_allocations() {
        assert!(decode::<bool>(&Bytes::from_static(&[1, 2])).is_err());
        assert!(decode::<Vec<u64>>(&Bytes::from_static(&[1, 255, 255, 255, 255])).is_err());
        assert!(decode::<String>(&Bytes::from_static(&[1, 0, 0, 0, 1, 255])).is_err());
    }
}
