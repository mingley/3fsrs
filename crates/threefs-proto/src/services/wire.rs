//! Internal schema codecs. Every variable field checks its size before copying.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ChainVersion, ChannelId, ChannelSeqNum, ChunkId,
    ChunkVer, ClientId, Gid, InodeId, NodeId, Result, RoutingInfoVersion, StatusCode, TargetId,
    ThreeFsError, Uid,
};

use crate::{MAX_PAYLOAD_LEN, invalid};

pub trait Body: Sized {
    fn write(&self, out: &mut BytesMut) -> Result<()>;
    fn read(input: &mut Bytes) -> Result<Self>;
}

pub(super) fn encode(version: u8, message: &impl Body) -> Result<Bytes> {
    let mut out = BytesMut::with_capacity(32);
    out.put_u8(version);
    message.write(&mut out)?;
    if out.len() > MAX_PAYLOAD_LEN {
        return Err(invalid("oversized RPC body"));
    }
    Ok(out.freeze())
}

pub(super) fn decode<T: Body>(version: u8, payload: &Bytes) -> Result<T> {
    let mut input = payload.clone();
    if input
        .try_get_u8()
        .map_err(|_| invalid("missing schema version"))?
        != version
    {
        return Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            "unsupported RPC schema",
        ));
    }
    let message = T::read(&mut input)?;
    if !input.is_empty() {
        return Err(invalid("trailing bytes in RPC body"));
    }
    Ok(message)
}

macro_rules! integer {
    ($ty:ty, $put:ident, $get:ident) => {
        impl Body for $ty {
            fn write(&self, out: &mut BytesMut) -> Result<()> {
                out.$put(*self);
                Ok(())
            }

            fn read(input: &mut Bytes) -> Result<Self> {
                input.$get().map_err(|_| invalid("truncated RPC integer"))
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
            fn write(&self, out: &mut BytesMut) -> Result<()> {
                self.get().write(out)
            }

            fn read(input: &mut Bytes) -> Result<Self> {
                Ok(Self(Body::read(input)?))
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
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        if self.len() > MAX_PAYLOAD_LEN.saturating_sub(out.len() + 4) {
            return Err(invalid("oversized RPC bytes"));
        }
        out.put_u32(self.len() as u32);
        out.extend_from_slice(self);
        Ok(())
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        let len = u32::read(input)? as usize;
        if len > input.len() {
            return Err(invalid("truncated RPC bytes"));
        }
        Ok(input.split_to(len))
    }
}

impl Body for ChunkId {
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        let bytes = self.as_bytes();
        if bytes.is_empty() || bytes.len() > u16::MAX as usize {
            return Err(invalid("invalid chunk ID length"));
        }
        out.put_u16(bytes.len() as u16);
        out.extend_from_slice(bytes);
        Ok(())
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        let len = input
            .try_get_u16()
            .map_err(|_| invalid("missing chunk ID length"))? as usize;
        if len == 0 || len > input.len() {
            return Err(invalid("invalid chunk ID length"));
        }
        Ok(ChunkId::new(input.split_to(len).to_vec()))
    }
}

impl Body for bool {
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        u8::from(*self).write(out)
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        match u8::read(input)? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid("invalid RPC boolean")),
        }
    }
}

impl Body for String {
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        if self.len() > MAX_PAYLOAD_LEN.saturating_sub(out.len() + 4) {
            return Err(invalid("oversized RPC string"));
        }
        out.put_u32(self.len() as u32);
        out.extend_from_slice(self.as_bytes());
        Ok(())
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        String::from_utf8(Bytes::read(input)?.to_vec())
            .map_err(|_| invalid("RPC string is not UTF-8"))
    }
}

/// A presence flag followed by the value, if any.
impl<T: Body> Body for Option<T> {
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        self.is_some().write(out)?;
        self.as_ref().map_or(Ok(()), |value| value.write(out))
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        bool::read(input)?.then(|| T::read(input)).transpose()
    }
}

/// A u32 count followed by the items.
impl<T: Body> Body for Vec<T> {
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        let count = u32::try_from(self.len()).map_err(|_| invalid("oversized RPC list"))?;
        count.write(out)?;
        for item in self {
            item.write(out)?;
            if out.len() > MAX_PAYLOAD_LEN {
                return Err(invalid("oversized RPC list"));
            }
        }
        Ok(())
    }

    fn read(input: &mut Bytes) -> Result<Self> {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip<T: Body + PartialEq + std::fmt::Debug>(value: T) {
        let bytes = encode(1, &value).unwrap();
        assert_eq!(decode::<T>(1, &bytes).unwrap(), value);
        for cut in 0..bytes.len() {
            assert!(decode::<T>(1, &bytes.slice(..cut)).is_err(), "cut at {cut}");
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
        assert!(decode::<bool>(1, &Bytes::from_static(&[1, 2])).is_err());
        assert!(decode::<Vec<u64>>(1, &Bytes::from_static(&[1, 255, 255, 255, 255])).is_err());
        assert!(decode::<String>(1, &Bytes::from_static(&[1, 0, 0, 0, 1, 255])).is_err());
    }
}
