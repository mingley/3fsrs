//! Internal schema codecs. Every variable field checks its size before copying.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, InodeId, NodeId, Result, RoutingInfoVersion,
    StatusCode, ThreeFsError,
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

integer!(u32, put_u32, try_get_u32);
integer!(u64, put_u64, try_get_u64);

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
    ChainVersion,
    ChunkVer,
    InodeId,
    NodeId,
    RoutingInfoVersion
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
