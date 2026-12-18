//! Immutable, shareable regions. The last owner of any nonempty slice keeps
//! the allocation alive, including while a request is queued or in flight.

use std::ops::Range;

use bytes::Bytes;
use threefs_core::{Result, StatusCode, ThreeFsError};

/// Local view of a transport buffer. The portable implementation needs no
/// hardware registration. A future device implementation must hold its memory
/// registration for the lifetime of the shared Bytes owner.
pub trait RegisteredBuf: Send + Sync {
    fn bytes(&self) -> &Bytes;

    /// Offsets are relative to this view, never to the original allocation.
    fn slice(&self, range: Range<usize>) -> Result<BufSlice> {
        let bytes = self.bytes();
        if bytes.get(range.clone()).is_none() {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "buffer slice outside registered region",
            ));
        }
        Ok(BufSlice(bytes.slice(range)))
    }
}

/// A zero-copy view suitable for passing directly to a packet constructor.
#[derive(Debug, Clone)]
pub struct BufSlice(Bytes);

impl RegisteredBuf for BufSlice {
    fn bytes(&self) -> &Bytes {
        &self.0
    }
}

impl From<BufSlice> for Bytes {
    fn from(slice: BufSlice) -> Self {
        slice.0
    }
}

/// 4 KiB-aligned portable storage. Initializers have exclusive access until
/// publication. Subsequent views can only read and share the backing bytes.
#[derive(Debug, Clone)]
pub struct OwnedBuf(Bytes);

impl OwnedBuf {
    pub const ALIGNMENT: usize = 4096;

    pub fn try_init(len: usize, fill: impl FnOnce(&mut [u8]) -> Result<()>) -> Result<Self> {
        let invalid_size =
            || ThreeFsError::new(StatusCode::InvalidArgument, "invalid buffer length");
        if len == 0 {
            return Err(invalid_size());
        }
        let capacity = len
            .checked_add(Self::ALIGNMENT - 1)
            .ok_or_else(invalid_size)?;
        let mut data = Vec::new();
        data.try_reserve_exact(capacity)
            .map_err(|_| ThreeFsError::new(StatusCode::Unavailable, "buffer allocation failed"))?;
        data.resize(capacity, 0u8);
        // Keep the original Vec allocation even if the allocator returned
        // extra capacity. Converting to a boxed slice could move its data.
        let offset = data.as_ptr().align_offset(Self::ALIGNMENT);
        let region = offset..offset + len;
        fill(&mut data[region.clone()])?;
        Ok(Self(Bytes::from_owner(data).slice(region)))
    }
}

impl RegisteredBuf for OwnedBuf {
    fn bytes(&self) -> &Bytes {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slices_hold_the_original_region_without_copying() -> Result<()> {
        let buf = OwnedBuf::try_init(8193, |data| {
            data[4094..4099].copy_from_slice(b"hello");
            Ok(())
        })?;
        assert_eq!(buf.bytes().as_ptr().align_offset(OwnedBuf::ALIGNMENT), 0);
        let expected_ptr = buf.bytes()[4094..].as_ptr();
        let slice = buf.slice(4090..4100)?.slice(4..9)?;
        drop(buf);
        let bytes = Bytes::from(slice);
        assert_eq!(bytes.as_ptr(), expected_ptr);
        assert_eq!(bytes, b"hello"[..]);
        Ok(())
    }

    #[test]
    fn subslices_cannot_escape_and_lengths_are_checked() -> Result<()> {
        let buf = OwnedBuf::try_init(31, |_| Ok(()))?;
        let view = buf.slice(1..10)?;
        assert!(view.slice(9..9)?.bytes().is_empty());
        for range in [0..10, 1..usize::MAX, Range { start: 4, end: 3 }] {
            assert_eq!(
                view.slice(range).unwrap_err().code(),
                StatusCode::InvalidArgument
            );
        }
        for len in [0, usize::MAX] {
            assert_eq!(
                OwnedBuf::try_init(len, |_| unreachable!())
                    .unwrap_err()
                    .code(),
                StatusCode::InvalidArgument
            );
        }
        Ok(())
    }
}
