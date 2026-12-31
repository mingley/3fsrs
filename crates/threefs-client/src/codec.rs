//! Bounds-checked fields for persisted records. Network byte order.

use threefs_core::{Result, StatusCode, ThreeFsError};

pub(crate) fn corrupt(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, message)
}

pub(crate) fn invalid(message: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

/// Length-prefixed bytes. Callers validate lengths before encoding.
pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u16::try_from(bytes.len()).expect("field length checked by the caller");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

pub(crate) struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (head, tail) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| corrupt("truncated record"))?;
        self.0 = tail;
        Ok(head)
    }

    pub fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("exact length"))
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    pub fn u16(&mut self) -> Result<u16> {
        self.array().map(u16::from_be_bytes)
    }

    pub fn u32(&mut self) -> Result<u32> {
        self.array().map(u32::from_be_bytes)
    }

    pub fn u64(&mut self) -> Result<u64> {
        self.array().map(u64::from_be_bytes)
    }

    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.u16()?;
        self.take(usize::from(len))
    }

    pub fn finish(self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(corrupt("trailing record bytes"))
        }
    }
}

/// Small, ordered user metadata. Keys are unique.
pub type Attrs = std::collections::BTreeMap<Vec<u8>, Vec<u8>>;

/// Total encoded attribute bytes, so that a record always fits one small read.
pub const MAX_ATTRS: usize = 2048;

pub(crate) fn check_attrs(attrs: &Attrs) -> Result<()> {
    let bytes: usize = attrs.iter().map(|(k, v)| 4 + k.len() + v.len()).sum();
    if bytes > MAX_ATTRS {
        return Err(invalid("attributes exceed the record limit"));
    }
    Ok(())
}

pub(crate) fn put_attrs(out: &mut Vec<u8>, attrs: &Attrs) {
    out.extend_from_slice(&(attrs.len() as u16).to_be_bytes());
    for (key, value) in attrs {
        put_bytes(out, key);
        put_bytes(out, value);
    }
}

pub(crate) fn read_attrs(input: &mut Reader<'_>) -> Result<Attrs> {
    let count = input.u16()?;
    let mut attrs = Attrs::new();
    for _ in 0..count {
        let key = input.bytes()?.to_vec();
        if attrs.last_key_value().is_some_and(|(last, _)| *last >= key) {
            return Err(corrupt("attributes out of order"));
        }
        attrs.insert(key, input.bytes()?.to_vec());
    }
    Ok(attrs)
}
