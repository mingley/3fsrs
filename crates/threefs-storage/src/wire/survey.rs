//! Methods 96 and 97, with which a replica finds out what its successor lacks.
//! Neither can fail because of a key that changes meanwhile.
//!
//! A survey has the last key of the page before, or zero. Its reply has a u16
//! count, the keys with their u32 versions, and the last key that it has looked
//! at, or zero at the end. That key need not exist and need not be a row.
//!
//! A query for digests has a u16 count and the keys. The reply has a u16 count
//! and, for that many keys from the start, a u32 version and a digest as in a
//! scrub. Version zero stands for a key without a committed version, and has no
//! digest.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{ChunkId, ChunkVer, Result};

use super::{MAX_KEY, MAX_PAGE, check_page, get_id, invalid, put_id};

/// The engine also limits the bytes of a page.
pub const MAX_SURVEY: u16 = 4096;
pub const SURVEY_BYTES: usize = 1 << 20;
/// A row adds no more to what the engine has counted for it.
const ROW: usize = 6;
const _: () = assert!(
    SURVEY_BYTES + MAX_SURVEY as usize * ROW + 2 * (MAX_KEY + ROW) + 16
        <= threefs_proto::MAX_PAYLOAD_LEN
);

/// What a replica has committed, from its index alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Survey {
    pub rows: Vec<(ChunkId, ChunkVer)>,
    /// Ask again for the keys after this one.
    pub next: Option<ChunkId>,
}

/// A committed version with the digest of its image.
pub type Held = Option<(ChunkVer, [u8; 32])>;

impl Survey {
    fn check(&self) -> Result<()> {
        if self.rows.len() > usize::from(MAX_SURVEY) {
            return Err(invalid());
        }
        let sorted = self.rows.is_sorted_by(|a, b| a.0 < b.0);
        let live = self.rows.iter().all(|(_, version)| version.get() > 0);
        let last = self.rows.last().map(|(id, _)| id);
        let ends = self.next.as_ref().is_none_or(|next| last <= Some(next));
        if !(sorted && live && ends) {
            return Err(invalid());
        }
        Ok(())
    }

    /// Whether this can follow a page that ended with `after`.
    pub(super) fn follows(&self, after: Option<&ChunkId>) -> bool {
        let first = self.rows.first().map(|(id, _)| id);
        first.is_none_or(|first| Some(first) > after)
            && self.next.as_ref().is_none_or(|next| Some(next) > after)
    }

    pub(super) fn write(&self, out: &mut BytesMut) -> Result<()> {
        self.check()?;
        out.put_u16(self.rows.len() as u16);
        for (id, version) in &self.rows {
            put_id(out, Some(id))?;
            out.put_u32(version.get());
        }
        put_id(out, self.next.as_ref())
    }

    pub(super) fn read(input: &mut Bytes) -> Result<Self> {
        let count = input.try_get_u16().map_err(|_| invalid())?;
        if count > MAX_SURVEY {
            return Err(invalid());
        }
        let row = |_| {
            let id = get_id(input)?.ok_or_else(invalid)?;
            let version = input.try_get_u32().map_err(|_| invalid())?;
            Ok((id, ChunkVer(version)))
        };
        let rows = (0..count).map(row).collect::<Result<_>>()?;
        let next = get_id(input)?;
        let survey = Self { rows, next };
        survey.check()?;
        Ok(survey)
    }
}

pub(super) fn write_keys(out: &mut BytesMut, keys: &[ChunkId]) -> Result<()> {
    if keys.is_empty() {
        return Err(invalid());
    }
    check_page(keys.iter(), None)?;
    out.put_u16(keys.len() as u16);
    for id in keys {
        put_id(out, Some(id))?;
    }
    Ok(())
}

pub(super) fn read_keys(input: &mut Bytes) -> Result<Vec<ChunkId>> {
    let count = input.try_get_u16().map_err(|_| invalid())?;
    if !(1..=MAX_PAGE).contains(&count) {
        return Err(invalid());
    }
    let key = |_| get_id(input)?.ok_or_else(invalid);
    let keys: Vec<_> = (0..count).map(key).collect::<Result<_>>()?;
    check_page(keys.iter(), None)?;
    Ok(keys)
}

pub(super) fn write_held(out: &mut BytesMut, held: &[Held]) -> Result<()> {
    if held.is_empty() || held.len() > usize::from(MAX_PAGE) {
        return Err(invalid());
    }
    out.put_u16(held.len() as u16);
    for held in held {
        match held {
            Some((ChunkVer(0), _)) => return Err(invalid()),
            Some((version, digest)) => {
                out.put_u32(version.get());
                out.extend_from_slice(digest);
            }
            None => out.put_u32(0),
        }
    }
    Ok(())
}

pub(super) fn read_held(input: &mut Bytes) -> Result<Vec<Held>> {
    let count = input.try_get_u16().map_err(|_| invalid())?;
    if !(1..=MAX_PAGE).contains(&count) {
        return Err(invalid());
    }
    let held = |_| {
        let version = input.try_get_u32().map_err(|_| invalid())?;
        if version == 0 {
            return Ok(None);
        }
        let mut digest = [0; 32];
        let whole = input.try_copy_to_slice(&mut digest);
        whole.map_err(|_| invalid())?;
        Ok(Some((ChunkVer(version), digest)))
    };
    (0..count).map(held).collect()
}
