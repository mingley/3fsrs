//! Method 112. After the common key, which is ignored, a query has an ID-sized
//! prefix, the exclusive start (or zero), a u16 row limit, three flags for
//! tombstones, reverse order and an audit, and a u32 that is zero without a
//! peek and else its length plus one. A reply starts with a tag. Rows have an
//! ID, a u32 version and a state byte. A live row adds the u32 length of the
//! value and the bytes from its start, a sealed one the descriptor. Both kinds
//! of bytes follow their u32 length.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{ChunkId, ChunkVer, Result};

use super::{MAX_KEY, Reply, get_id, get_key_bytes, invalid, put_id};
use crate::list::{LIST_BYTES, MAX_LIST_ROWS, MAX_PEEK};
use crate::{EntryState, ListEntry, ListPage, ListQuery, MAX_DESCRIPTOR};

const PAGE: u8 = 0;
const UNSETTLED: u8 = 1;

const REMOVED: u8 = 0;
const LIVE: u8 = 1;
const SEALED: u8 = 2;
const DAMAGED: u8 = 3;

// A page ends with the first row to pass LIST_BYTES. The final cursor follows.
const _: () = assert!(
    LIST_BYTES + 2 * (MAX_KEY + 2) + 16 + MAX_PEEK as usize <= threefs_proto::MAX_PAYLOAD_LEN
);

pub(super) fn write_query(out: &mut BytesMut, query: &ListQuery, audit: bool) -> Result<()> {
    query.validate()?;
    out.put_u16(query.prefix.len() as u16);
    out.extend_from_slice(&query.prefix);
    put_id(out, query.after.as_ref())?;
    out.put_u16(query.limit);
    for flag in [query.tombstones, query.reverse, audit] {
        out.put_u8(flag.into());
    }
    out.put_u32(query.peek.map_or(0, |len| len + 1));
    Ok(())
}

fn flag(input: &mut Bytes) -> Result<bool> {
    match input.try_get_u8().map_err(|_| invalid())? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid()),
    }
}

pub(super) fn read_query(input: &mut Bytes) -> Result<(ListQuery, bool)> {
    let mut query = ListQuery {
        prefix: get_key_bytes(input)?,
        after: get_id(input)?,
        limit: input.try_get_u16().map_err(|_| invalid())?,
        tombstones: flag(input)?,
        reverse: flag(input)?,
        peek: None,
    };
    let audit = flag(input)?;
    query.peek = input.try_get_u32().map_err(|_| invalid())?.checked_sub(1);
    query.validate()?;
    Ok((query, audit))
}

fn put_bytes(out: &mut BytesMut, bytes: &[u8]) {
    out.put_u32(bytes.len() as u32);
    out.extend_from_slice(bytes);
}

fn get_bytes(input: &mut Bytes, most: usize) -> Result<Bytes> {
    let len = input.try_get_u32().map_err(|_| invalid())? as usize;
    if len > most || len > input.len() {
        return Err(invalid());
    }
    Ok(input.split_to(len))
}

pub(super) fn write_page(out: &mut BytesMut, page: &ListPage) -> Result<()> {
    out.put_u8(PAGE);
    out.put_u16(page.entries.len() as u16);
    for row in &page.entries {
        put_id(out, Some(&row.id))?;
        out.put_u32(row.version.get());
        match &row.state {
            EntryState::Removed => out.put_u8(REMOVED),
            EntryState::Damaged => out.put_u8(DAMAGED),
            EntryState::Live(len) => {
                out.put_u8(LIVE);
                out.put_u32(*len);
                put_bytes(out, &row.unverified);
            }
            EntryState::Sealed(descriptor) => {
                out.put_u8(SEALED);
                put_bytes(out, descriptor);
            }
        }
    }
    put_id(out, page.next.as_ref())
}

pub(super) fn write_floors(out: &mut BytesMut, floors: &[(ChunkId, ChunkVer)]) -> Result<()> {
    if floors.len() > usize::from(MAX_LIST_ROWS) {
        return Err(invalid());
    }
    out.put_u8(UNSETTLED);
    out.put_u16(floors.len() as u16);
    for (id, version) in floors {
        put_id(out, Some(id))?;
        out.put_u32(version.get());
    }
    Ok(())
}

fn row(input: &mut Bytes) -> Result<(ChunkId, ChunkVer)> {
    let id = get_id(input)?.ok_or_else(invalid)?;
    Ok((id, ChunkVer(input.try_get_u32().map_err(|_| invalid())?)))
}

/// The coordinator checks order and bounds against its query.
pub(super) fn decode_reply(input: &mut Bytes) -> Result<Reply> {
    let tag = input.try_get_u8().map_err(|_| invalid())?;
    let count = input.try_get_u16().map_err(|_| invalid())?;
    if count > MAX_LIST_ROWS {
        return Err(invalid());
    }
    match tag {
        UNSETTLED => (0..count)
            .map(|_| row(input))
            .collect::<Result<_>>()
            .map(Reply::Unsettled),
        PAGE => {
            let entries = (0..count)
                .map(|_| {
                    let (id, version) = row(input)?;
                    let mut unverified = Bytes::new();
                    let state = match input.try_get_u8().map_err(|_| invalid())? {
                        REMOVED => EntryState::Removed,
                        DAMAGED => EntryState::Damaged,
                        LIVE => {
                            let len = input.try_get_u32().map_err(|_| invalid())?;
                            unverified = get_bytes(input, MAX_PEEK as usize)?;
                            EntryState::Live(len)
                        }
                        SEALED => EntryState::Sealed(get_bytes(input, MAX_DESCRIPTOR)?),
                        _ => return Err(invalid()),
                    };
                    Ok(ListEntry {
                        id,
                        version,
                        state,
                        unverified,
                    })
                })
                .collect::<Result<_>>()?;
            Ok(Reply::Listing(ListPage {
                entries,
                next: get_id(input)?,
            }))
        }
        _ => Err(invalid()),
    }
}
