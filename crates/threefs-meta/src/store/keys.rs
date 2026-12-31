//! The layout of the key space. This is a durable format.
//!
//! The first byte is the partition slot, which is the low byte of an inode ID.
//! Then follow a tag and usually the big-endian inode ID. A directory's inode,
//! its entries and times, its files and their sessions all share one slot. A
//! new directory gets a slot of its own.

use threefs_core::{ClientId, InodeId, Result, StatusCode};

use super::error;

pub(super) const VERSION: u8 = 1;
pub(super) const FORMAT: [u8; 2] = [0, b'V'];
pub(super) const NEXT_ID: [u8; 2] = [0, b'A'];

const LEASE: u8 = b'C';
const ENTRY: u8 = b'D';
const GARBAGE: u8 = b'G';
const INODE: u8 = b'I';
const MIGRATION: u8 = b'M';
const REQUEST: u8 = b'Q';
const SESSION: u8 = b'S';
const TIMES: u8 = b'T';

pub(super) fn slot(id: InodeId) -> u8 {
    id.get() as u8
}

fn with_id(tag: u8, id: InodeId, more: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(10 + more.len());
    key.extend_from_slice(&[slot(id), tag]);
    key.extend_from_slice(&id.get().to_be_bytes());
    key.extend_from_slice(more);
    key
}

pub(super) fn inode(id: InodeId) -> Vec<u8> {
    with_id(INODE, id, &[])
}

pub(super) fn migration(file: InodeId) -> Vec<u8> {
    with_id(MIGRATION, file, &[])
}

/// Time of the latest change to a directory's entries.
pub(super) fn times(directory: InodeId) -> Vec<u8> {
    with_id(TIMES, directory, &[])
}

pub(super) fn entry(directory: InodeId, name: &[u8]) -> Vec<u8> {
    with_id(ENTRY, directory, name)
}

/// The name in a key made by `entry`.
pub(super) const NAME: usize = 10;

pub(super) fn session(file: InodeId, session: u128) -> Vec<u8> {
    with_id(SESSION, file, &session.to_be_bytes())
}

pub(super) fn sessions(file: InodeId) -> Vec<u8> {
    with_id(SESSION, file, &[])
}

pub(super) fn all_sessions(slot: u8) -> Vec<u8> {
    vec![slot, SESSION]
}

pub(super) fn parse_session(key: &[u8]) -> Result<(InodeId, u128)> {
    let parts = key
        .get(2..10)
        .zip(key.get(10..))
        .and_then(|(id, session)| Some((id.try_into().ok()?, session.try_into().ok()?)));
    let (id, session) = parts.ok_or_else(|| error(StatusCode::Internal, "malformed key"))?;
    Ok((
        InodeId(u64::from_be_bytes(id)),
        u128::from_be_bytes(session),
    ))
}

/// Results of finished requests, in the slot of the inode that the request
/// named, so that a retry finds them.
pub(super) fn request(near: InodeId, client: ClientId, request: u128) -> Vec<u8> {
    let mut key = requests(slot(near));
    key.extend_from_slice(&request.to_be_bytes());
    key.extend_from_slice(&client.get().to_be_bytes());
    key
}

pub(super) fn requests(slot: u8) -> Vec<u8> {
    vec![slot, REQUEST]
}

pub(super) fn lease(client: ClientId) -> Vec<u8> {
    let mut key = leases(client.get() as u8);
    key.extend_from_slice(&client.get().to_be_bytes());
    key
}

pub(super) fn leases(slot: u8) -> Vec<u8> {
    vec![slot, LEASE]
}

/// Inodes without links, by the time of their removal.
pub(super) fn garbage(id: InodeId, due: i64) -> Vec<u8> {
    let mut key = garbage_until(slot(id), due);
    key.extend_from_slice(&id.get().to_be_bytes());
    key
}

/// Contents that a file left behind when it moved. The value is the inode as it
/// was. A version makes these keys longer than those of `garbage`.
pub(super) fn retired(id: InodeId, due: i64, version: u16) -> Vec<u8> {
    let mut key = garbage(id, due);
    key.extend_from_slice(&version.to_be_bytes());
    key
}

/// The end of the range of garbage due before this time.
pub(super) fn garbage_until(slot: u8, due: i64) -> Vec<u8> {
    let mut key = all_garbage(slot);
    key.extend_from_slice(&ordered(due));
    key
}

pub(super) fn all_garbage(slot: u8) -> Vec<u8> {
    vec![slot, GARBAGE]
}

pub(super) fn parse_garbage(key: &[u8]) -> Result<InodeId> {
    let id = key.get(10..18).and_then(|id| id.try_into().ok());
    id.map(|id| InodeId(u64::from_be_bytes(id)))
        .ok_or_else(|| error(StatusCode::Internal, "malformed key"))
}

/// A time whose bytes sort in time order.
pub(super) fn ordered(time: i64) -> [u8; 8] {
    (time as u64 ^ 1 << 63).to_be_bytes()
}

pub(super) fn parse_ordered(bytes: &[u8]) -> Result<i64> {
    let bytes = bytes
        .try_into()
        .map_err(|_| error(StatusCode::Internal, "malformed time"))?;
    Ok((u64::from_be_bytes(bytes) ^ 1 << 63) as i64)
}
