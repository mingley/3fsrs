//! Persisted BlobKV records and packed chunks.
//!
//! ```text
//! record id  0x20 table[16] key
//! chunk id   0x21 table[16] stamp[16]
//! record     "3BK\x01" body-length[4] body-crc32c[4] body inline-value...
//! chunk      "3BC\x01" body-length[4] body-crc32c[4] directory values...
//! ```
//!
//! The directory of a chunk precedes its values. A chunk is assembled in
//! memory before it is sent, so nothing is gained from a footer, whereas a
//! leading directory can be read without first learning the chunk's length.

use bytes::Bytes;
use threefs_core::{ChainId, ChunkId, Result, crc32c};
use threefs_storage::{MAX_KEY, MAX_VALUE};

use crate::codec::{
    Attrs, MAX_ATTRS, Reader, check_attrs, corrupt, invalid, put_attrs, put_bytes, read_attrs,
};
use crate::stamp::Stamp;

const RECORD: u8 = 0x20;
const CHUNK: u8 = 0x21;
const RECORD_MAGIC: &[u8; 4] = b"3BK\x01";
const CHUNK_MAGIC: &[u8; 4] = b"3BC\x01";
pub(super) const PREFIX: usize = 12;
const ENTRY: usize = 2 + 4 + 4 + 4 + 2 + 2;
const LOCATION: usize = 16 + 4 + 4 + 4;

/// Longest user key. The empty key is valid.
pub const MAX_USER_KEY: usize = 1024;
/// Largest value of one key. Its record lists every chunk, and still has to
/// fit into one chunk itself with the smallest chunk size.
pub const MAX_USER_VALUE: usize = 1 << 30;
/// Largest configurable value stored next to its record.
pub const MAX_INLINE: usize = 16 << 10;
/// Smallest configurable packed chunk.
pub const MIN_CHUNK: usize = 64 << 10;

const MAX_LOCATIONS: usize = MAX_USER_VALUE / (MIN_CHUNK - PREFIX - 4 - ENTRY - MAX_USER_KEY) + 1;
const MAX_BODY: usize = 1 + 8 + 16 + 8 + 4 + 2 + MAX_ATTRS + 2 + LOCATION * MAX_LOCATIONS;

const _: () = assert!(1 + 16 + MAX_USER_KEY <= MAX_KEY);
/// No record is longer, whatever limits it was written under.
pub(super) const MAX_RECORD: usize = PREFIX + MAX_BODY + MAX_INLINE;
const _: () = assert!(MAX_RECORD <= MAX_VALUE);

pub(super) type TableId = [u8; 16];

pub(super) fn record_prefix(table: &TableId) -> Vec<u8> {
    [&[RECORD], &table[..]].concat()
}

pub(super) fn record_id(table: &TableId, key: &[u8]) -> ChunkId {
    ChunkId::new([&[RECORD], &table[..], key].concat())
}

pub(super) fn parse_record_id(table: &TableId, id: &ChunkId) -> Result<Bytes> {
    id.as_bytes()
        .strip_prefix(&record_prefix(table)[..])
        .filter(|key| key.len() <= MAX_USER_KEY)
        .map(Bytes::copy_from_slice)
        .ok_or_else(|| corrupt("malformed BlobKV record key"))
}

pub(super) fn chunk_prefix(table: &TableId) -> Vec<u8> {
    [&[CHUNK], &table[..]].concat()
}

pub(super) fn chunk_id(table: &TableId, stamp: Stamp) -> ChunkId {
    ChunkId::new([&[CHUNK], &table[..], &stamp.0].concat())
}

pub(super) fn parse_chunk_id(table: &TableId, id: &ChunkId) -> Result<Stamp> {
    id.as_bytes()
        .strip_prefix(&chunk_prefix(table)[..])
        .and_then(|stamp| stamp.try_into().ok())
        .map(Stamp)
        .ok_or_else(|| corrupt("malformed BlobKV chunk key"))
}

/// Where one part of a value lives. The chain is explicit, so existing data
/// stays readable whenever the table's chunk chains change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Location {
    pub chunk: Stamp,
    pub chain: ChainId,
    pub offset: u32,
    pub len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Body {
    Tombstone,
    Inline(Bytes),
    /// In value order. Never empty.
    Packed(Vec<Location>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Record {
    /// Decides between concurrent writers. The larger one wins.
    pub timestamp: u64,
    /// Names one attempt to change the key, to recognize a lost reply.
    pub revision: Stamp,
    pub len: u64,
    pub crc32c: u32,
    pub attrs: Attrs,
    pub body: Body,
}

fn seal(magic: &[u8; 4], body: Vec<u8>, tail: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(PREFIX + body.len() + tail);
    out.extend_from_slice(magic);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&crc32c(&body).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

/// The checked body and the offset that follows it. `Err(n)` in the inner
/// result means that at least `n` bytes are needed.
type Opened<'a> = std::result::Result<(&'a [u8], usize), usize>;

fn open<'a>(magic: &[u8; 4], bytes: &'a [u8]) -> Result<Opened<'a>> {
    let mut input = Reader(bytes);
    if input.take(4)? != magic {
        return Err(corrupt("unrecognized BlobKV object"));
    }
    let end = PREFIX + input.u32()? as usize;
    let crc = input.u32()?;
    if end > MAX_VALUE {
        return Err(corrupt("oversized BlobKV object"));
    }
    let Some(body) = bytes.get(PREFIX..end) else {
        return Ok(Err(end));
    };
    if crc32c(body) != crc {
        return Err(corrupt("BlobKV checksum mismatch"));
    }
    Ok(Ok((body, end)))
}

pub(super) fn encode_record(record: &Record) -> Result<Bytes> {
    check_attrs(&record.attrs)?;
    let mut body = Vec::with_capacity(128);
    let (kind, inline, locations): (u8, &[u8], &[Location]) = match &record.body {
        Body::Tombstone => (0, &[], &[]),
        Body::Inline(data) => (1, data, &[]),
        Body::Packed(locations) => (2, &[], locations),
    };
    body.push(kind);
    body.extend_from_slice(&record.timestamp.to_be_bytes());
    body.extend_from_slice(&record.revision.0);
    body.extend_from_slice(&record.len.to_be_bytes());
    body.extend_from_slice(&record.crc32c.to_be_bytes());
    put_attrs(&mut body, &record.attrs);
    body.extend_from_slice(&(locations.len() as u16).to_be_bytes());
    for at in locations {
        body.extend_from_slice(&at.chunk.0);
        body.extend_from_slice(&at.chain.get().to_be_bytes());
        body.extend_from_slice(&at.offset.to_be_bytes());
        body.extend_from_slice(&at.len.to_be_bytes());
    }
    let mut out = seal(RECORD_MAGIC, body, inline.len());
    out.extend_from_slice(inline);
    Ok(out.into())
}

pub(super) fn decode_record(bytes: &Bytes) -> Result<Record> {
    let (body, end) = open(RECORD_MAGIC, bytes)?.map_err(|_| corrupt("truncated BlobKV record"))?;
    let mut input = Reader(body);
    let kind = input.u8()?;
    let timestamp = input.u64()?;
    let revision = Stamp(input.array()?);
    let len = input.u64()?;
    let crc = input.u32()?;
    let attrs = read_attrs(&mut input)?;
    let count = input.u16()?;
    let mut locations = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        locations.push(Location {
            chunk: Stamp(input.array()?),
            chain: ChainId(input.u32()?),
            offset: input.u32()?,
            len: input.u32()?,
        });
    }
    input.finish()?;
    let inline = bytes.slice(end..);
    let stored: u64 = locations.iter().map(|at| u64::from(at.len)).sum();
    let body = match kind {
        0 if len == 0 && locations.is_empty() && inline.is_empty() => Body::Tombstone,
        1 if len == inline.len() as u64 && locations.is_empty() => Body::Inline(inline),
        2 if len == stored
            && inline.is_empty()
            && !locations.is_empty()
            && locations.iter().all(|at| {
                at.len > 0 && u64::from(at.offset) + u64::from(at.len) <= MAX_VALUE as u64
            }) =>
        {
            Body::Packed(locations)
        }
        _ => return Err(corrupt("inconsistent BlobKV record")),
    };
    Ok(Record {
        timestamp,
        revision,
        len,
        crc32c: crc,
        attrs,
        body,
    })
}

/// One value, or one part of a large value, inside a packed chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Entry {
    pub key: Bytes,
    pub offset: u32,
    pub len: u32,
    pub crc32c: u32,
    pub part: u16,
    pub parts: u16,
}

/// Room for one part when its chunk holds nothing else.
pub(super) fn part_capacity(chunk: usize, key: usize) -> usize {
    chunk - PREFIX - 4 - ENTRY - key
}

/// Collects values until they no longer fit into one chunk.
#[derive(Default)]
pub(super) struct Packer {
    entries: Vec<(Entry, Bytes)>,
    directory: usize,
    values: usize,
}

impl Packer {
    pub fn fits(&self, chunk: usize, key: &[u8], len: usize) -> bool {
        PREFIX + 4 + self.directory + ENTRY + key.len() + self.values + len <= chunk
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn push(&mut self, key: Bytes, data: Bytes, part: u16, parts: u16) {
        self.directory += ENTRY + key.len();
        self.values += data.len();
        let entry = Entry {
            key,
            offset: 0,
            len: data.len() as u32,
            crc32c: crc32c(&data),
            part,
            parts,
        };
        self.entries.push((entry, data));
    }

    /// Chunk bytes and the final entries, in insertion order.
    pub fn seal(self) -> (Bytes, Vec<Entry>) {
        let mut offset = PREFIX + 4 + self.directory;
        let mut body = Vec::with_capacity(4 + self.directory);
        body.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        let mut entries = Vec::with_capacity(self.entries.len());
        let mut values = Vec::with_capacity(self.entries.len());
        for (mut entry, data) in self.entries {
            entry.offset = offset as u32;
            offset += data.len();
            put_bytes(&mut body, &entry.key);
            body.extend_from_slice(&entry.offset.to_be_bytes());
            body.extend_from_slice(&entry.len.to_be_bytes());
            body.extend_from_slice(&entry.crc32c.to_be_bytes());
            body.extend_from_slice(&entry.part.to_be_bytes());
            body.extend_from_slice(&entry.parts.to_be_bytes());
            entries.push(entry);
            values.push(data);
        }
        let mut out = seal(CHUNK_MAGIC, body, self.values);
        for data in values {
            out.extend_from_slice(&data);
        }
        (out.into(), entries)
    }
}

/// The directory, or the prefix length needed to read it.
pub(super) fn decode_directory(bytes: &[u8]) -> Result<std::result::Result<Vec<Entry>, usize>> {
    let (body, end) = match open(CHUNK_MAGIC, bytes)? {
        Ok(opened) => opened,
        Err(needed) => return Ok(Err(needed)),
    };
    let mut input = Reader(body);
    let count = input.u32()?;
    let mut entries = Vec::new();
    let mut offset = end as u64;
    for _ in 0..count {
        let entry = Entry {
            key: Bytes::copy_from_slice(input.bytes()?),
            offset: input.u32()?,
            len: input.u32()?,
            crc32c: input.u32()?,
            part: input.u16()?,
            parts: input.u16()?,
        };
        if u64::from(entry.offset) != offset || entry.len == 0 || entry.part >= entry.parts {
            return Err(corrupt("inconsistent BlobKV directory"));
        }
        offset += u64::from(entry.len);
        entries.push(entry);
    }
    input.finish()?;
    Ok(Ok(entries))
}

pub(super) fn check_key(key: &[u8], limit: usize) -> Result<()> {
    if key.len() > limit {
        return Err(invalid("key exceeds the table limit"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(body: Body, len: u64) -> Record {
        Record {
            timestamp: 5,
            revision: Stamp([1; 16]),
            len,
            crc32c: 7,
            attrs: Attrs::from([(b"k".to_vec(), b"v".to_vec())]),
            body,
        }
    }

    #[test]
    fn records_round_trip_and_detect_damage() {
        let at = Location {
            chunk: Stamp([2; 16]),
            chain: ChainId(9),
            offset: 100,
            len: 50,
        };
        for record in [
            record(Body::Tombstone, 0),
            record(Body::Inline(Bytes::new()), 0),
            record(Body::Inline(Bytes::from_static(b"value")), 5),
            record(Body::Packed(vec![at, Location { offset: 0, ..at }]), 100),
        ] {
            let bytes = encode_record(&record).unwrap();
            assert_eq!(decode_record(&bytes).unwrap(), record);
            for len in 0..bytes.len() {
                assert!(decode_record(&bytes.slice(..len)).is_err());
            }
            let inline = match &record.body {
                Body::Inline(data) => data.len(),
                _ => 0,
            };
            // The value has its own checksum, verified when it is read.
            for bit in 0..(bytes.len() - inline) * 8 {
                let mut bad = bytes.to_vec();
                bad[bit / 8] ^= 1 << (bit % 8);
                assert!(decode_record(&bad.into()).is_err(), "{bit}");
            }
        }
        assert!(
            encode_record(&record(Body::Packed(vec![]), 0))
                .and_then(|bytes| decode_record(&bytes))
                .is_err()
        );
    }

    #[test]
    fn a_full_chunk_is_exactly_the_configured_size() {
        let mut packer = Packer::default();
        let key = Bytes::from_static(b"key");
        let room = part_capacity(MIN_CHUNK, key.len());
        assert!(packer.fits(MIN_CHUNK, &key, room));
        assert!(!packer.fits(MIN_CHUNK, &key, room + 1));
        packer.push(key.clone(), Bytes::from(vec![1; room]), 0, 1);
        let (bytes, entries) = packer.seal();
        assert_eq!(bytes.len(), MIN_CHUNK);
        assert_eq!(decode_directory(&bytes).unwrap(), Ok(entries));
    }

    #[test]
    fn directories_report_how_much_to_read_and_detect_damage() {
        let mut packer = Packer::default();
        for i in 1..20_u8 {
            packer.push(Bytes::from(vec![i; 30]), Bytes::from(vec![i; 9]), 0, 1);
        }
        let (bytes, entries) = packer.seal();
        for entry in &entries {
            let at = entry.offset as usize;
            assert_eq!(bytes[at..at + 9], [entry.key[0]; 9]);
        }
        let needed = decode_directory(&bytes[..PREFIX]).unwrap().unwrap_err();
        assert_eq!(decode_directory(&bytes[..needed]).unwrap(), Ok(entries));
        assert_eq!(decode_directory(&bytes[..needed - 1]).unwrap(), Err(needed));
        for bit in 0..needed * 8 {
            let mut bad = bytes.to_vec();
            bad[bit / 8] ^= 1 << (bit % 8);
            assert!(!matches!(decode_directory(&bad), Ok(Ok(_))), "{bit}");
        }
    }

    #[test]
    fn identifiers_parse_back() {
        let table = [4; 16];
        for key in [&b""[..], b"\x00\xff"] {
            assert_eq!(
                parse_record_id(&table, &record_id(&table, key)).unwrap(),
                key
            );
        }
        let id = chunk_id(&table, Stamp([8; 16]));
        assert_eq!(parse_chunk_id(&table, &id).unwrap(), Stamp([8; 16]));
        assert!(parse_chunk_id(&[5; 16], &id).is_err());
        assert!(parse_record_id(&table, &id).is_err());
    }
}
