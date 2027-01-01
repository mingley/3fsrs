//! Persisted KVCache keys and blob heads.
//!
//! A blob is one *head* chunk, plus immutable *parts* when it is too large
//! for one chunk. The head holds the metadata and the first bytes together,
//! so an ordinary blob needs one chunk lookup and cannot tear. Replacing the
//! head publishes a large blob atomically, because the parts are named after
//! the head's stamp and written first.
//!
//! ```text
//! head id  0x10 table ':' key
//! part id  0x11 table ':' key stamp[16] head-chain[4] index[2]
//! head     "3KC\x01" record-length[4] record-crc32c[4] record data...
//! ```

use bytes::Bytes;
use threefs_core::{ChainId, ChunkId, Result, crc32c};
use threefs_storage::{MAX_KEY, MAX_VALUE};

use crate::codec::{
    Attrs, MAX_ATTRS, Reader, check_attrs, corrupt, invalid, put_attrs, put_bytes, read_attrs,
};
use crate::stamp::Stamp;

const HEAD: u8 = 0x10;
const PART: u8 = 0x11;
const MAGIC: &[u8; 4] = b"3KC\x01";
const PREFIX: usize = 12;
const PART_SUFFIX: usize = 16 + 4 + 2;
const MAX_TABLE: usize = 16;

/// Longest blob, root or parent key.
pub const MAX_BLOB_KEY: usize = 1024;
/// Largest blob accepted by one write.
pub const MAX_BLOB: usize = 256 << 20;
const MAX_PARTS: usize = MAX_BLOB.div_ceil(MAX_VALUE);
const MAX_RECORD: usize = 64 + 2 * (2 + MAX_BLOB_KEY) + 2 + MAX_ATTRS + 2 + 4 * MAX_PARTS;
/// A read of this length always covers the metadata of a head.
pub(crate) const HEAD_BYTES: usize = PREFIX + MAX_RECORD;

const _: () = assert!(HEAD_BYTES < MAX_VALUE);
const _: () = assert!(1 + MAX_TABLE + 1 + MAX_BLOB_KEY + PART_SUFFIX <= MAX_KEY);

/// A blob within a tree. The root and depth select its chain, so a reader
/// must supply the same values as the writer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlobKey {
    pub key: Bytes,
    pub root: Bytes,
    pub depth: u32,
}

impl BlobKey {
    pub fn new(key: impl Into<Bytes>, root: impl Into<Bytes>, depth: u32) -> Self {
        Self {
            key: key.into(),
            root: root.into(),
            depth,
        }
    }

    pub fn root(key: impl Into<Bytes>) -> Self {
        let key = key.into();
        Self::new(key.clone(), key, 0)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        let bounds = 1..=MAX_BLOB_KEY;
        if !bounds.contains(&self.key.len()) || !bounds.contains(&self.root.len()) {
            return Err(invalid("invalid blob or root key length"));
        }
        if self.depth == 0 && self.key != self.root {
            return Err(invalid("a blob at depth zero must be its own root"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobMeta {
    /// Changes with every write of this key.
    pub stamp: Stamp,
    pub root: Bytes,
    pub depth: u32,
    /// Key of the blob at `depth - 1` in the same tree.
    pub parent: Option<Bytes>,
    pub attrs: Attrs,
    pub len: u64,
    pub crc32c: u32,
    /// Chains of the parts that follow the bytes stored in the head.
    pub(crate) parts: Vec<ChainId>,
}

impl BlobMeta {
    /// Microseconds since the Unix epoch, on the writer's clock.
    pub fn created_micros(&self) -> u64 {
        self.stamp.micros()
    }
}

/// Names of one table's chunks.
#[derive(Debug, Clone)]
pub(crate) struct Table(Vec<u8>);

/// The first byte of all keys of this cache, for heads and for parts.
pub(super) const KINDS: [u8; 2] = [HEAD, PART];

/// The table that a key belongs to.
pub(super) fn table_of(id: &ChunkId) -> Result<&str> {
    let bytes = id.as_bytes();
    let rest = match bytes.split_first() {
        Some((kind, rest)) if KINDS.contains(kind) => rest,
        _ => return Err(corrupt("not a KVCache key")),
    };
    let end = rest.iter().take(MAX_TABLE + 1).position(|&b| b == b':');
    end.filter(|&end| end > 0)
        .and_then(|end| std::str::from_utf8(&rest[..end]).ok())
        .ok_or_else(|| corrupt("KVCache key without a table"))
}

/// Comes after every key of this kind and table, and before those of any later
/// table. No key can be equal to it, because it has no colon.
pub(super) fn end_of_table(kind: u8, table: &str) -> ChunkId {
    const AFTER_COLON: u8 = b':' + 1;
    ChunkId::new([&[kind], table.as_bytes(), &[AFTER_COLON]].concat())
}

impl Table {
    pub fn new(name: &str) -> Result<Self> {
        let name = name.as_bytes();
        if !(1..=MAX_TABLE).contains(&name.len()) || name.contains(&b':') {
            return Err(invalid("table name must be 1-16 bytes without ':'"));
        }
        Ok(Self([name, b":"].concat()))
    }

    pub fn name(&self) -> &[u8] {
        &self.0[..self.0.len() - 1]
    }

    pub fn head_prefix(&self) -> Vec<u8> {
        [&[HEAD], &self.0[..]].concat()
    }

    pub fn part_prefix(&self) -> Vec<u8> {
        [&[PART], &self.0[..]].concat()
    }

    pub fn head(&self, key: &[u8]) -> ChunkId {
        ChunkId::new([&[HEAD], &self.0[..], key].concat())
    }

    pub fn part(&self, key: &[u8], stamp: Stamp, head: ChainId, index: usize) -> ChunkId {
        ChunkId::new(
            [
                &[PART],
                &self.0[..],
                key,
                &stamp.0,
                &head.get().to_be_bytes(),
                &(index as u16).to_be_bytes(),
            ]
            .concat(),
        )
    }

    pub fn parse_head(&self, id: &ChunkId) -> Result<Bytes> {
        let key = id
            .as_bytes()
            .strip_prefix(&self.head_prefix()[..])
            .filter(|key| (1..=MAX_BLOB_KEY).contains(&key.len()))
            .ok_or_else(|| corrupt("malformed KVCache head key"))?;
        Ok(Bytes::copy_from_slice(key))
    }

    /// Blob key, stamp and chain of the head that owns this part.
    pub fn parse_part(&self, id: &ChunkId) -> Result<(Bytes, Stamp, ChainId)> {
        let rest = id
            .as_bytes()
            .strip_prefix(&self.part_prefix()[..])
            .filter(|rest| rest.len() > PART_SUFFIX)
            .ok_or_else(|| corrupt("malformed KVCache part key"))?;
        let (key, suffix) = rest.split_at(rest.len() - PART_SUFFIX);
        let mut suffix = Reader(suffix);
        let stamp = Stamp(suffix.array()?);
        let head = ChainId(suffix.u32()?);
        Ok((Bytes::copy_from_slice(key), stamp, head))
    }
}

/// Bytes of user data that fit into the head next to this record.
pub(crate) fn encode_head(meta: &BlobMeta) -> Result<Vec<u8>> {
    check_attrs(&meta.attrs)?;
    if meta
        .parent
        .as_ref()
        .is_some_and(|parent| !(1..=MAX_BLOB_KEY).contains(&parent.len()))
        || meta.parts.len() > MAX_PARTS
    {
        return Err(invalid("invalid parent key or part count"));
    }
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&[0; 8]);
    out.extend_from_slice(&meta.stamp.0);
    out.extend_from_slice(&meta.depth.to_be_bytes());
    out.extend_from_slice(&meta.len.to_be_bytes());
    out.extend_from_slice(&meta.crc32c.to_be_bytes());
    put_bytes(&mut out, &meta.root);
    // Parent keys are never empty, so an empty field means none.
    put_bytes(&mut out, meta.parent.as_deref().unwrap_or_default());
    put_attrs(&mut out, &meta.attrs);
    out.extend_from_slice(&(meta.parts.len() as u16).to_be_bytes());
    for chain in &meta.parts {
        out.extend_from_slice(&chain.get().to_be_bytes());
    }
    let len = (out.len() - PREFIX) as u32;
    let crc = crc32c(&out[PREFIX..]);
    out[4..8].copy_from_slice(&len.to_be_bytes());
    out[8..12].copy_from_slice(&crc.to_be_bytes());
    Ok(out)
}

/// Split a head, or a prefix of at least [`HEAD_BYTES`], into its metadata and
/// the offset of the first data byte. `None` asks for a longer prefix.
pub(crate) fn decode_head(bytes: &Bytes) -> Result<Option<(BlobMeta, usize)>> {
    let mut prefix = Reader(bytes);
    if prefix.take(4)? != MAGIC {
        return Err(corrupt("not a KVCache head"));
    }
    let len = prefix.u32()? as usize;
    let crc = prefix.u32()?;
    if len > MAX_RECORD {
        return Err(corrupt("oversized KVCache record"));
    }
    if prefix.0.len() < len {
        return if bytes.len() < HEAD_BYTES {
            Ok(None)
        } else {
            Err(corrupt("truncated KVCache record"))
        };
    }
    let record = &prefix.0[..len];
    if crc32c(record) != crc {
        return Err(corrupt("KVCache record checksum mismatch"));
    }
    let mut input = Reader(record);
    let stamp = Stamp(input.array()?);
    let depth = input.u32()?;
    let total = input.u64()?;
    let data_crc = input.u32()?;
    let root = Bytes::copy_from_slice(input.bytes()?);
    let parent = input.bytes()?;
    let parent = (!parent.is_empty()).then(|| Bytes::copy_from_slice(parent));
    let attrs = read_attrs(&mut input)?;
    let count = usize::from(input.u16()?);
    let parts = (0..count)
        .map(|_| input.u32().map(ChainId))
        .collect::<Result<Vec<_>>>()?;
    input.finish()?;
    if total > MAX_BLOB as u64 || count > MAX_PARTS {
        return Err(corrupt("oversized KVCache blob"));
    }
    let meta = BlobMeta {
        stamp,
        root,
        depth,
        parent,
        attrs,
        len: total,
        crc32c: data_crc,
        parts,
    };
    let start = PREFIX + len;
    let rest = meta.len as usize - inline_len(start, meta.len as usize);
    if rest.div_ceil(MAX_VALUE) != count {
        return Err(corrupt("KVCache part count does not match its length"));
    }
    Ok(Some((meta, start)))
}

/// Data bytes stored in a head whose record ends at `start`.
pub(crate) fn inline_len(start: usize, total: usize) -> usize {
    total.min(MAX_VALUE - start)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(parts: usize) -> BlobMeta {
        BlobMeta {
            stamp: Stamp([7; 16]),
            root: Bytes::from_static(b"root"),
            depth: 3,
            parent: Some(Bytes::from_static(b"parent")),
            attrs: Attrs::from([(b"model".to_vec(), b"v4".to_vec())]),
            len: if parts == 0 {
                10
            } else {
                (parts * MAX_VALUE) as u64
            },
            crc32c: 9,
            parts: (0..parts as u32).map(ChainId).collect(),
        }
    }

    #[test]
    fn heads_round_trip_and_reject_every_truncation_and_bit_flip() {
        for parts in [0, 1, 5, MAX_PARTS - 1] {
            let meta = meta(parts);
            let head = encode_head(&meta).unwrap();
            assert!(head.len() <= HEAD_BYTES);
            let bytes = Bytes::from(head.clone());
            assert_eq!(decode_head(&bytes).unwrap(), Some((meta, head.len())));
            for len in 0..head.len() {
                assert!(!matches!(decode_head(&bytes.slice(..len)), Ok(Some(_))));
            }
            for bit in 0..head.len() * 8 {
                let mut bad = head.clone();
                bad[bit / 8] ^= 1 << (bit % 8);
                assert!(!matches!(decode_head(&bad.into()), Ok(Some(_))), "{bit}");
            }
        }
    }

    #[test]
    fn largest_record_fits_the_metadata_read() {
        let key = Bytes::from(vec![1; MAX_BLOB_KEY]);
        let mut big = meta(MAX_PARTS);
        big.root = key.clone();
        big.parent = Some(key);
        big.attrs = Attrs::from([(vec![1; 4], vec![2; MAX_ATTRS - 8])]);
        assert!(encode_head(&big).unwrap().len() <= HEAD_BYTES);
        big.attrs.insert(vec![], vec![]);
        assert!(encode_head(&big).is_err());
    }

    #[test]
    fn chunk_names_parse_back_and_tables_stay_disjoint() {
        let table = Table::new("t").unwrap();
        let key = b"\0bin:ary\xff";
        assert_eq!(&table.parse_head(&table.head(key)).unwrap()[..], key);
        let part = table.part(key, Stamp([3; 16]), ChainId(77), 5);
        assert_eq!(
            table.parse_part(&part).unwrap(),
            (Bytes::from_static(key), Stamp([3; 16]), ChainId(77))
        );
        assert!(table.parse_part(&table.head(key)).is_err());
        let other = Table::new("tt").unwrap();
        assert!(!other.head(key).as_bytes().starts_with(&table.head_prefix()));
        for bad in ["", "a:b", "12345678901234567"] {
            assert!(Table::new(bad).is_err());
        }
    }
}
