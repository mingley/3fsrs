//! One record per metadata transaction. Concurrent transactions share a write
//! and a sync. A torn batch recovers as a prefix of its records, none of which
//! were acknowledged. At most one page is ever unsynced.
//! All integers are little endian. The file header binds the layout
//! of the extent file. A record names the region, the class that the region has
//! and the slot, and so the exact bytes that a chunk may use.
//! Each record carries its own byte offset and two CRC32Cs. The fixed header's
//! CRC protects the key length, operation and body CRC, so a damaged length
//! cannot turn a complete record into an apparently incomplete final append.
//!
//! The recovery model is a prefix of the append stream, possibly followed by
//! zeros. A filesystem may persist the new length before the appended bytes,
//! notably when a sync of the extent file commits the same journal transaction.
//! Other complete corrupt records fail closed. Detecting the loss of an entire
//! valid suffix would require an independent durable high-water mark.
//!
//! Appends go into space that already holds durable zeros. A sync of a file
//! that grew also commits its new length and blocks to the filesystem's
//! journal. Overwriting in place needs only the data. Recovery takes trailing
//! zeros for space without a record. An append of at most a page is assumed to
//! reach the page cache whole and the disk as a run of whole sectors. Any other
//! damage in front of the zeros fails closed.
//!
//! A compacted log starts with a longer header. It states how many bytes were
//! durable before the log took its name, so only bytes after those can be a
//! torn append. See `checkpoint` for how such a log is built.

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c};

use crate::patch::Layer;
use crate::{ChunkMeta, EngineConfig, Position};

const MAGIC: &[u8; 8] = b"3FSWAL\0\x03";
pub(crate) const FILE_HEADER: usize = 20; // magic/version, largest chunk, region count, CRC
const COMPACTED: &[u8; 8] = b"3FSWAL\0\x04";
/// Logs of directories that had slots of one size only.
const OUTDATED: [&[u8; 8]; 2] = [b"3FSWAL\0\x01", b"3FSWAL\0\x02"];
pub(crate) const COMPACTED_HEADER: usize = 28; // the same, with the durable length before the CRC
const RECORD_HEADER: usize = 19; // offset, op, ID length, body CRC, header CRC
const SECTOR: u64 = 512; // smallest unit that a power cut can lose
const PAGE: u64 = 4096; // assumed to persist or vanish as a unit, up to a torn tail
const META_LEN: usize = 19; // chunk version, region, class, slot, length, data CRC

/// Position, then offset and length of both ranges. An unused one is zero.
const LAYER_LEN: usize = 7 + 16;
/// The version that a patch changes, and its own layer.
const PATCH_LEN: usize = META_LEN - 7 + 4 + LAYER_LEN;
/// The operation takes the low bits of its byte. The number of layers of the
/// chunk in this record takes the others, so that it is known with the length
/// of the key and covered by the same CRC. If there are any, the length of
/// the base and the layers follow the fixed fields.
const OP_BITS: u32 = 3;
pub(crate) const MAX_LAYERS: usize = u8::MAX as usize >> OP_BITS;

const MAX_RECORD: u64 =
    (RECORD_HEADER + u16::MAX as usize + META_LEN + 4 + MAX_LAYERS * LAYER_LEN) as u64;

/// Zeros to write ahead: as much as the log already holds, within limits.
const RESERVE: std::ops::RangeInclusive<u64> = (64 << 10)..=(1 << 20);

const PUT: u8 = 1;
const STAGE: u8 = 2;
const COMMIT: u8 = 3;
const DISCARD: u8 = 4;
const REMOVE: u8 = 5;
const MOVE: u8 = 6;
const PATCH: u8 = 7;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Record {
    Put(ChunkMeta),
    Stage(ChunkMeta),
    Commit(ChunkId),
    Discard(ChunkId),
    Remove(ChunkId),
    Move(ChunkMeta),
    Patch(PatchRecord),
}

/// One more layer on the committed version. Everything below is in the records
/// before this one, so it stays as short as any other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PatchRecord {
    pub id: ChunkId,
    pub pending: bool,
    pub base: ChunkVer,
    pub version: ChunkVer,
    pub len: u32,
    pub checksum: u32,
    pub layer: Layer,
}

fn corrupt(offset: u64) -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::ChecksumMismatch,
        format!("corrupt metadata WAL at byte {offset}"),
    )
}

fn file_header(config: EngineConfig) -> [u8; FILE_HEADER] {
    let mut header = [0; FILE_HEADER];
    header[..8].copy_from_slice(MAGIC);
    header[8..12].copy_from_slice(&config.max_chunk.to_le_bytes());
    header[12..16].copy_from_slice(&config.regions.to_le_bytes());
    let crc = crc32c(&header[..16]);
    header[16..].copy_from_slice(&crc.to_le_bytes());
    header
}

pub(crate) fn compacted_header(config: EngineConfig, durable: u64) -> [u8; COMPACTED_HEADER] {
    let mut header = [0; COMPACTED_HEADER];
    header[..8].copy_from_slice(COMPACTED);
    header[8..12].copy_from_slice(&config.max_chunk.to_le_bytes());
    header[12..16].copy_from_slice(&config.regions.to_le_bytes());
    header[16..24].copy_from_slice(&durable.to_le_bytes());
    let crc = crc32c(&header[..24]);
    header[24..].copy_from_slice(&crc.to_le_bytes());
    header
}

/// Bytes that a live entry needs in the log, as a `Put` or a `Stage`.
pub(crate) fn entry_size(meta: &ChunkMeta) -> u64 {
    (RECORD_HEADER + meta.id.as_bytes().len() + META_LEN + layers_len(meta.layers.len())) as u64
}

fn layers_len(count: usize) -> usize {
    match count {
        0 => 0,
        n => 4 + n * LAYER_LEN,
    }
}

fn put_position(at: Position, out: &mut Vec<u8>) {
    out.extend_from_slice(&at.region.to_le_bytes());
    out.push(at.class);
    out.extend_from_slice(&at.slot.to_le_bytes());
}

fn put_layer(layer: &Layer, out: &mut Vec<u8>) {
    put_position(layer.position, out);
    for (start, len) in layer.ranges {
        out.extend_from_slice(&start.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
    }
}

/// Takes little-endian fields off a body whose length was checked.
struct Fields<'a>(&'a [u8]);

impl Fields<'_> {
    fn take<const N: usize>(&mut self) -> [u8; N] {
        let (head, rest) = self.0.split_first_chunk().expect("fixed record length");
        self.0 = rest;
        *head
    }

    fn u32(&mut self) -> u32 {
        u32::from_le_bytes(self.take())
    }

    fn position(&mut self) -> Position {
        Position {
            region: self.u32(),
            class: self.take::<1>()[0],
            slot: u16::from_le_bytes(self.take()),
        }
    }

    fn layer(&mut self) -> Layer {
        Layer {
            position: self.position(),
            ranges: std::array::from_fn(|_| (self.u32(), self.u32())),
        }
    }
}

/// Encode a live index entry without building an owned record.
pub(crate) fn encode_entry(
    meta: &ChunkMeta,
    pending: bool,
    offset: u64,
    out: &mut Vec<u8>,
) -> Result<()> {
    let op = if pending { STAGE } else { PUT };
    encode(op, &meta.id, Body::Chunk(meta), offset, out)
}

enum Body<'a> {
    None,
    Chunk(&'a ChunkMeta),
    Patch(&'a PatchRecord),
}

fn encode(op: u8, id: &ChunkId, body: Body<'_>, offset: u64, out: &mut Vec<u8>) -> Result<()> {
    let id = id.as_bytes();
    if !(1..=u16::MAX as usize).contains(&id.len()) {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "invalid WAL chunk ID length",
        ));
    }
    let count = match body {
        Body::Chunk(meta) => meta.layers.len(),
        // For a patch, whether it is pending.
        Body::Patch(patch) => patch.pending.into(),
        Body::None => 0,
    };
    assert!(count <= MAX_LAYERS, "limited when patching");

    let start = out.len();
    out.reserve(RECORD_HEADER + id.len() + META_LEN + layers_len(count));
    out.extend_from_slice(&offset.to_le_bytes());
    out.push(op | (count as u8) << OP_BITS);
    out.extend_from_slice(&(id.len() as u16).to_le_bytes());
    out.resize(start + RECORD_HEADER, 0);
    out.extend_from_slice(id);
    match body {
        Body::None => {}
        Body::Chunk(meta) => {
            out.extend_from_slice(&meta.version.get().to_le_bytes());
            put_position(meta.position, out);
            out.extend_from_slice(&meta.len.to_le_bytes());
            out.extend_from_slice(&meta.checksum.to_le_bytes());
            if count > 0 {
                out.extend_from_slice(&meta.base_len.to_le_bytes());
                for layer in &meta.layers {
                    put_layer(layer, out);
                }
            }
        }
        Body::Patch(patch) => {
            out.extend_from_slice(&patch.version.get().to_le_bytes());
            out.extend_from_slice(&patch.len.to_le_bytes());
            out.extend_from_slice(&patch.checksum.to_le_bytes());
            out.extend_from_slice(&patch.base.get().to_le_bytes());
            put_layer(&patch.layer, out);
        }
    }
    let out = &mut out[start..];
    let body_crc = crc32c(&out[RECORD_HEADER..]);
    out[11..15].copy_from_slice(&body_crc.to_le_bytes());
    let header_crc = crc32c(&out[..15]);
    out[15..19].copy_from_slice(&header_crc.to_le_bytes());
    Ok(())
}

impl Record {
    pub(crate) fn encode(&self, offset: u64, out: &mut Vec<u8>) -> Result<()> {
        let (op, id, body) = match self {
            Self::Put(m) => (PUT, &m.id, Body::Chunk(m)),
            Self::Stage(m) => (STAGE, &m.id, Body::Chunk(m)),
            Self::Move(m) => (MOVE, &m.id, Body::Chunk(m)),
            Self::Patch(p) => (PATCH, &p.id, Body::Patch(p)),
            Self::Commit(id) => (COMMIT, id, Body::None),
            Self::Discard(id) => (DISCARD, id, Body::None),
            Self::Remove(id) => (REMOVE, id, Body::None),
        };
        encode(op, id, body, offset, out)
    }

    /// A short suffix is recoverable only when the available header fields
    /// are consistent. A read error before the observed EOF is a hard error.
    pub(crate) fn read(
        input: &mut impl Read,
        offset: u64,
        remaining: u64,
    ) -> Result<Option<(Self, u64)>> {
        let n = remaining.min(RECORD_HEADER as u64) as usize;
        let mut header = [0; RECORD_HEADER];
        input.read_exact(&mut header[..n])?;
        if header[..n.min(8)] != offset.to_le_bytes()[..n.min(8)] {
            return Err(corrupt(offset));
        }
        if n <= 8 {
            return Ok(None);
        }
        let (op, count) = (header[8] & ((1 << OP_BITS) - 1), header[8] >> OP_BITS);
        let count = usize::from(count);
        let extra = match op {
            PUT | STAGE | MOVE => META_LEN + layers_len(count),
            PATCH if count <= 1 => PATCH_LEN,
            COMMIT | DISCARD | REMOVE if count == 0 => 0,
            _ => return Err(corrupt(offset)),
        };
        if n < 11 {
            return Ok(None);
        }
        let id_len = u16::from_le_bytes([header[9], header[10]]) as usize;
        if id_len == 0 {
            return Err(corrupt(offset));
        }
        if n > 15 && header[15..n] != crc32c(&header[..15]).to_le_bytes()[..n - 15] {
            return Err(corrupt(offset));
        }
        let record_len = (RECORD_HEADER + id_len + extra) as u64;
        if remaining < record_len {
            return Ok(None);
        }

        // At most 65,535 bytes plus the bounded metadata, even for hostile
        // input. Reuse the allocation for the ID retained by the index.
        let mut body = vec![0; id_len + extra];
        input.read_exact(&mut body)?;
        if header[11..15] != crc32c(&body).to_le_bytes() {
            return Err(corrupt(offset));
        }
        let rest = body.split_off(id_len);
        let id = ChunkId::new(body);
        let mut fields = Fields(&rest);
        let record = match op {
            COMMIT => Self::Commit(id),
            DISCARD => Self::Discard(id),
            REMOVE => Self::Remove(id),
            PATCH => Self::Patch(PatchRecord {
                id,
                pending: count == 1,
                version: ChunkVer(fields.u32()),
                len: fields.u32(),
                checksum: fields.u32(),
                base: ChunkVer(fields.u32()),
                layer: fields.layer(),
            }),
            _ => {
                let mut meta = ChunkMeta {
                    id,
                    version: ChunkVer(fields.u32()),
                    position: fields.position(),
                    len: fields.u32(),
                    checksum: fields.u32(),
                    base_len: 0,
                    layers: Vec::new(),
                };
                meta.base_len = if count > 0 { fields.u32() } else { meta.len };
                meta.layers = (0..count).map(|_| fields.layer()).collect();
                match op {
                    PUT => Self::Put(meta),
                    STAGE => Self::Stage(meta),
                    _ => Self::Move(meta),
                }
            }
        };
        Ok(Some((record, record_len)))
    }
}

/// Whether the bytes from `offset` are an append whose tail never reached the
/// disk. They must be zero up to the end of the file, either from `offset` or
/// from a sector boundary that cuts an otherwise plausible record short.
fn unwritten(file: &File, offset: u64, len: u64) -> Result<bool> {
    let mut end = offset; // of the nonzero bytes
    let mut at = offset;
    let mut buffer = vec![0; 64 * 1024];
    while at < len {
        let n = (len - at).min(buffer.len() as u64) as usize;
        file.read_exact_at(&mut buffer[..n], at)?;
        if let Some(last) = buffer[..n].iter().rposition(|&b| b != 0) {
            end = at + last as u64 + 1;
        }
        at += n as u64;
    }
    if end == offset {
        return Ok(true);
    }
    let cut = end.next_multiple_of(SECTOR);
    if cut >= len {
        return Ok(false);
    }
    let mut prefix = vec![0; (cut - offset).min(MAX_RECORD) as usize];
    file.read_exact_at(&mut prefix, offset)?;
    Ok(matches!(
        Record::read(&mut prefix.as_slice(), offset, cut - offset),
        Ok(None)
    ))
}

/// Fill from `end` to a page boundary past it and return the new length. The
/// caller must sync before relying on it.
pub(crate) fn write_zeros(file: &File, end: u64) -> Result<u64> {
    let ahead = end.clamp(*RESERVE.start(), *RESERVE.end());
    let to = (end + ahead).next_multiple_of(PAGE);
    file.write_all_at(&vec![0; (to - end) as usize], end)?;
    Ok(to)
}

#[derive(Debug)]
pub(crate) struct Wal {
    // Shared with a rewrite, which reads behind the append position.
    pub(crate) file: Arc<File>,
    pub(crate) offset: u64,
    // Durable zeros fill the file from the last record up to here.
    pub(crate) reserved: u64,
    // Most unit tests compare whole files and so opt out.
    pub(crate) reserves: bool,
    frame: Vec<u8>,
    pub(crate) poisoned: bool,
    #[cfg(test)]
    pub(crate) fail_sync: bool,
    #[cfg(test)]
    pub(crate) trace: Option<std::sync::Arc<crate::power_tests::Trace>>,
}

impl Wal {
    pub(crate) fn open(
        root: &Path,
        config: EngineConfig,
        mut replay: impl FnMut(Record) -> Result<()>,
    ) -> Result<Self> {
        let mut file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("metadata.wal"))?;
        let len = file.metadata()?.len();
        let (header, durable) = Self::check_header(&file, len, config)?;
        file.seek(SeekFrom::Start(header))?;

        let mut offset = header;
        let mut reader = BufReader::with_capacity(256 * 1024, &file);
        while offset < len {
            // A record cannot span the durable length.
            let settled = offset < durable;
            let end = if settled { durable } else { len };
            let next = match Record::read(&mut reader, offset, end - offset) {
                Err(error)
                    if !settled
                        && error.code() == StatusCode::ChecksumMismatch
                        && unwritten(&file, offset, len)? =>
                {
                    None
                }
                next => next?,
            };
            let Some((record, size)) = next else {
                if settled {
                    return Err(corrupt(offset));
                }
                file.set_len(offset)?;
                break;
            };
            replay(record)?;
            offset += size;
        }
        // A complete final append may only exist in the kernel page cache
        // after a process crash. Persist the recovered prefix before permitting
        // reuse of any data extent it made free.
        file.sync_all()?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(Self {
            file: Arc::new(file),
            offset,
            reserved: offset,
            reserves: !cfg!(test),
            frame: Vec::new(),
            poisoned: false,
            #[cfg(test)]
            fail_sync: false,
            #[cfg(test)]
            trace: None,
        })
    }

    /// Validate the header, or finish one whose creation was interrupted.
    /// Return its length and the length that was durable from the start.
    fn check_header(mut file: &File, len: u64, config: EngineConfig) -> Result<(u64, u64)> {
        let mismatch = || {
            ThreeFsError::new(
                StatusCode::InvalidArgument,
                "metadata WAL has another layout",
            )
        };
        let mut actual = [0; COMPACTED_HEADER];
        let n = len.min(COMPACTED_HEADER as u64) as usize;
        file.read_exact(&mut actual[..n])?;
        if OUTDATED.iter().any(|old| actual[..8] == old[..]) {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "chunk data of an earlier version with slots of one size. Use an empty directory",
            ));
        }
        if actual[..8] == COMPACTED[..] {
            let durable = u64::from_le_bytes(actual[16..24].try_into().unwrap());
            if n < COMPACTED_HEADER || actual[24..] != crc32c(&actual[..24]).to_le_bytes() {
                return Err(corrupt(0));
            }
            if actual != compacted_header(config, durable) {
                return Err(mismatch());
            }
            if !(COMPACTED_HEADER as u64..=len).contains(&durable) {
                return Err(corrupt(len));
            }
            return Ok((COMPACTED_HEADER as u64, durable));
        }
        let expected = file_header(config);
        let n = n.min(FILE_HEADER);
        let actual = &actual[..FILE_HEADER];
        if n < FILE_HEADER {
            // The first sync may have been interrupted. Never overwrite a
            // partial file whose bytes disagree with the requested geometry.
            if actual[..n] != expected[..n] {
                return Err(corrupt(0));
            }
            file.seek(SeekFrom::Start(n as u64))?;
            file.write_all(&expected[n..])?;
        } else if actual[16..] != crc32c(&actual[..16]).to_le_bytes() {
            return Err(corrupt(0));
        } else if actual[..8] != MAGIC[..] {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "unsupported metadata WAL format",
            ));
        } else if actual != expected {
            return Err(mismatch());
        }
        Ok((FILE_HEADER as u64, FILE_HEADER as u64))
    }

    /// Check before reserving or overwriting any data slots. A failed sync
    /// might have published a new extent that only recovery can identify.
    pub(crate) fn ensure_healthy(&self) -> Result<()> {
        if self.poisoned {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "metadata WAL requires reopen after failed append",
            ));
        }
        Ok(())
    }

    /// Append every record in order. An error leaves the outcome of the entire
    /// batch unknown until the log is replayed.
    ///
    /// Sync before crossing into another page. Otherwise a power cut could
    /// keep a later page and lose an earlier one. Recovery cannot tell such a
    /// hole from damage to acknowledged records. A page holds dozens of
    /// typical records, so most batches still need one sync.
    pub(crate) fn append<'a>(
        &mut self,
        records: impl IntoIterator<Item = &'a Record>,
    ) -> Result<()> {
        self.ensure_healthy()?;
        self.frame.clear();
        for record in records {
            record.encode(self.offset + self.frame.len() as u64, &mut self.frame)?;
        }
        self.poisoned = true;
        self.reserve()?;
        let mut written = 0;
        while written < self.frame.len() {
            let begin = self.offset + written as u64;
            let room = (PAGE - begin % PAGE) as usize;
            let end = self.frame.len().min(written + room);
            self.persist(written..end)?;
            written = end;
        }
        self.offset += self.frame.len() as u64;
        self.poisoned = false;
        Ok(())
    }

    /// Make room for the frame unless there is enough.
    fn reserve(&mut self) -> Result<()> {
        let end = self.offset + self.frame.len() as u64;
        if !self.reserves || end <= self.reserved {
            return Ok(());
        }
        #[cfg(test)]
        let begin = self.trace.as_ref().map(|t| t.tick());
        // Zeros past the frame, and zeros for its own bytes before them.
        let from = self.reserved.max(self.offset);
        self.file
            .write_all_at(&vec![0; (end - from) as usize], from)?;
        let reserved = write_zeros(&self.file, end)?;
        #[cfg(test)]
        crate::crash_tests::cut("wal_reserving");
        self.file.sync_data()?;
        #[cfg(test)]
        if let (Some(trace), Some(begin)) = (&self.trace, begin) {
            trace.push(begin, crate::power_tests::Op::LogReserve(reserved));
        }
        self.reserved = reserved;
        Ok(())
    }

    fn persist(&mut self, part: Range<usize>) -> Result<()> {
        #[cfg(test)]
        let end = self.offset + part.end as u64;
        #[cfg(test)]
        let started = self.trace.as_ref().map(|t| t.log_write(end));
        #[cfg(not(test))]
        (&*self.file).write_all(&self.frame[part])?;
        #[cfg(test)]
        {
            let split = part.start + part.len().min(RECORD_HEADER);
            (&*self.file).write_all(&self.frame[part.start..split])?;
            crate::crash_tests::cut("wal_partial");
            (&*self.file).write_all(&self.frame[split..part.end])?;
            crate::crash_tests::cut("wal_written");
        }
        #[cfg(test)]
        if self.fail_sync {
            return Err(ThreeFsError::new(
                StatusCode::Internal,
                "injected metadata sync failure",
            ));
        }
        self.file.sync_data()?;
        #[cfg(test)]
        if let (Some(trace), Some(begin)) = (&self.trace, started) {
            trace.push(begin, crate::power_tests::Op::LogSync(end));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn fail_next_sync(&mut self) {
        self.fail_sync = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const CONFIG: EngineConfig = EngineConfig {
        max_chunk: 4096,
        regions: 4,
    };

    struct LogDir(PathBuf);

    impl LogDir {
        fn new() -> Self {
            static SERIAL: AtomicUsize = AtomicUsize::new(0);
            let dir = std::env::temp_dir().join(format!(
                "threefs-wal-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> PathBuf {
            self.0.join("metadata.wal")
        }

        fn open(&self) -> Result<(Wal, Vec<Record>)> {
            let mut replayed = Vec::new();
            let wal = Wal::open(&self.0, CONFIG, |record| {
                replayed.push(record);
                Ok(())
            })?;
            Ok((wal, replayed))
        }
    }

    impl Drop for LogDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn sample() -> ChunkMeta {
        ChunkMeta {
            id: ChunkId::new([0, 5, 0xff, 7]),
            version: ChunkVer(123),
            position: Position {
                region: 3,
                class: 2,
                slot: 255,
            },
            len: 2048,
            checksum: 0x1234abcd,
            base_len: 2048,
            layers: Vec::new(),
        }
    }

    fn layered() -> ChunkMeta {
        let layer = |n: u32| Layer {
            position: Position {
                region: n,
                class: 1,
                slot: 9,
            },
            ranges: [(n, 7), (n * 100, n % 2)],
        };
        ChunkMeta {
            base_len: 1234,
            layers: (1..=5).map(layer).collect(),
            ..sample()
        }
    }

    fn patch(pending: bool) -> Record {
        Record::Patch(PatchRecord {
            id: sample().id,
            pending,
            base: ChunkVer(8),
            version: ChunkVer(9),
            len: 77,
            checksum: 78,
            layer: layered().layers[2],
        })
    }

    #[test]
    fn every_prefix_recovers_complete_records_and_can_append_again() {
        let dir = LogDir::new();
        let m = sample();
        let records = [
            Record::Put(m.clone()),
            Record::Stage(m.clone()),
            Record::Commit(m.id.clone()),
            Record::Discard(m.id.clone()),
            Record::Move(m.clone()),
            Record::Put(layered()),
            patch(true),
            Record::Stage(layered()),
            patch(false),
            Record::Move(layered()),
            Record::Remove(m.id.clone()),
        ];
        let (mut wal, _) = dir.open().unwrap();
        let mut boundaries = vec![FILE_HEADER];
        for record in &records {
            wal.append([record]).unwrap();
            boundaries.push(wal.offset as usize);
        }
        drop(wal);
        let path = dir.path();
        let complete = fs::read(&path).unwrap();
        let sentinel = Record::Remove(ChunkId::new([42]));
        for cut in 0..=complete.len() {
            fs::write(&path, &complete[..cut]).unwrap();
            let committed = boundaries[1..].partition_point(|end| *end <= cut);
            let (mut wal, mut seen) = dir.open().unwrap();
            assert_eq!(seen, records[..committed], "cut={cut}");
            assert_eq!(
                fs::read(&path).unwrap(),
                &complete[..boundaries[committed]],
                "cut={cut}"
            );
            wal.append([&sentinel]).unwrap();
            drop(wal);
            seen.push(sentinel.clone());
            assert_eq!(dir.open().unwrap().1, seen, "cut={cut}");
        }
    }

    #[test]
    fn a_torn_batch_recovers_its_longest_complete_prefix() {
        let log = LogDir::new();
        let batch = [
            Record::Stage(layered()),
            Record::Commit(sample().id),
            patch(true),
            Record::Remove(sample().id),
        ];
        let (mut wal, _) = log.open().unwrap();
        let mut ends = vec![FILE_HEADER];
        for n in 1..=batch.len() {
            // Find each record boundary from a separate log.
            let probe = LogDir::new();
            let (mut wal, _) = probe.open().unwrap();
            wal.append(&batch[..n]).unwrap();
            ends.push(fs::metadata(probe.path()).unwrap().len() as usize);
        }
        wal.append(&batch).unwrap();
        drop(wal);
        let bytes = fs::read(log.path()).unwrap();
        assert_eq!(bytes.len(), ends[batch.len()]);
        for cut in FILE_HEADER..=bytes.len() {
            fs::write(log.path(), &bytes[..cut]).unwrap();
            let (mut wal, replayed) = log.open().unwrap();
            let complete = ends.iter().filter(|&&end| end <= cut).count() - 1;
            assert_eq!(replayed, batch[..complete], "cut at {cut}");
            if complete < batch.len() {
                wal.append(&batch[complete..]).unwrap();
            }
            drop(wal);
            assert_eq!(fs::read(log.path()).unwrap(), bytes);
        }
    }

    #[test]
    fn a_zero_filled_tail_is_an_unwritten_append() {
        let log = LogDir::new();
        let (mut wal, _) = log.open().unwrap();
        let batch = vec![Record::Put(sample()); 40];
        let mut ends = vec![FILE_HEADER];
        for record in &batch {
            wal.append([record]).unwrap();
            ends.push(wal.offset as usize);
        }
        drop(wal);
        let bytes = fs::read(log.path()).unwrap();
        assert!(bytes.len() > 3 * SECTOR as usize);
        for lost in FILE_HEADER..=bytes.len() {
            let mut torn = bytes.clone();
            torn[lost..].fill(0);
            fs::write(log.path(), &torn).unwrap();
            // Only a lost append starts at a record or loses whole sectors.
            // Zeros from inside the sector before may be the record's own.
            let complete = ends.iter().filter(|&&end| end <= lost).count() - 1;
            let nonzero = torn.iter().rposition(|&b| b != 0).unwrap() + 1;
            let sector = nonzero.next_multiple_of(SECTOR as usize);
            let cut_short = ends.get(complete + 1).is_some_and(|&end| sector < end);
            match log.open() {
                Ok((mut wal, replayed)) => {
                    // A record may begin with zeros of its own.
                    let whole = bytes[ends[complete]..lost].iter().all(|&b| b == 0);
                    assert!(whole || cut_short, "lost from {lost}");
                    assert_eq!(replayed, batch[..complete], "lost from {lost}");
                    if complete < batch.len() {
                        wal.append(&batch[complete..]).unwrap();
                    }
                    drop(wal);
                    assert_eq!(fs::read(log.path()).unwrap(), bytes);
                }
                Err(error) => {
                    let whole = lost % SECTOR as usize == 0;
                    assert!(lost != ends[complete] && !whole, "lost from {lost}");
                    assert_eq!(error.code(), StatusCode::ChecksumMismatch);
                    assert_eq!(fs::read(log.path()).unwrap(), torn);
                }
            }
        }
    }

    #[test]
    fn reserved_space_is_reused_and_does_not_hide_damage() {
        let dir = LogDir::new();
        let (mut wal, _) = dir.open().unwrap();
        wal.reserves = true;
        let record = Record::Put(sample());
        let len = |log: &LogDir| fs::metadata(log.path()).unwrap().len();
        wal.append([&record]).unwrap();
        let first = len(&dir);
        assert_eq!(first, wal.reserved);
        assert!(first % PAGE == 0 && first > *RESERVE.start());
        wal.append([&record]).unwrap();
        assert_eq!(len(&dir), first);
        let mut count = 2;
        while wal.reserved == first {
            wal.append(&vec![record.clone(); 80]).unwrap();
            count += 80;
        }
        assert!(len(&dir) > first);
        let used = wal.offset as usize;
        drop(wal);
        let bytes = fs::read(dir.path()).unwrap();
        assert!(bytes[used..].iter().all(|&b| b == 0));

        // The last record is followed by zeros, yet damage to it still counts.
        let last = used - (RECORD_HEADER + 4 + META_LEN);
        for byte in last..used {
            let mut changed = bytes.clone();
            changed[byte] ^= 0x80;
            fs::write(dir.path(), &changed).unwrap();
            assert_eq!(dir.open().unwrap_err().code(), StatusCode::ChecksumMismatch);
            assert_eq!(fs::read(dir.path()).unwrap(), changed);
        }
        fs::write(dir.path(), &bytes).unwrap();
        assert_eq!(dir.open().unwrap().1.len(), count);
        assert_eq!(len(&dir), used as u64);
    }

    #[test]
    fn corrupted_headers_lengths_and_bodies_are_never_trimmed() {
        let dir = LogDir::new();
        let (mut wal, _) = dir.open().unwrap();
        wal.append([&Record::Put(sample())]).unwrap();
        wal.append([&Record::Remove(sample().id)]).unwrap();
        drop(wal);
        let path = dir.path();
        let original = fs::read(&path).unwrap();
        for byte in 0..original.len() {
            let mut changed = original.clone();
            changed[byte] ^= 0x80;
            fs::write(&path, &changed).unwrap();
            assert_eq!(
                dir.open().unwrap_err().code(),
                StatusCode::ChecksumMismatch,
                "byte={byte}"
            );
            assert_eq!(fs::read(&path).unwrap(), changed);
        }

        // A valid record copied to a different position still fails.
        let mut repeated = original.clone();
        repeated.extend_from_slice(&original[FILE_HEADER..]);
        fs::write(&path, &repeated).unwrap();
        assert_eq!(dir.open().unwrap_err().code(), StatusCode::ChecksumMismatch);
        fs::write(&path, b"wrong").unwrap();
        assert_eq!(dir.open().unwrap_err().code(), StatusCode::ChecksumMismatch);
        assert_eq!(fs::read(&path).unwrap(), b"wrong");
    }

    #[test]
    fn geometry_and_replay_errors_preserve_the_file() {
        let dir = LogDir::new();
        dir.open()
            .unwrap()
            .0
            .append([&Record::Put(sample())])
            .unwrap();
        let bytes = fs::read(dir.path()).unwrap();
        for (max_chunk, regions) in [(8192, 4), (4096, 2)] {
            let config = EngineConfig { max_chunk, regions };
            let error = Wal::open(&dir.0, config, |_| panic!("wrong geometry")).unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument);
        }
        let error = Wal::open(&dir.0, CONFIG, |_| {
            Err(ThreeFsError::new(StatusCode::AlreadyExists, "duplicate"))
        })
        .unwrap_err();
        assert_eq!(error.code(), StatusCode::AlreadyExists);
        assert_eq!(fs::read(dir.path()).unwrap(), bytes);

        // Logs of older versions are refused by name, not reported as damage.
        for old in OUTDATED {
            let mut old = [old.as_slice(), &[7; 80]].concat();
            for _ in 0..2 {
                fs::write(dir.path(), &old).unwrap();
                let error = dir.open().unwrap_err();
                assert_eq!(error.code(), StatusCode::VersionMismatch);
                assert!(error.to_string().contains("empty directory"));
                assert_eq!(fs::read(dir.path()).unwrap(), old);
                old.truncate(20);
            }
        }
    }

    #[test]
    fn failed_write_or_sync_poison_until_reopen() {
        let dir = LogDir::new();
        let record = Record::Stage(sample());
        for fail_write in [true, false] {
            let (mut wal, _) = dir.open().unwrap();
            if fail_write {
                wal.file = File::open(dir.path()).unwrap().into(); // read-only
            } else {
                wal.fail_next_sync();
            }
            assert!(wal.append([&record]).is_err());
            assert_eq!(
                wal.ensure_healthy().unwrap_err().code(),
                StatusCode::Unavailable
            );
            assert_eq!(
                wal.append([&record]).unwrap_err().code(),
                StatusCode::Unavailable
            );
            drop(wal);
            let (healthy, replayed) = dir.open().unwrap();
            healthy.ensure_healthy().unwrap();
            if fail_write {
                assert!(replayed.is_empty());
            } else {
                assert_eq!(replayed, std::slice::from_ref(&record));
            }
        }
    }

    #[test]
    fn key_length_is_bounded_before_io() {
        let dir = LogDir::new();
        let (mut wal, _) = dir.open().unwrap();
        for len in [0, u16::MAX as usize + 1] {
            let err = wal
                .append([&Record::Commit(ChunkId::new(vec![0; len]))])
                .unwrap_err();
            assert_eq!(err.code(), StatusCode::InvalidArgument);
            wal.ensure_healthy().unwrap();
        }
        let largest = Record::Remove(ChunkId::new(vec![0x42; u16::MAX as usize]));
        wal.append([&largest]).unwrap();
        drop(wal);
        assert_eq!(dir.open().unwrap().1, [largest]);
    }
}
