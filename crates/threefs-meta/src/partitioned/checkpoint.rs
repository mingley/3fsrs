//! Names of snapshots, and the format that they had before they were made of
//! runs: one file with all entries.
//!
//! After a magic, the store identity, the position and its epoch, such a file is
//! a sequence of blocks, each with a u32 length and a CRC32C. Entries are a u16
//! key length, a u32 value length, a u64 version, the key and the value. An
//! empty block and the total entry count end the file.

use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};

use bytes::{Buf, Bytes};
use threefs_core::{Result, crc32c};

use super::log::corrupt;
use super::{Entry, Key, Write};

const MAGIC: &[u8; 8] = b"3FMSNP\0\x02";

pub(super) fn path(root: &Path, position: u64) -> PathBuf {
    root.join(format!("checkpoint.{position:020}"))
}

/// The epoch of a snapshot in the old format. `None` if it has the new one.
pub(super) fn epoch(path: &Path, store: u64, position: u64) -> Result<Option<u64>> {
    let mut input = File::open(path)?;
    let mut start = [0; 16];
    let length = input.read(&mut start)?;
    if length < 16 || start[8..] != MAGIC[..] {
        return Ok(None);
    }
    let mut blocks = Blocks::open(path)?;
    blocks.start(store, position).map(Some)
}

struct Blocks<'a> {
    path: &'a Path,
    input: BufReader<File>,
    offset: u64,
}

impl<'a> Blocks<'a> {
    fn open(path: &'a Path) -> Result<Self> {
        Ok(Self {
            path,
            input: BufReader::with_capacity(1 << 20, File::open(path)?),
            offset: 0,
        })
    }

    fn start(&mut self, store: u64, position: u64) -> Result<u64> {
        let mut start = MAGIC.to_vec();
        start.extend_from_slice(&store.to_le_bytes());
        start.extend_from_slice(&position.to_le_bytes());
        let first = self.next()?;
        match first.strip_prefix(&start[..]).map(<[u8; 8]>::try_from) {
            Some(Ok(epoch)) => Ok(u64::from_le_bytes(epoch)),
            _ => Err(corrupt(self.path, 0)),
        }
    }

    fn next(&mut self) -> Result<Bytes> {
        // A short file is damage as well.
        match next_block(&mut self.input) {
            Ok(Some(body)) => {
                self.offset += body.len() as u64 + 8;
                Ok(body)
            }
            _ => Err(corrupt(self.path, self.offset)),
        }
    }
}

fn next_block(input: &mut impl Read) -> std::io::Result<Option<Bytes>> {
    let mut head = [0; 8];
    input.read_exact(&mut head)?;
    let (length, crc) = head.split_at(4);
    let length = u32::from_le_bytes(length.try_into().unwrap());
    let mut body = Vec::new();
    input.take(u64::from(length)).read_to_end(&mut body)?;
    let intact = body.len() == length as usize && crc == crc32c(&body).to_le_bytes();
    Ok(intact.then(|| body.into()))
}

/// Read a snapshot in the old format.
pub(super) fn load(
    path: &Path,
    store: u64,
    position: u64,
    mut add: impl FnMut(Key, Entry),
) -> Result<()> {
    let mut blocks = Blocks::open(path)?;
    blocks.start(store, position)?;
    let mut count = 0_u64;
    loop {
        let mut body = blocks.next()?;
        if body.is_empty() {
            break;
        }
        while !body.is_empty() {
            let (key, entry) = entry(&mut body).ok_or_else(|| corrupt(path, 0))?;
            add(key, entry);
            count += 1;
        }
    }
    if blocks.next()? != count.to_le_bytes()[..] {
        return Err(corrupt(path, blocks.offset));
    }
    Ok(())
}

fn entry(body: &mut Bytes) -> Option<(Key, Entry)> {
    let key = body.try_get_u16_le().ok()? as usize;
    let value = body.try_get_u32_le().ok()? as usize;
    let version = body.try_get_u64_le().ok()?;
    if body.len() < key + value {
        return None;
    }
    let key = Key::from(&*body.split_to(key));
    let write = Write::Set(Bytes::copy_from_slice(&body.split_to(value)));
    Some((key, Entry { version, write }))
}
