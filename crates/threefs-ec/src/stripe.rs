//! Names and descriptors of stripes.
//!
//! A stripe is immutable. Its name holds the version of the key it was made
//! from, so a stripe can only become live by a conditional seal of exactly that
//! version. Once the key has moved on, an unreferenced stripe is dead for good.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{ChainId, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c};

use crate::{EncodingArgs, MatrixKind};

/// Where the fragments of a group of chains go: one per chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    pub encoding: EncodingArgs,
    pub chains: Vec<ChainId>,
}

impl Layout {
    pub fn new(encoding: EncodingArgs, chains: Vec<ChainId>) -> Result<Self> {
        let mut distinct = chains.clone();
        distinct.sort_unstable();
        distinct.dedup();
        let total = encoding
            .data_fragments
            .checked_add(encoding.parity_fragments);
        if distinct.len() != chains.len() || total != u32::try_from(chains.len()).ok() {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "expected one distinct chain per fragment",
            ));
        }
        Ok(Self { encoding, chains })
    }

    /// Rotate fragment 0 by key, so that data reads spread over every chain.
    fn placement(&self, id: &ChunkId) -> impl Iterator<Item = ChainId> {
        let start = crc32c(id.as_bytes()) as usize % self.chains.len();
        self.chains[start..]
            .iter()
            .chain(&self.chains[..start])
            .copied()
    }

    /// Identifies conversions. Two workers that convert one version under one
    /// layout write identical fragments under identical names and can overlap
    /// safely. A different layout must not reuse those names.
    fn tag(&self) -> u64 {
        let mut bytes = Vec::with_capacity(9 + self.chains.len() * 4);
        bytes.put_u8(matrix_tag(self.encoding.matrix));
        bytes.put_u32(self.encoding.data_fragments);
        for chain in &self.chains {
            bytes.put_u32(chain.get());
        }
        u64::from(crc32c(&bytes)) << 16 | bytes.len() as u64 & 0xffff
    }
}

/// Distinguishes stripes made from one version of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Nonce(u64);

impl Nonce {
    const DIRECT: u64 = 1 << 63;

    /// For conversions, which are deterministic.
    pub(crate) fn conversion(layout: &Layout) -> Self {
        Self(layout.tag())
    }

    /// For new data. `unique` must differ between any two writes that could
    /// start from the same version of a key. The top bit is ignored.
    #[must_use]
    pub fn direct(unique: u64) -> Self {
        Self(unique | Self::DIRECT)
    }
}

/// One attempt to stripe one version of a key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StripeName {
    pub source: ChainId,
    pub id: ChunkId,
    pub base: ChunkVer,
    pub nonce: Nonce,
}

/// Escape zero bytes and end with 0, 0, so that encoded names order like the
/// original keys even when one is a prefix of another.
fn escape(id: &[u8], out: &mut Vec<u8>) {
    for &byte in id {
        out.push(byte);
        if byte == 0 {
            out.push(1);
        }
    }
    out.extend([0, 0]);
}

impl StripeName {
    /// Fragment keys sort by source chain and then by source key.
    pub(crate) fn fragment(&self, index: usize) -> ChunkId {
        let mut key = Vec::with_capacity(self.id.as_bytes().len() + 24);
        key.put_u32(self.source.get());
        escape(self.id.as_bytes(), &mut key);
        key.put_u32(self.base.get());
        key.put_u64(self.nonce.0);
        key.put_u8(index as u8);
        ChunkId::new(key)
    }

    /// Where the fragments of a source chain begin.
    pub(crate) fn scan_start(source: ChainId) -> ChunkId {
        ChunkId::new(source.get().to_be_bytes())
    }

    /// `None` if the key is not a fragment name.
    pub(crate) fn parse(key: &ChunkId) -> Option<(Self, usize)> {
        let mut input = key.as_bytes();
        let source = ChainId(input.try_get_u32().ok()?);
        let mut id = Vec::with_capacity(input.len());
        loop {
            match input.try_get_u8().ok()? {
                0 => match input.try_get_u8().ok()? {
                    0 => break,
                    1 => id.push(0),
                    _ => return None,
                },
                byte => id.push(byte),
            }
        }
        if input.len() != 13 {
            return None;
        }
        let name = Self {
            source,
            id: ChunkId::new(id),
            base: ChunkVer(input.get_u32()),
            nonce: Nonce(input.get_u64()),
        };
        Some((name, usize::from(input.get_u8())))
    }
}

/// The sealed value of a striped key: everything needed to find, check and
/// rebuild its fragments, even after the chain tables have changed.
///
/// Version 1, network byte order: format, matrix, k - 1, m - 1 (u8 each), value
/// length (u32), base version (u32), nonce (u64), then chain (u32) and CRC32C
/// (u32) for each fragment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Descriptor {
    pub encoding: EncodingArgs,
    pub len: u32,
    pub base: ChunkVer,
    pub nonce: Nonce,
    pub fragments: Vec<Placed>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Placed {
    pub chain: ChainId,
    pub crc32c: u32,
}

const FORMAT: u8 = 1;
const HEADER: usize = 20;

fn matrix_tag(matrix: MatrixKind) -> u8 {
    match matrix {
        MatrixKind::Cauchy => 0,
        MatrixKind::Vandermonde => 1,
    }
}

impl Descriptor {
    pub(crate) fn new(
        layout: &Layout,
        id: &ChunkId,
        base: ChunkVer,
        nonce: Nonce,
        len: u32,
        fragments: &[Bytes],
    ) -> Self {
        let placed = layout.placement(id).zip(fragments);
        Self {
            encoding: layout.encoding,
            len,
            base,
            nonce,
            fragments: placed
                .map(|(chain, bytes)| Placed {
                    chain,
                    crc32c: crc32c(bytes),
                })
                .collect(),
        }
    }

    pub(crate) fn name(&self, source: ChainId, id: &ChunkId) -> StripeName {
        StripeName {
            source,
            id: id.clone(),
            base: self.base,
            nonce: self.nonce,
        }
    }

    #[must_use]
    pub fn fragment_len(&self) -> u32 {
        self.len.div_ceil(self.encoding.data_fragments)
    }

    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(HEADER + self.fragments.len() * 8);
        out.put_u8(FORMAT);
        out.put_u8(matrix_tag(self.encoding.matrix));
        out.put_u8((self.encoding.data_fragments - 1) as u8);
        out.put_u8((self.encoding.parity_fragments - 1) as u8);
        out.put_u32(self.len);
        out.put_u32(self.base.get());
        out.put_u64(self.nonce.0);
        for fragment in &self.fragments {
            out.put_u32(fragment.chain.get());
            out.put_u32(fragment.crc32c);
        }
        out.freeze()
    }

    pub fn decode(mut input: &[u8]) -> Result<Self> {
        let corrupt = || {
            ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                "invalid erasure-coding descriptor",
            )
        };
        if input.len() < HEADER || input.get_u8() != FORMAT {
            return Err(corrupt());
        }
        let encoding = EncodingArgs {
            matrix: match input.get_u8() {
                0 => MatrixKind::Cauchy,
                1 => MatrixKind::Vandermonde,
                _ => return Err(corrupt()),
            },
            data_fragments: u32::from(input.get_u8()) + 1,
            parity_fragments: u32::from(input.get_u8()) + 1,
        };
        let (len, base) = (input.get_u32(), ChunkVer(input.get_u32()));
        let nonce = Nonce(input.get_u64());
        let total = encoding.data_fragments + encoding.parity_fragments;
        if len == 0 || total > 256 || input.len() != total as usize * 8 {
            return Err(corrupt());
        }
        let fragments = std::iter::from_fn(|| {
            input.has_remaining().then(|| Placed {
                chain: ChainId(input.get_u32()),
                crc32c: input.get_u32(),
            })
        })
        .collect();
        Ok(Self {
            encoding,
            len,
            base,
            nonce,
            fragments,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(source: u32, id: &[u8], base: u32) -> StripeName {
        StripeName {
            source: ChainId(source),
            id: ChunkId::new(id),
            base: ChunkVer(base),
            nonce: Nonce::direct(7),
        }
    }

    #[test]
    fn fragment_names_round_trip_and_sort_like_their_source_keys() {
        let ids: [&[u8]; 9] = [
            b"", b"\0", b"\0\0", b"\0\x01", b"\x01", b"a", b"a\0", b"a\0\xff", b"a\x01",
        ];
        assert!(ids.is_sorted());
        let mut keys = Vec::new();
        for source in [1, 2, 256] {
            for id in ids {
                for base in [1, 0x0100_0000] {
                    let name = name(source, id, base);
                    let key = name.fragment(255);
                    assert_eq!(StripeName::parse(&key), Some((name, 255)));
                    assert!(key > StripeName::scan_start(ChainId(source)));
                    assert!(key < StripeName::scan_start(ChainId(source + 1)));
                    keys.push(key);
                }
            }
        }
        assert!(keys.is_sorted());
        let whole = name(1, b"key\0", 3).fragment(2);
        for cut in 0..whole.as_bytes().len() {
            let part = ChunkId::new(&whole.as_bytes()[..cut]);
            assert_eq!(StripeName::parse(&part), None);
        }
    }

    #[test]
    fn descriptors_round_trip_and_reject_damage() {
        let encoding = EncodingArgs {
            matrix: MatrixKind::Vandermonde,
            data_fragments: 200,
            parity_fragments: 56,
        };
        let layout = Layout::new(encoding, (0..256).map(ChainId).collect()).unwrap();
        let fragments = vec![Bytes::from_static(b"x"); 256];
        let nonce = Nonce::conversion(&layout);
        let id = ChunkId::new(b"key");
        let descriptor = Descriptor::new(&layout, &id, ChunkVer(9), nonce, 150, &fragments);
        let bytes = descriptor.encode();
        assert!(bytes.len() <= 4096);
        assert_eq!(Descriptor::decode(&bytes).unwrap(), descriptor);
        for cut in 0..bytes.len() {
            assert!(Descriptor::decode(&bytes[..cut]).is_err());
        }
        assert!(Descriptor::decode(&[&bytes[..], &[0; 8]].concat()).is_err());
        // Every chain still holds exactly one fragment after rotation.
        let mut chains: Vec<_> = descriptor.fragments.iter().map(|f| f.chain).collect();
        chains.sort_unstable();
        assert_eq!(chains, layout.chains);
    }

    #[test]
    fn layouts_need_one_distinct_chain_per_fragment() {
        let encoding = EncodingArgs {
            matrix: MatrixKind::Cauchy,
            data_fragments: 2,
            parity_fragments: 1,
        };
        for chains in [vec![1, 2], vec![1, 2, 3, 4], vec![1, 2, 2]] {
            let chains = chains.into_iter().map(ChainId).collect();
            assert!(Layout::new(encoding, chains).is_err());
        }
        let layout = |ids: [u32; 3]| Layout::new(encoding, ids.map(ChainId).to_vec()).unwrap();
        assert_ne!(
            Nonce::conversion(&layout([1, 2, 3])),
            Nonce::conversion(&layout([1, 3, 2]))
        );
    }
}
