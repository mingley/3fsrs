//! Portable CRC32C (Castagnoli). All public values are finalized, so zero
//! identifies an empty stream and a stored checksum can be extended directly.

use crate::{Result, StatusCode, ThreeFsError};

/// Streaming 32-bit checksum over a sequence of byte slices.
pub trait Checksum: Default {
    fn update(&mut self, bytes: &[u8]);
    fn value(&self) -> u32;

    fn verify(&self, expected: u32) -> Result<()> {
        let actual = self.value();
        if actual == expected {
            Ok(())
        } else {
            Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                format!("expected {expected:#010x}, computed {actual:#010x}"),
            ))
        }
    }
}

/// CRC32C accumulator for a scatter/gather buffer.
#[derive(Debug, Default, Clone, Copy)]
pub struct Crc32c(u32);

impl Checksum for Crc32c {
    fn update(&mut self, bytes: &[u8]) {
        self.0 = crc32c_extend(self.0, bytes);
    }

    fn value(&self) -> u32 {
        self.0
    }
}

// Reflected representation of the Castagnoli polynomial 0x1edc6f41.
const fn shift_bit(crc: u32) -> u32 {
    (crc >> 1) ^ if crc & 1 != 0 { 0x82f6_3b78 } else { 0 }
}

// TABLE[n][b] is the remainder for byte b followed by n zero bytes,
// starting with the zero register. Generated once at compile time.
static TABLE: [[u32; 256]; 8] = {
    let mut table = [[0; 256]; 8];
    let mut byte = 0;
    while byte < 256 {
        let mut remainder = byte as u32;
        let mut n = 0;
        while n < 8 {
            let mut bits = 8;
            while bits > 0 {
                remainder = shift_bit(remainder);
                bits -= 1;
            }
            table[n][byte] = remainder;
            n += 1;
        }
        byte += 1;
    }
    table
};

/// CRC32C of a complete byte slice.
#[must_use]
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_extend(0, bytes)
}

/// CRC32C of the stream with checksum `previous` followed by `bytes`.
#[must_use]
pub fn crc32c_extend(previous: u32, bytes: &[u8]) -> u32 {
    let mut crc = !previous;
    let (blocks, tail) = bytes.as_chunks::<8>();
    for block in blocks {
        // Slicing by eight uses linearity over GF(2) to replace the serial
        // dependency between consecutive byte lookups with independent reads.
        let [a, b, c, d] = crc.to_le_bytes();
        crc = TABLE[7][(block[0] ^ a) as usize]
            ^ TABLE[6][(block[1] ^ b) as usize]
            ^ TABLE[5][(block[2] ^ c) as usize]
            ^ TABLE[4][(block[3] ^ d) as usize]
            ^ TABLE[3][block[4] as usize]
            ^ TABLE[2][block[5] as usize]
            ^ TABLE[1][block[6] as usize]
            ^ TABLE[0][block[7] as usize];
    }
    for &byte in tail {
        crc = (crc >> 8) ^ TABLE[0][(crc as u8 ^ byte) as usize];
    }
    !crc
}

// Multiply remainders modulo the CRC polynomial. In reflected order, the
// highest bit represents x^0 and shifting right multiplies by x.
const fn multiply(mut a: u32, mut b: u32) -> u32 {
    let mut result = 0;
    while b != 0 {
        if b & (1 << 31) != 0 {
            result ^= a;
        }
        b <<= 1;
        a = shift_bit(a);
    }
    result
}

// One factor for each bit of a 64-bit byte count. Squaring doubles the
// number of bytes advanced, starting at x^8 (one byte).
static ADVANCE: [u32; 64] = {
    let mut factors = [0; 64];
    factors[0] = 1 << (31 - 8);
    let mut i = 1;
    while i < 64 {
        factors[i] = multiply(factors[i - 1], factors[i - 1]);
        i += 1;
    }
    factors
};

/// CRC32C of A followed by B, given their separate checksums and B's length.
/// No bytes are reread. A zero-length suffix always leaves the prefix unchanged.
#[must_use]
pub fn crc32c_combine(mut first: u32, second: u32, mut second_len: u64) -> u32 {
    if second_len == 0 {
        return first;
    }
    // Advancing the prefix by B's length then XORing B's CRC cancels the
    // effects of the final and initial complements at the join.
    while second_len != 0 {
        first = multiply(first, ADVANCE[second_len.trailing_zeros() as usize]);
        second_len &= second_len - 1;
    }
    first ^ second
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_check_value_and_iscsi_vectors() {
        assert_eq!(crc32c(&[]), 0);
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        // RFC 3720, Appendix B.4, interpreted as little-endian digests.
        assert_eq!(crc32c(&[0; 32]), 0x8a91_36aa);
        assert_eq!(crc32c(&[0xff; 32]), 0x62a8_ab43);
        let mut ascending = std::array::from_fn::<_, 32, _>(|i| i as u8);
        assert_eq!(crc32c(&ascending), 0x46dd_794e);
        ascending.reverse();
        assert_eq!(crc32c(&ascending), 0x113f_db5c);
    }

    // Independent bit-at-a-time oracle with the polynomial in normal order.
    fn bitwise(previous: u32, bytes: &[u8]) -> u32 {
        let mut crc = !previous.reverse_bits();
        for &b in bytes {
            crc ^= (b.reverse_bits() as u32) << 24;
            for _ in 0..8 {
                crc = (crc << 1) ^ if crc >> 31 != 0 { 0x1edc_6f41 } else { 0 };
            }
        }
        !crc.reverse_bits()
    }

    #[test]
    fn slicing_matches_bitwise_for_offsets_tails_and_seeds() {
        let mut seed = 42_u32;
        let data: [u8; 4104] = std::array::from_fn(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        });
        for offset in 0..8 {
            for len in (0..=64).chain([255, 256, 1023, 4095, 4096, 4097]) {
                let slice = &data[offset..][..len];
                for start in [0, 0xdead_beef, u32::MAX] {
                    assert_eq!(crc32c_extend(start, slice), bitwise(start, slice));
                }
            }
        }
    }

    #[test]
    fn extending_and_combining_at_every_split_matches_one_pass() {
        let bytes: [u8; 257] = std::array::from_fn(|i| i as u8);
        let expected = crc32c(&bytes);
        for split in 0..=bytes.len() {
            let (a, b) = bytes.split_at(split);
            let mut stream = Crc32c::default();
            stream.update(a);
            assert_eq!(
                crc32c_combine(stream.value(), crc32c(b), b.len() as u64),
                expected
            );
            stream.update(b);
            stream.verify(expected).unwrap();
            assert_eq!(
                stream.verify(expected ^ 1).unwrap_err().code(),
                StatusCode::ChecksumMismatch
            );
        }
        assert_eq!(crc32c_combine(expected, 1, 0), expected);
    }

    #[test]
    fn combine_uses_all_64_bits_of_the_length() {
        let first = crc32c(b"prefix");
        // A shift by 2^k bytes equals a shift by (2^k - 1) followed by one.
        for k in 1..64 {
            let n = 1_u64 << k;
            let almost = crc32c_combine(first, 0, n - 1);
            assert_eq!(crc32c_combine(first, 0, n), crc32c_combine(almost, 0, 1));
        }
    }
}
