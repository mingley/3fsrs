//! Matrix-by-shards products, the inner loop of both encoding and recovery.
//!
//! Every kernel computes `outs[r] = sum of coefficient[r][j] * shards[j]` and
//! must agree bit for bit with [`Kernel::Portable`]. Vector kernels hold several
//! output rows in registers, so each source byte is loaded once per pass.
//!
//! Multiplication by a constant is linear over GF(2). GFNI applies it as an
//! 8x8 bit matrix. Older CPUs look up each nibble with a byte shuffle.

// The only unsafe code in this crate: calls into functions compiled for
// detected CPU features, and vector loads and stores through array references.
#![allow(unsafe_code)]

use crate::gf::{self, Matrix};

/// One constant factor in each form a kernel may need.
#[derive(Debug, Clone, Copy)]
struct Factor {
    value: u8,
    /// Bit matrix for `gf2p8affineqb`: byte 7 - i selects the input bits whose
    /// parity is output bit i.
    #[cfg_attr(not(target_arch = "x86_64"), allow(dead_code))]
    affine: u64,
    /// Products with 0..16 and with 0, 16, .., 240.
    low: [u8; 16],
    high: [u8; 16],
}

impl Factor {
    fn new(value: u8) -> Self {
        let mut rows = [0; 8];
        for input in 0..8 {
            let product = gf::mul(value, 1 << input);
            for (output, row) in rows.iter_mut().rev().enumerate() {
                *row |= (product >> output & 1) << input;
            }
        }
        Self {
            value,
            affine: u64::from_le_bytes(rows),
            low: std::array::from_fn(|i| gf::mul(value, i as u8)),
            high: std::array::from_fn(|i| gf::mul(value, (i as u8) << 4)),
        }
    }
}

/// Instruction set used for the product.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kernel {
    /// Safe table lookups. The reference for every other kernel.
    Portable,
    #[cfg(target_arch = "x86_64")]
    Avx2,
    #[cfg(target_arch = "x86_64")]
    GfniAvx2,
    #[cfg(target_arch = "x86_64")]
    GfniAvx512,
    #[cfg(target_arch = "aarch64")]
    Neon,
}

impl Kernel {
    const ALL: &[Self] = &[
        Self::Portable,
        #[cfg(target_arch = "x86_64")]
        Self::Avx2,
        #[cfg(target_arch = "x86_64")]
        Self::GfniAvx2,
        #[cfg(target_arch = "x86_64")]
        Self::GfniAvx512,
        #[cfg(target_arch = "aarch64")]
        Self::Neon,
    ];

    /// Kernels this CPU can run, slowest first.
    pub fn available() -> impl DoubleEndedIterator<Item = Self> {
        Self::ALL.iter().copied().filter(|kernel| kernel.runs())
    }

    /// The fastest kernel this CPU can run.
    #[must_use]
    pub fn detect() -> Self {
        Self::available().next_back().unwrap_or(Self::Portable)
    }

    /// The standard library caches the CPUID result behind each check.
    fn runs(self) -> bool {
        match self {
            Self::Portable => true,
            #[cfg(target_arch = "x86_64")]
            Self::Avx2 => is_x86_feature_detected!("avx2"),
            #[cfg(target_arch = "x86_64")]
            Self::GfniAvx2 => is_x86_feature_detected!("avx2") && is_x86_feature_detected!("gfni"),
            #[cfg(target_arch = "x86_64")]
            Self::GfniAvx512 => {
                is_x86_feature_detected!("avx512f") && is_x86_feature_detected!("gfni")
            }
            #[cfg(target_arch = "aarch64")]
            Self::Neon => std::arch::is_aarch64_feature_detected!("neon"),
        }
    }
}

/// A matrix prepared for repeated multiplication.
#[derive(Debug, Clone)]
pub struct Product {
    kernel: Kernel,
    columns: usize,
    factors: Vec<Factor>,
}

/// More rows than one pass can hold are computed in slices of this size, so
/// that later passes find the sources in the L2 cache.
const PASS_BYTES: usize = 32 * 1024;

impl Product {
    /// Falls back to portable code if this CPU cannot run `kernel`.
    pub fn new(matrix: &Matrix, kernel: Kernel) -> Self {
        Self {
            // The unsafe calls below rely on this check.
            kernel: if kernel.runs() {
                kernel
            } else {
                Kernel::Portable
            },
            columns: matrix.columns,
            factors: matrix.cells.iter().map(|&v| Factor::new(v)).collect(),
        }
    }

    pub fn rows(&self) -> usize {
        self.factors.len() / self.columns
    }

    /// Overwrites every output. All slices must have the same length.
    pub fn apply(&self, shards: &[&[u8]], outs: &mut [&mut [u8]]) {
        assert_eq!((shards.len(), outs.len()), (self.columns, self.rows()));
        let Some(len) = outs.first().map(|out| out.len()) else {
            return;
        };
        assert!(shards.iter().all(|shard| shard.len() == len));
        assert!(outs.iter().all(|out| out.len() == len));
        let step = if outs.len() <= ROWS { len } else { PASS_BYTES };
        let mut start = 0;
        while start < len {
            let end = len.min(start + step);
            for (outs, factors) in outs
                .chunks_mut(ROWS)
                .zip(self.factors.chunks(ROWS * self.columns))
            {
                match outs {
                    [a] => self.pass([a], factors, shards, start, end),
                    [a, b] => self.pass([a, b], factors, shards, start, end),
                    [a, b, c] => self.pass([a, b, c], factors, shards, start, end),
                    [a, b, c, d] => self.pass([a, b, c, d], factors, shards, start, end),
                    _ => unreachable!("chunks of at most ROWS"),
                }
            }
            start = end;
        }
    }

    fn pass<const R: usize>(
        &self,
        outs: [&mut &mut [u8]; R],
        factors: &[Factor],
        shards: &[&[u8]],
        start: usize,
        end: usize,
    ) {
        let outs = outs.map(|out| &mut out[start..end]);
        match self.kernel {
            Kernel::Portable => portable(outs, factors, shards, start),
            // SAFETY: `new` admits a kernel only after detecting every
            // feature named by the function's `target_feature` attribute.
            #[cfg(target_arch = "x86_64")]
            Kernel::Avx2 => unsafe { x86::avx2(outs, factors, shards, start) },
            // SAFETY: As above.
            #[cfg(target_arch = "x86_64")]
            Kernel::GfniAvx2 => unsafe { x86::gfni_avx2(outs, factors, shards, start) },
            // SAFETY: As above.
            #[cfg(target_arch = "x86_64")]
            Kernel::GfniAvx512 => unsafe { x86::gfni_avx512(outs, factors, shards, start) },
            // SAFETY: As above.
            #[cfg(target_arch = "aarch64")]
            Kernel::Neon => unsafe { arm::neon(outs, factors, shards, start) },
        }
    }
}

/// Output rows held in registers at once. Four two-vector accumulators plus
/// sources and tables fit in 16 registers, and four parities cover most codes.
const ROWS: usize = 4;

fn portable<const R: usize>(
    outs: [&mut [u8]; R],
    factors: &[Factor],
    shards: &[&[u8]],
    start: usize,
) {
    for (out, factors) in outs.into_iter().zip(factors.chunks(shards.len())) {
        out.fill(0);
        for (factor, shard) in factors.iter().zip(shards) {
            let table = &gf::MUL[usize::from(factor.value)];
            for (o, &s) in out.iter_mut().zip(&shard[start..]) {
                *o ^= table[usize::from(s)];
            }
        }
    }
}

/// Expands to one kernel. `$prepare` turns a factor into register operands
/// and `$multiply` applies them to a vector of source bytes.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
macro_rules! kernel {
    (
        $(#[$attribute:meta])* $name:ident, $vector:ty, $width:literal, $unroll:literal,
        $zero:expr, $load:ident, $store:ident, $xor:ident,
        |$factor:ident| $prepare:expr, |$operand:ident, $source:ident| $multiply:expr
    ) => {
        $(#[$attribute])*
        pub fn $name<const R: usize>(
            mut outs: [&mut [u8]; R],
            factors: &[Factor],
            shards: &[&[u8]],
            start: usize,
        ) {
            const STEP: usize = $width * $unroll;
            let columns = shards.len();
            let rows: [&[Factor]; R] = std::array::from_fn(|r| &factors[r * columns..][..columns]);
            let len = outs[0].len();
            let mut at = 0;
            while at < len {
                // The last partial step runs on zero-extended copies.
                let count = STEP.min(len - at);
                let mut sums: [[$vector; $unroll]; R] = [[$zero; $unroll]; R];
                for (j, shard) in shards.iter().enumerate() {
                    let input = &shard[start + at..][..count];
                    let mut padded = [0; STEP];
                    let block: &[u8; STEP] = match input.try_into() {
                        Ok(block) => block,
                        Err(_) => {
                            padded[..count].copy_from_slice(input);
                            &padded
                        }
                    };
                    let (lanes, _) = block.as_chunks::<$width>();
                    let sources: [$vector; $unroll] = std::array::from_fn(|v| $load(&lanes[v]));
                    for r in 0..R {
                        let $factor = &rows[r][j];
                        let $operand = $prepare;
                        for v in 0..$unroll {
                            let $source = sources[v];
                            sums[r][v] = $xor(sums[r][v], $multiply);
                        }
                    }
                }
                for (out, sums) in outs.iter_mut().zip(&sums) {
                    let output = &mut out[at..][..count];
                    if let Ok(block) = <&mut [u8; STEP]>::try_from(&mut *output) {
                        for (lane, &sum) in block.as_chunks_mut::<$width>().0.iter_mut().zip(sums) {
                            $store(lane, sum);
                        }
                    } else {
                        let mut padded = [0; STEP];
                        for (lane, &sum) in padded.as_chunks_mut::<$width>().0.iter_mut().zip(sums) {
                            $store(lane, sum);
                        }
                        output.copy_from_slice(&padded[..count]);
                    }
                }
                at += count;
            }
        }
    };
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use super::Factor;
    use std::arch::x86_64::*;

    #[inline]
    #[target_feature(enable = "avx2")]
    fn load(from: &[u8; 32]) -> __m256i {
        // SAFETY: The reference covers 32 readable bytes. No alignment needed.
        unsafe { _mm256_loadu_si256(from.as_ptr().cast()) }
    }

    #[inline]
    #[target_feature(enable = "avx2")]
    fn store(to: &mut [u8; 32], value: __m256i) {
        // SAFETY: The reference covers 32 writable bytes. No alignment needed.
        unsafe { _mm256_storeu_si256(to.as_mut_ptr().cast(), value) }
    }

    #[inline]
    #[target_feature(enable = "avx2")]
    fn table(from: &[u8; 16]) -> __m256i {
        // SAFETY: The reference covers 16 readable bytes. No alignment needed.
        _mm256_broadcastsi128_si256(unsafe { _mm_loadu_si128(from.as_ptr().cast()) })
    }

    #[inline]
    #[target_feature(enable = "avx512f")]
    fn load_wide(from: &[u8; 64]) -> __m512i {
        // SAFETY: The reference covers 64 readable bytes. No alignment needed.
        unsafe { _mm512_loadu_si512(from.as_ptr().cast()) }
    }

    #[inline]
    #[target_feature(enable = "avx512f")]
    fn store_wide(to: &mut [u8; 64], value: __m512i) {
        // SAFETY: The reference covers 64 writable bytes. No alignment needed.
        unsafe { _mm512_storeu_si512(to.as_mut_ptr().cast(), value) }
    }

    #[inline]
    #[target_feature(enable = "avx2")]
    fn shuffle((low, high): (__m256i, __m256i), source: __m256i) -> __m256i {
        let nibble = _mm256_set1_epi8(0x0f);
        let upper = _mm256_and_si256(_mm256_srli_epi64::<4>(source), nibble);
        _mm256_xor_si256(
            _mm256_shuffle_epi8(low, _mm256_and_si256(source, nibble)),
            _mm256_shuffle_epi8(high, upper),
        )
    }

    kernel!(
        #[target_feature(enable = "avx2")]
        avx2,
        __m256i,
        32,
        2,
        _mm256_setzero_si256(),
        load,
        store,
        _mm256_xor_si256,
        |factor| (table(&factor.low), table(&factor.high)),
        |tables, source| shuffle(tables, source)
    );

    kernel!(
        #[target_feature(enable = "avx2,gfni")]
        gfni_avx2,
        __m256i,
        32,
        2,
        _mm256_setzero_si256(),
        load,
        store,
        _mm256_xor_si256,
        |factor| _mm256_set1_epi64x(factor.affine as i64),
        |matrix, source| _mm256_gf2p8affine_epi64_epi8::<0>(source, matrix)
    );

    kernel!(
        #[target_feature(enable = "avx512f,gfni")]
        gfni_avx512,
        __m512i,
        64,
        4,
        _mm512_setzero_si512(),
        load_wide,
        store_wide,
        _mm512_xor_si512,
        |factor| _mm512_set1_epi64(factor.affine as i64),
        |matrix, source| _mm512_gf2p8affine_epi64_epi8::<0>(source, matrix)
    );
}

#[cfg(target_arch = "aarch64")]
mod arm {
    use super::Factor;
    use std::arch::aarch64::*;

    #[inline]
    #[target_feature(enable = "neon")]
    fn load(from: &[u8; 16]) -> uint8x16_t {
        // SAFETY: The reference covers 16 readable bytes. No alignment needed.
        unsafe { vld1q_u8(from.as_ptr()) }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    fn store(to: &mut [u8; 16], value: uint8x16_t) {
        // SAFETY: The reference covers 16 writable bytes. No alignment needed.
        unsafe { vst1q_u8(to.as_mut_ptr(), value) }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    fn shuffle((low, high): (uint8x16_t, uint8x16_t), source: uint8x16_t) -> uint8x16_t {
        veorq_u8(
            vqtbl1q_u8(low, vandq_u8(source, vdupq_n_u8(0x0f))),
            vqtbl1q_u8(high, vshrq_n_u8::<4>(source)),
        )
    }

    kernel!(
        #[target_feature(enable = "neon")]
        neon,
        uint8x16_t,
        16,
        4,
        vdupq_n_u8(0),
        load,
        store,
        veorq_u8,
        |factor| (load(&factor.low), load(&factor.high)),
        |tables, source| shuffle(tables, source)
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kernel_multiplies_every_pair_of_bytes_correctly() {
        let all: Vec<u8> = (0..=255).collect();
        for kernel in Kernel::available() {
            for value in 0..=255 {
                let product = Product::new(&Matrix::new(1, 1, |_, _| value), kernel);
                let mut out = [0xaa; 256];
                product.apply(&[&all], &mut [&mut out]);
                let expected: Vec<_> = all.iter().map(|&b| gf::mul(value, b)).collect();
                assert_eq!(out[..], expected, "{kernel:?} times {value}");
            }
        }
    }

    #[test]
    fn vector_kernels_match_portable_code_across_shapes_lengths_and_alignments() {
        let bytes: Vec<u8> = (0..80_000_u32)
            .map(|i| (i.wrapping_mul(0x9e37_79b1) >> 24) as u8)
            .collect();
        for (rows, columns) in [(1, 1), (2, 3), (3, 8), (4, 8), (5, 2), (9, 13)] {
            let matrix = Matrix::new(rows, columns, |r, c| bytes[r * 17 + c]);
            let lengths = (0..=300).chain([4096, PASS_BYTES - 1, PASS_BYTES + 65]);
            for len in lengths {
                let shards: Vec<_> = (0..columns).map(|j| &bytes[j * 977 + 1..][..len]).collect();
                let run = |kernel| {
                    // Guard bytes catch any write outside an output.
                    let mut outs = vec![vec![0x5a; len + 3]; rows];
                    let mut slices: Vec<_> = outs.iter_mut().map(|o| &mut o[1..=len]).collect();
                    Product::new(&matrix, kernel).apply(&shards, &mut slices);
                    assert!(
                        outs.iter()
                            .all(|o| o[0] == 0x5a && o[len + 1..] == [0x5a; 2])
                    );
                    outs
                };
                let expected = run(Kernel::Portable);
                for kernel in Kernel::available() {
                    assert!(run(kernel) == expected, "{kernel:?} {rows}x{columns} {len}");
                }
            }
        }
    }
}
