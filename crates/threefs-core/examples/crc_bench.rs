//! cargo run --release --locked -p threefs-core --example crc_bench
//! Single-threaded, warm-buffer CRC32C. Each call checks the same slice,
//! starting fresh or continuing from a fixed prefix. The prefix is untimed
//! and excluded from total_B. Each offset has identical payload bytes and
//! ends at the allocation boundary. Offsets are relative to the allocation.

use std::hint::black_box;
use std::time::Instant;

use threefs_core::{crc32c, crc32c_extend};

// Bit-at-a-time Castagnoli in normal polynomial order, independent of the
// library's tables, intrinsics and incremental checksum implementation.
fn reference(previous: u32, bytes: &[u8]) -> u32 {
    let mut state = !previous.reverse_bits();
    for &byte in bytes {
        for bit in 0..8 {
            let feedback = (state >> 31) ^ ((u32::from(byte) >> bit) & 1);
            state <<= 1;
            if feedback != 0 {
                state ^= 0x1edc_6f41;
            }
        }
    }
    !state.reverse_bits()
}

fn measure(api: &str, input: &[u8], offset: usize, previous: u32, checksum: impl Fn(&[u8]) -> u32) {
    let len = input.len();
    let expected = reference(previous, input);
    assert_eq!(checksum(input), expected, "{api} len={len} offset={offset}");

    let calls = (4 * 1024 * 1024 / len).min(131_072);
    let warmup = calls / 4;
    let total = calls * len;
    let repeat = |count: usize| {
        let mut sum = 0_u64;
        for _ in 0..count {
            sum += u64::from(black_box(checksum(black_box(input))));
        }
        black_box(sum)
    };
    assert_eq!(repeat(warmup), u64::from(expected) * warmup as u64);
    for run in 1..=5 {
        let start = Instant::now();
        let sum = repeat(calls);
        let wall_ns = start.elapsed().as_nanos();
        assert_eq!(sum, u64::from(expected) * calls as u64);
        println!(
            "{run},{api},{len},{offset},{warmup},{calls},{total},{wall_ns},{previous:#010x},{expected:#010x}"
        );
    }
}

fn main() {
    assert_eq!(reference(0, b"123456789"), 0xe306_9283);
    let previous = reference(0, b"3fsrs");
    println!("run,api,input_B,offset_B,warmup_calls,calls,total_B,wall_ns,previous_crc,crc32c");
    // Short chunk key, WAL record header, RPC header, range and large values.
    for len in [
        4,
        15,
        16,
        32,
        60,
        64,
        256,
        4096,
        128 << 10,
        512 << 10,
        1 << 20,
    ] {
        for offset in [0, 3] {
            let mut buffer = vec![0; offset + len].into_boxed_slice();
            let mut seed = 0x9b1f_23d7_u32;
            for byte in &mut buffer[offset..] {
                seed ^= seed << 13;
                seed ^= seed >> 17;
                seed ^= seed << 5;
                *byte = seed as u8;
            }
            let input = &buffer[offset..];
            measure("crc32c", input, offset, 0, crc32c);
            measure("crc32c_extend", input, offset, previous, |data| {
                crc32c_extend(black_box(previous), data)
            });
        }
    }
}
