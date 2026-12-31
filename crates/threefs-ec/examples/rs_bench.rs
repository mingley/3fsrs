//! cargo run --release --locked -p threefs-ec --example rs_bench
//! Single-threaded Reed-Solomon over warm buffers, for every kernel this CPU
//! runs. Prints CSV with MB/s of data (k fragments), the unit `bench/isal`
//! uses for the C library that DeepSeek 3FS calls.

use std::hint::black_box;

use threefs_ec::{EncodingArgs, Kernel, MatrixKind, ReedSolomon};

#[path = "support/rate.rs"]
mod rate;
use rate::{HEADER, SHAPES, SIZES, measure, sample};

fn main() {
    println!("{HEADER}");
    for (k, m) in SHAPES {
        for size in SIZES {
            for kernel in Kernel::available() {
                let name = format!("{kernel:?}");
                let args = EncodingArgs {
                    matrix: MatrixKind::Cauchy,
                    data_fragments: k as u32,
                    parity_fragments: m as u32,
                };
                let code = ReedSolomon::with_kernel(args, kernel).unwrap();
                let data = sample(k, size);
                let shards: Vec<&[u8]> = data.iter().map(Vec::as_slice).collect();
                let mut parity = vec![vec![0; size]; m];
                measure(&name, "encode", k, m, size, || {
                    let mut outs: Vec<_> = parity.iter_mut().map(Vec::as_mut_slice).collect();
                    code.encode(black_box(&shards), &mut outs).unwrap();
                    black_box(&mut outs);
                });
                // One lost data fragment, the common degraded read.
                let present: Vec<_> = (1..k + m).collect();
                let recovery = code.recovery(&present, &[0]).unwrap();
                let survivors = data[1..].iter().chain(&parity[..1]);
                let sources: Vec<&[u8]> = survivors.map(Vec::as_slice).collect();
                let mut out = vec![0; size];
                measure(&name, "recover1", k, m, size, || {
                    let sources = black_box(&sources);
                    recovery.apply(sources, &mut [&mut out]).unwrap();
                    black_box(&mut out);
                });
                assert_eq!(out, data[0]);
            }
        }
    }
}
