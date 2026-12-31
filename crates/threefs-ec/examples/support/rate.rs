//! One timing loop and one workload, shared by `rs_bench` and `bench/isal`.

use std::time::Instant;

pub const HEADER: &str = "kernel,op,k,m,fragment_B,median_MB_s,min_MB_s,max_MB_s";
pub const SHAPES: [(usize, usize); 3] = [(4, 2), (8, 3), (12, 4)];
pub const SIZES: [usize; 4] = [4096, 64 << 10, 128 << 10, 1 << 20];
const RUNS: usize = 5;

pub fn sample(k: usize, size: usize) -> Vec<Vec<u8>> {
    (0..k)
        .map(|i| (0..size).map(|b| (b * 31 + i * 7) as u8).collect())
        .collect()
}

pub fn measure(name: &str, op: &str, k: usize, m: usize, size: usize, mut work: impl FnMut()) {
    let calls = ((64 << 20) / (k * size)).max(4);
    for _ in 0..calls / 4 {
        work();
    }
    let mut rates: Vec<_> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            for _ in 0..calls {
                work();
            }
            (calls * k * size) as f64 / start.elapsed().as_secs_f64() / 1e6
        })
        .collect();
    rates.sort_by(f64::total_cmp);
    println!(
        "{name},{op},{k},{m},{size},{:.0},{:.0},{:.0}",
        rates[RUNS / 2],
        rates[0],
        rates[RUNS - 1]
    );
}
