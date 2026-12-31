//! ISA-L through its own CPU dispatch, on the workload of `rs_bench`.

use std::ffi::c_int;
use std::hint::black_box;

#[path = "../../../crates/threefs-ec/examples/support/rate.rs"]
mod rate;
use rate::{HEADER, SHAPES, SIZES, measure, sample};

unsafe extern "C" {
    fn gf_gen_cauchy1_matrix(a: *mut u8, m: c_int, k: c_int);
    fn gf_invert_matrix(input: *mut u8, output: *mut u8, n: c_int) -> c_int;
    fn ec_init_tables(k: c_int, rows: c_int, a: *const u8, tables: *mut u8);
    fn ec_encode_data(
        len: c_int,
        k: c_int,
        rows: c_int,
        tables: *const u8,
        data: *const *const u8,
        coding: *const *mut u8,
    );
}

fn tables(k: usize, rows: &[u8]) -> Vec<u8> {
    let mut out = vec![0; rows.len() * 32];
    // SAFETY: `rows` holds whole rows of k bytes. ISA-L writes 32 bytes each.
    unsafe {
        ec_init_tables(
            k as c_int,
            (rows.len() / k) as c_int,
            rows.as_ptr(),
            out.as_mut_ptr(),
        );
    }
    out
}

fn code(size: usize, k: usize, tables: &[u8], data: &[*const u8], outs: &[*mut u8]) {
    assert_eq!((data.len(), outs.len() * k * 32), (k, tables.len()));
    // SAFETY: Callers pass pointers to `size` live bytes, disjoint for outputs.
    unsafe {
        ec_encode_data(
            size as c_int,
            k as c_int,
            outs.len() as c_int,
            tables.as_ptr(),
            data.as_ptr(),
            outs.as_ptr(),
        );
    }
}

fn main() {
    println!("{HEADER}");
    for (k, m) in SHAPES {
        let mut matrix = vec![0; (k + m) * k];
        // SAFETY: The buffer holds k + m rows of k bytes.
        unsafe { gf_gen_cauchy1_matrix(matrix.as_mut_ptr(), (k + m) as c_int, k as c_int) };
        let encode = tables(k, &matrix[k * k..]);
        // Rows 1..=k survive. Row 0 of the inverse rebuilds fragment 0.
        let mut survivors = matrix[k..(k + 1) * k].to_vec();
        let mut inverse = vec![0; k * k];
        // SAFETY: Both buffers hold k by k bytes.
        let singular =
            unsafe { gf_invert_matrix(survivors.as_mut_ptr(), inverse.as_mut_ptr(), k as c_int) };
        assert_eq!(singular, 0);
        let recover = tables(k, &inverse[..k]);
        for size in SIZES {
            let data = sample(k, size);
            let shards: Vec<_> = data.iter().map(|d| d.as_ptr()).collect();
            let mut parity = vec![vec![0_u8; size]; m];
            let outs: Vec<_> = parity.iter_mut().map(|p| p.as_mut_ptr()).collect();
            measure("isal", "encode", k, m, size, || {
                code(size, k, &encode, black_box(&shards), black_box(&outs));
            });
            let mut sources = shards[1..].to_vec();
            sources.push(outs[0].cast_const());
            let mut out = vec![0; size];
            let target = [out.as_mut_ptr()];
            measure("isal", "recover1", k, m, size, || {
                code(size, k, &recover, black_box(&sources), black_box(&target));
            });
            assert_eq!(out, data[0]);
        }
    }
}
