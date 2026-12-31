//! Every loss a code promises to survive, for both matrix families.

use bytes::Bytes;
use threefs_core::StatusCode;
use threefs_ec::{EncodingArgs, Kernel, MatrixKind, ReedSolomon};

fn code(matrix: MatrixKind, k: u32, m: u32) -> ReedSolomon {
    ReedSolomon::new(EncodingArgs {
        matrix,
        data_fragments: k,
        parity_fragments: m,
    })
    .unwrap()
}

fn sample(len: usize) -> Bytes {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn rebuild(code: &ReedSolomon, fragments: &[Bytes], missing: &[usize], from: usize) {
    let present: Vec<_> = (0..fragments.len())
        .filter(|i| !missing.contains(i))
        .collect();
    let recovery = code.recovery(&present, missing).unwrap();
    let sources: Vec<_> = recovery
        .sources()
        .iter()
        .map(|&i| &fragments[i][from..])
        .collect();
    let mut outs = vec![vec![0xee; fragments[0].len() - from]; missing.len()];
    let mut slices: Vec<_> = outs.iter_mut().map(Vec::as_mut_slice).collect();
    recovery.apply(&sources, &mut slices).unwrap();
    for (out, &index) in outs.iter().zip(missing) {
        assert_eq!(out, &fragments[index][from..], "fragment {index}");
    }
}

#[test]
fn every_combination_of_up_to_m_losses_is_recovered_exactly() {
    for matrix in [MatrixKind::Cauchy, MatrixKind::Vandermonde] {
        for (k, m) in [(1, 1), (1, 3), (2, 2), (4, 2), (6, 3), (8, 4), (12, 4)] {
            let code = code(matrix, k, m);
            let total = (k + m) as usize;
            for len in [1, 9, 64 * k as usize, 64 * k as usize + 1] {
                let value = sample(len);
                let fragments = code.split(&value).unwrap();
                assert_eq!(fragments.len(), total);
                let joined = fragments[..k as usize].concat();
                assert_eq!(joined[..len], value);
                assert!(joined[len..].iter().all(|&b| b == 0));
                for lost in 0_u32..1 << total {
                    if lost.count_ones() <= m {
                        let missing: Vec<_> = (0..total).filter(|i| lost >> i & 1 == 1).collect();
                        rebuild(&code, &fragments, &missing, 0);
                    }
                }
            }
        }
    }
}

#[test]
fn widest_codes_recover_from_worst_case_losses() {
    for matrix in [MatrixKind::Cauchy, MatrixKind::Vandermonde] {
        for (k, m) in [(200, 56), (255, 1), (1, 255), (128, 128)] {
            let code = code(matrix, k, m);
            let fragments = code.split(&sample(k as usize * 33)).unwrap();
            let (k, m) = (k as usize, m as usize);
            let first: Vec<_> = (0..m).collect();
            let last: Vec<_> = (k..k + m).collect();
            for missing in [first, last] {
                rebuild(&code, &fragments, &missing, 0);
            }
        }
    }
}

#[test]
fn a_byte_range_is_recovered_from_the_same_range_of_the_survivors() {
    let code = code(MatrixKind::Cauchy, 6, 2);
    let fragments = code.split(&sample(6 * 5000)).unwrap();
    for from in [0, 1, 63, 4097, 4999] {
        rebuild(&code, &fragments, &[1, 6], from);
    }
}

#[test]
fn every_kernel_produces_identical_fragments() {
    let args = EncodingArgs {
        matrix: MatrixKind::Cauchy,
        data_fragments: 8,
        parity_fragments: 5,
    };
    let value = sample(1_000_003);
    let expected = ReedSolomon::with_kernel(args, Kernel::Portable)
        .unwrap()
        .split(&value)
        .unwrap();
    for kernel in Kernel::available() {
        let code = ReedSolomon::with_kernel(args, kernel).unwrap();
        assert!(code.split(&value).unwrap() == expected, "{kernel:?}");
    }
}

#[test]
fn unusable_codes_and_fragments_are_rejected() {
    for (k, m) in [(0, 1), (1, 0), (200, 57), (u32::MAX, 2)] {
        let args = EncodingArgs {
            matrix: MatrixKind::Cauchy,
            data_fragments: k,
            parity_fragments: m,
        };
        let error = ReedSolomon::new(args).unwrap_err();
        assert_eq!(error.code(), StatusCode::InvalidArgument);
    }
    let code = code(MatrixKind::Cauchy, 3, 2);
    assert!(code.split(&Bytes::new()).is_err());
    let lost = code.recovery(&[0, 4], &[1, 2, 3]).unwrap_err();
    assert_eq!(lost.code(), StatusCode::Unavailable);
    for (present, missing) in [
        (&[0, 1, 1][..], &[2][..]),
        (&[0, 1, 2], &[2]),
        (&[0, 1, 5], &[2]),
        (&[0, 1, 3], &[2, 2]),
    ] {
        let error = code.recovery(present, missing).unwrap_err();
        assert_eq!(error.code(), StatusCode::InvalidArgument);
    }
    let (short, long) = ([0; 4], [0; 5]);
    let mut out = [0; 5];
    let recovery = code.recovery(&[0, 1, 3], &[2]).unwrap();
    let uneven = recovery.apply(&[&short, &long, &long], &mut [&mut out]);
    assert_eq!(uneven.unwrap_err().code(), StatusCode::InvalidArgument);
}
