//! Systematic Reed-Solomon coding: `k` data fragments are stored as they are,
//! and any `k` of the `k + m` fragments recover the rest.

use bytes::Bytes;
use threefs_core::{Result, StatusCode, ThreeFsError};

use crate::gf::{self, Matrix};
use crate::kernel::{Kernel, Product};
use crate::{EncodingArgs, MatrixKind};

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

/// The rows below the identity. Any `k` rows of the full matrix are
/// independent for both families.
fn parity_matrix(kind: MatrixKind, k: usize, m: usize) -> Result<Matrix> {
    match kind {
        // 1 / (x_i + y_j) with x in k..k+m and y in 0..k, all distinct.
        MatrixKind::Cauchy => Ok(Matrix::new(m, k, |i, j| {
            gf::inverse((k + i) as u8 ^ j as u8).unwrap_or(0)
        })),
        // Rows of powers of distinct points, times the inverse of the top
        // square. Appending raw power rows to an identity would not do: some
        // of its square submatrices are singular.
        MatrixKind::Vandermonde => {
            let powers = |first: usize, rows| {
                Matrix::new(rows, k, |r, c| {
                    (0..c).fold(1, |power, _| gf::mul(power, (first + r) as u8))
                })
            };
            let top = powers(0, k)
                .inverted()
                .ok_or_else(|| ThreeFsError::new(StatusCode::Internal, "singular code matrix"))?;
            Ok(powers(k, m).times(&top))
        }
    }
}

/// A code with its tables prepared. Cheap to use, so build it once per layout.
#[derive(Debug, Clone)]
pub struct ReedSolomon {
    args: EncodingArgs,
    kernel: Kernel,
    parity: Matrix,
    encode: Product,
}

impl ReedSolomon {
    /// Requires at least one data and one parity fragment, at most 256 in all.
    pub fn new(args: EncodingArgs) -> Result<Self> {
        Self::with_kernel(args, Kernel::detect())
    }

    /// Select an instruction set, for tests and measurements. Falls back to
    /// portable code if this CPU lacks it.
    pub fn with_kernel(args: EncodingArgs, kernel: Kernel) -> Result<Self> {
        let (k, m) = (args.data_fragments, args.parity_fragments);
        if k == 0 || m == 0 || k.checked_add(m).is_none_or(|total| total > 256) {
            return Err(invalid("expected k > 0, m > 0 and k + m <= 256"));
        }
        let parity = parity_matrix(args.matrix, k as usize, m as usize)?;
        Ok(Self {
            args,
            kernel,
            encode: Product::new(&parity, kernel),
            parity,
        })
    }

    #[must_use]
    pub fn args(&self) -> EncodingArgs {
        self.args
    }

    #[must_use]
    pub fn data_fragments(&self) -> usize {
        self.parity.columns
    }

    #[must_use]
    pub fn total_fragments(&self) -> usize {
        self.parity.columns + self.encode.rows()
    }

    /// Bytes in each fragment of a value of `len` bytes.
    #[must_use]
    pub fn fragment_len(&self, len: usize) -> usize {
        len.div_ceil(self.data_fragments())
    }

    /// Compute every parity fragment. All fragments have one length.
    pub fn encode(&self, data: &[&[u8]], parity: &mut [&mut [u8]]) -> Result<()> {
        if data.len() != self.data_fragments() || parity.len() != self.encode.rows() {
            return Err(invalid("wrong number of fragments"));
        }
        same_length(data, parity)?;
        self.encode.apply(data, parity);
        Ok(())
    }

    /// Split a value and add parity. Full data fragments share the input's
    /// memory. A short tail is copied and zero-filled, so the caller must keep
    /// the value's length.
    pub fn split(&self, value: &Bytes) -> Result<Vec<Bytes>> {
        let size = self.fragment_len(value.len());
        if size == 0 {
            return Err(invalid("cannot encode an empty value"));
        }
        let mut fragments: Vec<_> = (0..self.data_fragments())
            .map(|i| {
                let start = value.len().min(i * size);
                let end = value.len().min(start + size);
                if end - start == size {
                    return value.slice(start..end);
                }
                let mut tail = value[start..end].to_vec();
                tail.resize(size, 0);
                tail.into()
            })
            .collect();
        let mut parity = vec![0; size * self.encode.rows()];
        let data: Vec<&[u8]> = fragments.iter().map(AsRef::as_ref).collect();
        self.encode
            .apply(&data, &mut parity.chunks_mut(size).collect::<Vec<_>>());
        let parity = Bytes::from(parity);
        fragments.extend((0..self.encode.rows()).map(|i| parity.slice(i * size..(i + 1) * size)));
        Ok(fragments)
    }

    /// Prepare to rebuild `missing` fragments from the first `k` of `present`.
    /// The result applies to any equal byte range of the fragments, so a
    /// degraded read need not fetch whole fragments.
    pub fn recovery(&self, present: &[usize], missing: &[usize]) -> Result<Recovery> {
        let (k, total) = (self.data_fragments(), self.total_fragments());
        let mut seen = [false; 256];
        for &index in present.iter().chain(missing) {
            if index >= total || std::mem::replace(&mut seen[index], true) {
                return Err(invalid("fragment index repeated or out of range"));
            }
        }
        let sources = present.get(..k).ok_or_else(|| {
            ThreeFsError::new(
                StatusCode::Unavailable,
                "too few fragments survive to recover the value",
            )
        })?;
        let row = |index: usize, c: usize| match index.checked_sub(k) {
            Some(parity) => self.parity.row(parity)[c],
            None => u8::from(index == c),
        };
        let decode = Matrix::new(k, k, |r, c| row(sources[r], c))
            .inverted()
            .ok_or_else(|| ThreeFsError::new(StatusCode::Internal, "singular code matrix"))?;
        let wanted = Matrix::new(missing.len(), k, |r, c| row(missing[r], c));
        Ok(Recovery {
            sources: sources.to_vec(),
            product: Product::new(&wanted.times(&decode), self.kernel),
        })
    }
}

/// Rebuilds one set of missing fragments from one set of survivors.
#[derive(Debug, Clone)]
pub struct Recovery {
    sources: Vec<usize>,
    product: Product,
}

impl Recovery {
    /// Fragment indices to pass to [`Self::apply`], in order.
    #[must_use]
    pub fn sources(&self) -> &[usize] {
        &self.sources
    }

    pub fn apply(&self, sources: &[&[u8]], missing: &mut [&mut [u8]]) -> Result<()> {
        if sources.len() != self.sources.len() || missing.len() != self.product.rows() {
            return Err(invalid("wrong number of fragments"));
        }
        same_length(sources, missing)?;
        self.product.apply(sources, missing);
        Ok(())
    }
}

fn same_length(inputs: &[&[u8]], outputs: &[&mut [u8]]) -> Result<()> {
    let len = inputs[0].len();
    if inputs.iter().any(|input| input.len() != len)
        || outputs.iter().any(|output| output.len() != len)
    {
        return Err(invalid("fragments differ in length"));
    }
    Ok(())
}
