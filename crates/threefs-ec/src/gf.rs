//! Arithmetic in GF(2^8) modulo x^8 + x^4 + x^3 + x^2 + 1 (0x11d), the field
//! most Reed-Solomon storage codes use. Addition is XOR.

const POLYNOMIAL: u16 = 0x11d;

const fn slow_mul(a: u8, b: u8) -> u8 {
    let (mut a, mut b, mut product) = (a as u16, b, 0);
    while b != 0 {
        if b & 1 != 0 {
            product ^= a;
        }
        a <<= 1;
        if a & 0x100 != 0 {
            a ^= POLYNOMIAL;
        }
        b >>= 1;
    }
    product as u8
}

/// MUL[a][b] = a * b. Built once at compile time.
pub static MUL: [[u8; 256]; 256] = {
    let mut table = [[0; 256]; 256];
    let mut a = 0;
    while a < 256 {
        let mut b = a;
        while b < 256 {
            let product = slow_mul(a as u8, b as u8);
            table[a][b] = product;
            table[b][a] = product;
            b += 1;
        }
        a += 1;
    }
    table
};

pub fn mul(a: u8, b: u8) -> u8 {
    MUL[usize::from(a)][usize::from(b)]
}

/// The multiplicative inverse. Zero has none.
pub fn inverse(a: u8) -> Option<u8> {
    let row = &MUL[usize::from(a)];
    (0..=255).find(|&b| row[usize::from(b)] == 1)
}

/// Row-major matrix over the field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matrix {
    pub columns: usize,
    pub cells: Vec<u8>,
}

impl Matrix {
    pub fn new(rows: usize, columns: usize, cell: impl Fn(usize, usize) -> u8) -> Self {
        let cells = (0..rows)
            .flat_map(|r| (0..columns).map(move |c| (r, c)))
            .map(|(r, c)| cell(r, c))
            .collect();
        Self { columns, cells }
    }

    pub fn row(&self, r: usize) -> &[u8] {
        &self.cells[r * self.columns..][..self.columns]
    }

    pub fn times(&self, right: &Self) -> Self {
        assert_eq!(self.columns, right.cells.len() / right.columns);
        let rows = self.cells.len() / self.columns;
        Self::new(rows, right.columns, |r, c| {
            self.row(r)
                .iter()
                .enumerate()
                .fold(0, |sum, (i, &a)| sum ^ mul(a, right.row(i)[c]))
        })
    }

    /// Gauss-Jordan elimination. None if the square matrix is singular.
    pub fn inverted(mut self) -> Option<Self> {
        let n = self.columns;
        assert_eq!(self.cells.len(), n * n);
        let mut out = Self::new(n, n, |r, c| u8::from(r == c));
        for pivot in 0..n {
            let from = (pivot..n).find(|&r| self.row(r)[pivot] != 0)?;
            let scale = inverse(self.row(from)[pivot])?;
            for m in [&mut self, &mut out] {
                for c in 0..n {
                    m.cells.swap(pivot * n + c, from * n + c);
                    m.cells[pivot * n + c] = mul(m.cells[pivot * n + c], scale);
                }
            }
            for r in (0..n).filter(|&r| r != pivot) {
                let factor = self.row(r)[pivot];
                if factor == 0 {
                    continue;
                }
                for m in [&mut self, &mut out] {
                    for c in 0..n {
                        let term = mul(factor, m.cells[pivot * n + c]);
                        m.cells[r * n + c] ^= term;
                    }
                }
            }
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_has_inverses_and_a_generator_of_full_order() {
        assert_eq!(inverse(0), None);
        for a in 1..=255 {
            assert_eq!(mul(a, inverse(a).unwrap()), 1);
            assert_eq!((mul(a, 0), mul(a, 1)), (0, a));
        }
        // 2 generates every nonzero element, so the modulus is primitive.
        let (mut x, mut order) = (2, 1);
        while x != 1 {
            x = mul(x, 2);
            order += 1;
        }
        assert_eq!(order, 255);
        // Known product in this field, which differs from the AES field.
        assert_eq!(mul(0x80, 2), 0x1d);
    }

    #[test]
    fn inversion_needs_pivoting_and_rejects_singular_matrices() {
        let swap = Matrix {
            columns: 2,
            cells: vec![0, 1, 7, 3],
        };
        let identity = Matrix::new(2, 2, |r, c| u8::from(r == c));
        assert_eq!(swap.times(&swap.clone().inverted().unwrap()), identity);
        let singular = Matrix {
            columns: 2,
            cells: vec![3, 5, 3, 5],
        };
        assert_eq!(singular.inverted(), None);
    }
}
