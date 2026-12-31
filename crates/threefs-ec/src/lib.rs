//! Pure-Rust Reed-Solomon erasure coding and background CR-to-EC worker for `3fsrs`.
//!
//! Phase 7 responsibilities (referencing `src/erasure_coding` and
//! `src/ec_worker` in upstream `vnext`):
//! - Reed-Solomon (`k` data + `m` parity fragments over GF(2^8), Cauchy and
//!   Vandermonde matrices) with scalar reference and differential-tested SIMD;
//! - background CR-to-EC conversion driven by `CrEcMappingInfo`;
//! - fragment resync coordination on target failure.

mod codec;
mod gf;
mod kernel;

pub use codec::{Recovery, ReedSolomon};
pub use kernel::Kernel;

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Supported Reed-Solomon matrix families matching upstream `vnext`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MatrixKind {
    /// Cauchy matrix over GF(2^8).
    Cauchy,
    /// Vandermonde matrix over GF(2^8).
    Vandermonde,
}

/// Erasure-coding parameters `(k, m)` over GF(2^8).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EncodingArgs {
    /// Matrix family.
    pub matrix: MatrixKind,
    /// Number of data fragments (`k`).
    pub data_fragments: u32,
    /// Number of parity fragments (`m`).
    pub parity_fragments: u32,
}

/// Placeholder erasure-coding worker handle.
#[derive(Debug)]
pub struct EcWorker;

impl EcWorker {
    /// Starts an EC worker (explicitly unimplemented until Phase 7).
    pub fn start() -> Result<Self> {
        Err(ThreeFsError::unimplemented("threefs_ec::EcWorker::start"))
    }
}

/// Returns subsystem metadata for `threefs-ec`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-ec",
        upstream_path: "src/erasure_coding, src/ec_worker",
        target_phase: "Phase 7",
        state: ImplementationState::Partial,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn start_is_explicitly_unimplemented() {
        let err = EcWorker::start().unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
