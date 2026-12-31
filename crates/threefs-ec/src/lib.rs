//! Pure-Rust Reed-Solomon erasure coding and background CR-to-EC worker for `3fsrs`.
//!
//! Phase 7 responsibilities (referencing `src/erasure_coding` and
//! `src/ec_worker` in upstream `vnext`):
//! - Reed-Solomon (`k` data + `m` parity fragments over GF(2^8), Cauchy and
//!   Vandermonde matrices) with scalar reference and differential-tested SIMD;
//! - background CR-to-EC conversion driven by `CrEcMappingInfo`;
//! - fragment resync coordination on target failure.

mod chains;
mod codec;
mod gf;
mod join;
mod kernel;
mod remote;
mod replicated;
pub mod routing;
mod schedule;
mod store;
mod stripe;
mod worker;

pub use chains::{Chains, Change, Row, RowState, State, Versioned};
pub use codec::{Recovery, ReedSolomon};
pub use kernel::Kernel;
pub use remote::{Directory, RemoteChains};
pub use replicated::ChainSet;
pub use schedule::{Plan, Ran, Schedule, Scheduled};
pub use store::{EcStore, Sealed, Value};
pub use stripe::{Descriptor, Layout, Nonce, Placed, StripeName};
pub use worker::{Config, EcWorker, Group, Report};

use threefs_core::{ImplementationState, SubsystemInfo};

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
