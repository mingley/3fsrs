//! Three-phase chain garbage-collection worker (`gc_worker`) for `3fsrs`.
//!
//! Planned Phase 7 responsibilities (referencing `src/gc_worker` in upstream `vnext`):
//! - per-chain `LISTING` -> `MERGING` -> `EVICTING` scan state machine;
//! - cross-replica access-timestamp merging so recently read blobs are retained;
//! - per-table LRU/TTL eviction rules, reuse-age distributions, and top-K hotspots.

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Per-chain GC cycle phase matching upstream `GcChainState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GcChainPhase {
    /// Waiting for the next scheduled scan cycle.
    Idle,
    /// Phase 1: listing candidate blobs from the chain head target.
    Listing,
    /// Phase 2: merging access timestamps across all serving targets.
    Merging,
    /// Phase 3: evicting expired or LRU blobs according to table rules.
    Evicting,
}

/// Placeholder GC worker handle.
#[derive(Debug)]
pub struct GcWorker;

impl GcWorker {
    /// Starts a GC worker (explicitly unimplemented until Phase 7).
    pub fn start() -> Result<Self> {
        Err(ThreeFsError::unimplemented("threefs_gc::GcWorker::start"))
    }
}

/// Returns subsystem metadata for `threefs-gc`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-gc",
        upstream_path: "src/gc_worker",
        target_phase: "Phase 7",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn start_is_explicitly_unimplemented() {
        let err = GcWorker::start().unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
