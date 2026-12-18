//! Cluster management daemon (`mgmtd`) for `3fsrs`.
//!
//! Planned Phase 3 responsibilities (referencing `src/mgmtd` in upstream `vnext`):
//! - single-primary lease election, renewal, and fencing;
//! - node registration, heartbeats, and timeout detection;
//! - monotonic `RoutingInfo` snapshot generation with cached compressed payloads;
//! - chain tables, target state machines, and `CrEcMappingInfo` registry.

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Placeholder management daemon handle.
#[derive(Debug)]
pub struct MgmtdServer;

impl MgmtdServer {
    /// Starts a management daemon (explicitly unimplemented until Phase 3).
    pub fn start() -> Result<Self> {
        Err(ThreeFsError::unimplemented(
            "threefs_mgmtd::MgmtdServer::start",
        ))
    }
}

/// Returns subsystem metadata for `threefs-mgmtd`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-mgmtd",
        upstream_path: "src/mgmtd",
        target_phase: "Phase 3",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn start_is_explicitly_unimplemented() {
        let err = MgmtdServer::start().unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
