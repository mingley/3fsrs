//! Clean-room Rust-native binary RPC framing and service contracts for `3fsrs`.
//!
//! Phase 1 will define the length-prefixed wire envelope, payload compression /
//! pre-serialized `RawPayload` splicing, and versioned RPC schemas for `mgmtd`,
//! `storage`, `meta`, `ec_worker`, and `gc_worker`.

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Protocol magic and version placeholder for the Rust-native RPC framing.
pub const PROTOCOL_MAJOR_VERSION: u8 = 0;

/// Logical RPC service identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ServiceId {
    /// Cluster management daemon (`threefs-mgmtd`).
    Mgmtd = 1,
    /// Stateless POSIX metadata service (`threefs-meta`).
    Meta = 2,
    /// CRAQ storage server (`threefs-storage`).
    Storage = 3,
    /// Background erasure-coding worker (`threefs-ec`).
    EcWorker = 4,
    /// Background chain GC worker (`threefs-gc`).
    GcWorker = 5,
}

/// Placeholder encoder entrypoint; fails explicitly until Phase 1.
pub fn encode_frame(_service: ServiceId, _method_id: u16, _payload: &[u8]) -> Result<Vec<u8>> {
    Err(ThreeFsError::unimplemented("threefs_proto::encode_frame"))
}

/// Returns subsystem metadata for `threefs-proto`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-proto",
        upstream_path: "src/common/serde, src/fbs/*",
        target_phase: "Phase 1",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn encode_frame_is_explicitly_unimplemented() {
        let err = encode_frame(ServiceId::Storage, 1, &[]).unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
