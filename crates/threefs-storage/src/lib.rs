//! Storage server and CRAQ chain replication engine for `3fsrs`.
//!
//! Planned Phase 4 responsibilities (referencing `src/storage` in upstream `vnext`):
//! - linearizable head -> middle -> tail chain replication fenced by `ChainVersion`;
//! - apportioned reads from any `Serving` target with dirty-chunk tail resolution;
//! - request deduplication by `(ClientId, ChannelId, ChannelSeqNum)`;
//! - `ResyncWorker`, `VerifyWorker`, `HotChunkCache`, and `UserQosFairQueue`.

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Placeholder storage daemon handle.
#[derive(Debug)]
pub struct StorageServer;

impl StorageServer {
    /// Starts a storage daemon (explicitly unimplemented until Phase 4).
    pub fn start() -> Result<Self> {
        Err(ThreeFsError::unimplemented(
            "threefs_storage::StorageServer::start",
        ))
    }
}

/// Returns subsystem metadata for `threefs-storage`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-storage",
        upstream_path: "src/storage/{service,update,sync,aio,store,worker}",
        target_phase: "Phase 4",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn start_is_explicitly_unimplemented() {
        let err = StorageServer::start().unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
