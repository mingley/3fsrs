//! Unified client surfaces for `3fsrs`:
//! - Native async POSIX filesystem client (Phase 6);
//! - Chunk-direct KVCache client SDK for inference (Phase 8);
//! - BlobKV packed value/key client with LWW & compaction (Phase 8);
//! - Linux FUSE daemon and USRBIO shared-memory ring-buffer interface (Phase 8).

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Placeholder native filesystem client handle.
#[derive(Debug)]
pub struct FsClient;

impl FsClient {
    /// Connects to a `3fsrs` cluster (explicitly unimplemented until Phase 6).
    pub fn connect(_cluster_id: &str) -> Result<Self> {
        Err(ThreeFsError::unimplemented(
            "threefs_client::FsClient::connect",
        ))
    }
}

/// Placeholder chunk-direct KVCache client handle.
#[derive(Debug)]
pub struct KvCacheClient;

impl KvCacheClient {
    /// Opens a KVCache client (explicitly unimplemented until Phase 8).
    pub fn connect(_cluster_id: &str) -> Result<Self> {
        Err(ThreeFsError::unimplemented(
            "threefs_client::KvCacheClient::connect",
        ))
    }
}

/// Placeholder BlobKV client handle.
#[derive(Debug)]
pub struct BlobKvClient;

impl BlobKvClient {
    /// Opens a BlobKV client (explicitly unimplemented until Phase 8).
    pub fn connect(_cluster_id: &str) -> Result<Self> {
        Err(ThreeFsError::unimplemented(
            "threefs_client::BlobKvClient::connect",
        ))
    }
}

/// Returns subsystem metadata for `threefs-client`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-client",
        upstream_path: "src/client/{fs,kvcache,blob_kv,meta,mgmtd,storage}, src/fuse",
        target_phase: "Phases 6 & 8",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn clients_are_explicitly_unimplemented() {
        assert_eq!(
            FsClient::connect("dev").unwrap_err().code(),
            StatusCode::Unimplemented
        );
        assert_eq!(
            KvCacheClient::connect("dev").unwrap_err().code(),
            StatusCode::Unimplemented
        );
        assert_eq!(
            BlobKvClient::connect("dev").unwrap_err().code(),
            StatusCode::Unimplemented
        );
    }
}
