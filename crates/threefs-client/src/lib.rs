//! Client surfaces for `3fsrs`.
//!
//! - [`KvCacheClient`]: chunk-direct blob cache for inference.
//! - [`BlobKvClient`]: packed key-value store with last-write-wins updates.
//! - [`fs`]: striped file contents. The namespace is not implemented yet.
//! - FUSE and USRBIO: not implemented yet.
//!
//! The chunk-direct clients run on any [`ChunkStore`].

pub mod blobkv;
mod codec;
pub mod fs;
pub mod kvcache;
mod placement;
mod stamp;
mod store;

pub use blobkv::{BlobKvClient, BlobKvConfig};
pub use codec::{Attrs, MAX_ATTRS};
pub use kvcache::{KvCacheClient, KvCacheConfig};
pub use placement::{MAX_WIDTH, Placement, Spread};
pub use stamp::{Stamp, WallClock, system_clock};
pub use store::{ChunkStore, Decision, Expect, FileStore, MemoryStore, Versioned};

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

/// Returns subsystem metadata for `threefs-client`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-client",
        upstream_path: "src/client/{fs,kvcache,blob_kv,meta,mgmtd,storage}, src/fuse",
        target_phase: "Phases 6 & 8",
        state: ImplementationState::Partial,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn filesystem_client_is_explicitly_unimplemented() {
        assert_eq!(
            FsClient::connect("dev").unwrap_err().code(),
            StatusCode::Unimplemented
        );
    }
}
