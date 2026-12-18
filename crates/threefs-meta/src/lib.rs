//! Stateless POSIX metadata service backed by `TransactionalKv` for `3fsrs`.
//!
//! Planned Phase 5 responsibilities (referencing `src/meta`, `src/fdb`, and
//! `src/meta_cache_directory` in upstream `vnext`):
//! - transactional KV trait (in-memory MVCC, local durable store, optional FDB);
//! - POSIX inodes, dentries, atomic rename, hardlinks, symlinks, ACLs, `iflags`;
//! - striping (`ChainRange`, `ChainList`, `ProgressiveStripeLayout`);
//! - `FileSession` tracking, `LazyEof`, directory GC, and meta cache directory.

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Placeholder metadata daemon handle.
#[derive(Debug)]
pub struct MetaServer;

impl MetaServer {
    /// Starts a stateless metadata daemon (explicitly unimplemented until Phase 5).
    pub fn start() -> Result<Self> {
        Err(ThreeFsError::unimplemented(
            "threefs_meta::MetaServer::start",
        ))
    }
}

/// Returns subsystem metadata for `threefs-meta`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-meta",
        upstream_path: "src/meta, src/fdb, src/kv, src/meta_cache_directory",
        target_phase: "Phase 5",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn start_is_explicitly_unimplemented() {
        let err = MetaServer::start().unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
