//! Clean-room pure-Rust chunk engine for `3fsrs`.
//!
//! Planned Phase 2 design (referencing `src/storage/chunk_engine` in upstream `vnext`):
//! - 256-slot extent-group allocator using `[u64; 4]` bitsets;
//! - crash-atomic WAL + metadata store (`chunk_id -> ChunkMeta`,
//!   `group_id -> GroupState`, `chunk_pos -> chunk_id`);
//! - `Arc<Chunk>` MVCC read-handle extent lifetime isolation;
//! - CRC32C verification and background group compaction.

use std::path::Path;

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Number of chunk slots managed per extent group bitset (`[u64; 4]`).
pub const CHUNKS_PER_GROUP: usize = 256;

/// Placeholder handle to an opened pure-Rust chunk engine.
#[derive(Debug)]
pub struct ChunkEngine;

impl ChunkEngine {
    /// Opens a chunk engine at `root` (explicitly unimplemented until Phase 2).
    pub fn open(_root: &Path) -> Result<Self> {
        Err(ThreeFsError::unimplemented(
            "threefs_chunk::ChunkEngine::open",
        ))
    }
}

/// Returns subsystem metadata for `threefs-chunk`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-chunk",
        upstream_path: "src/storage/chunk_engine",
        target_phase: "Phase 2",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn open_is_explicitly_unimplemented() {
        let err = ChunkEngine::open(Path::new("/nonexistent")).unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
