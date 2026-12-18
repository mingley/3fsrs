//! Core identifiers, status taxonomy, and shared primitives for `3fsrs`.
//!
//! This crate intentionally has zero internal crate dependencies so every other
//! workspace crate can depend on a single set of strongly typed IDs and errors.

use std::fmt;

/// Pinned upstream `deepseek-ai/3FS` branch used as the architectural reference.
pub const UPSTREAM_BRANCH: &str = "vnext";

/// Pinned upstream `deepseek-ai/3FS` commit SHA (mirrors `upstream/3fs.lock.json`).
pub const UPSTREAM_COMMIT: &str = "690c46a99e692b3ed167db959214253db160feb0";

macro_rules! strong_id {
    ($(#[$meta:meta])* $name:ident($inner:ty)) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        pub struct $name(pub $inner);

        impl $name {
            /// Returns the raw integer value.
            #[must_use]
            pub const fn get(self) -> $inner {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({})", stringify!($name), self.0)
            }
        }
    };
}

strong_id!(
    /// Unique identifier for a cluster node (`mgmtd`, `storage`, `meta`, worker, or client).
    NodeId(u32)
);
strong_id!(
    /// Unique identifier for a storage target (one disk/engine partition in a chain).
    TargetId(u64)
);
strong_id!(
    /// Unique identifier for a CRAQ replication chain or erasure-coded chain.
    ChainId(u32)
);
strong_id!(
    /// Monotonic version of a chain's target membership and state.
    ChainVersion(u32)
);
strong_id!(
    /// Identifier of a chain table grouping chains for striping or KVCache/BlobKV tables.
    ChainTableId(u32)
);
strong_id!(
    /// Monotonic version of a chain table definition.
    ChainTableVersion(u32)
);
strong_id!(
    /// Monotonic version of cluster-wide `RoutingInfo` published by `mgmtd`.
    RoutingInfoVersion(u64)
);
strong_id!(
    /// Monotonic per-chunk version used for CRAQ dirty/committed ordering.
    ChunkVer(u32)
);
strong_id!(
    /// Unique POSIX inode identifier allocated by `threefs-meta`.
    InodeId(u64)
);
strong_id!(
    /// Identifier for a CR-to-EC background conversion mapping (`vnext`).
    CrEcMappingId(u32)
);
strong_id!(
    /// Client write channel identifier for head-side request deduplication.
    ChannelId(u16)
);
strong_id!(
    /// Monotonic sequence number within a client write channel.
    ChannelSeqNum(u64)
);

/// Variable-length chunk identifier within a storage target.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ChunkId(Vec<u8>);

impl ChunkId {
    /// Creates a `ChunkId` from raw bytes.
    #[must_use]
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }

    /// Returns the raw byte slice.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Public replication state of a storage target within a CRAQ chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PublicTargetState {
    /// Serving reads and participating in chain writes.
    Serving,
    /// Catching up from its predecessor via `ResyncWorker`.
    Syncing,
    /// Waiting to start resync or be promoted.
    Waiting,
    /// Last surviving serving replica in a chain; cannot be offlined safely.
    LastSrv,
    /// Not participating in chain I/O.
    Offline,
}

/// Chunk replica state used by CRAQ apportioned queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChunkState {
    /// Persisted and acknowledged by the chain tail; safe to read locally.
    Committed,
    /// Staged locally awaiting tail commit acknowledgment; reads resolve via tail.
    Dirty,
    /// Clean state equivalent to committed after predecessor commit ack.
    Clean,
}

/// Status codes returned across `3fsrs` crates and RPC boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StatusCode {
    /// Operation has not been implemented yet in this milestone.
    Unimplemented,
    /// Invalid request argument or configuration.
    InvalidArgument,
    /// Requested entity (inode, chunk, chain, target, or key) does not exist.
    NotFound,
    /// Entity already exists (e.g. `O_EXCL` create or duplicate registration).
    AlreadyExists,
    /// Caller lacks permission or admin authorization.
    PermissionDenied,
    /// Request carried a stale `ChainVersion`, `RoutingInfoVersion`, or lease epoch.
    VersionMismatch,
    /// Data integrity verification (CRC32C) failed.
    ChecksumMismatch,
    /// Transactional KV conflict; caller may retry inside a fresh transaction.
    TransactionConflict,
    /// Operation timed out before completion.
    TimedOut,
    /// Subsystem or target is temporarily unavailable.
    Unavailable,
    /// Underlying I/O or internal invariant failure.
    Internal,
}

impl fmt::Display for StatusCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Unimplemented => "UNIMPLEMENTED",
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::NotFound => "NOT_FOUND",
            Self::AlreadyExists => "ALREADY_EXISTS",
            Self::PermissionDenied => "PERMISSION_DENIED",
            Self::VersionMismatch => "VERSION_MISMATCH",
            Self::ChecksumMismatch => "CHECKSUM_MISMATCH",
            Self::TransactionConflict => "TRANSACTION_CONFLICT",
            Self::TimedOut => "TIMED_OUT",
            Self::Unavailable => "UNAVAILABLE",
            Self::Internal => "INTERNAL",
        };
        f.write_str(label)
    }
}

/// Structured error type shared across `3fsrs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreeFsError {
    code: StatusCode,
    message: String,
}

impl ThreeFsError {
    /// Creates an error with the given status code and human-readable message.
    #[must_use]
    pub fn new(code: StatusCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// Creates an explicit `Unimplemented` error for a subsystem or operation.
    #[must_use]
    pub fn unimplemented(operation: impl Into<String>) -> Self {
        Self::new(
            StatusCode::Unimplemented,
            format!("{} is not yet implemented", operation.into()),
        )
    }

    /// Returns the structured status code.
    #[must_use]
    pub const fn code(&self) -> StatusCode {
        self.code
    }

    /// Returns the diagnostic message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ThreeFsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ThreeFsError {}

/// Convenience result alias for `3fsrs` operations.
pub type Result<T> = std::result::Result<T, ThreeFsError>;

/// Honest implementation readiness for a workspace subsystem.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImplementationState {
    /// Only bootstrap types and stubs exist; runtime behavior is not implemented.
    BootstrapStub,
    /// Partially implemented; check `docs/EVIDENCE.md` for covered suites.
    Partial,
    /// Milestone acceptance criteria satisfied.
    Implemented,
}

impl fmt::Display for ImplementationState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::BootstrapStub => "unimplemented (bootstrap stub)",
            Self::Partial => "partial",
            Self::Implemented => "implemented",
        };
        f.write_str(label)
    }
}

/// Metadata reported by each crate for `threefs status` and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubsystemInfo {
    /// Cargo crate name.
    pub crate_name: &'static str,
    /// Corresponding upstream `deepseek-ai/3FS` (`vnext`) directories.
    pub upstream_path: &'static str,
    /// Planned implementation phase in `docs/PLAN.md`.
    pub target_phase: &'static str,
    /// Current honest implementation state.
    pub state: ImplementationState,
}

/// Returns subsystem metadata for `threefs-core`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-core",
        upstream_path: "src/common/utils, src/fbs/mgmtd/MgmtdTypes.h, src/fbs/storage/Common.h",
        target_phase: "Phase 1",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strong_ids_preserve_value_and_ordering() {
        let v1 = RoutingInfoVersion(1);
        let v2 = RoutingInfoVersion(2);
        assert!(v1 < v2);
        assert_eq!(v1.get(), 1);
        assert_eq!(v2.to_string(), "RoutingInfoVersion(2)");
    }

    #[test]
    fn unimplemented_error_reports_expected_code() {
        let err = ThreeFsError::unimplemented("storage::batch_read");
        assert_eq!(err.code(), StatusCode::Unimplemented);
        assert!(err.to_string().contains("UNIMPLEMENTED"));
        assert!(err.to_string().contains("storage::batch_read"));
    }
}
