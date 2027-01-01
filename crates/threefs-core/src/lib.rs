//! Core identifiers, status taxonomy, and shared primitives for `3fsrs`.
//!
//! This crate intentionally has zero internal crate dependencies so every other
//! workspace crate can depend on a single set of strongly typed IDs and errors.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::io;

mod checksum;
pub use checksum::{Checksum, Crc32c, crc32c, crc32c_combine, crc32c_extend, crc64};

/// Pinned upstream `deepseek-ai/3FS` branch used as the architectural reference.
pub const UPSTREAM_BRANCH: &str = "vnext";

/// Pinned upstream `deepseek-ai/3FS` commit SHA (mirrors `upstream/3fs.lock.json`).
pub const UPSTREAM_COMMIT: &str = "690c46a99e692b3ed167db959214253db160feb0";

macro_rules! strong_id {
    ($(#[$meta:meta])* $name:ident($inner:ty)) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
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
    /// Client instance UUID. The caller supplies it so replay requires no host lookup or RNG.
    ClientId(u128)
);
strong_id!(
    /// Client write channel identifier for head-side request deduplication.
    ChannelId(u16)
);
strong_id!(
    /// Monotonic sequence number within a client write channel.
    ChannelSeqNum(u64)
);
strong_id!(
    /// POSIX user ID.
    Uid(u32)
);
strong_id!(
    /// POSIX group ID.
    Gid(u32)
);

/// Identity for permission checks. A peer's claim must be authenticated before use.
/// No implicit default, which would grant root identity to missing users.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserInfo {
    pub uid: Uid,
    pub gid: Gid,
    /// Supplementary groups, excluding the primary group if desired.
    pub groups: Vec<Gid>,
}

impl UserInfo {
    #[must_use]
    pub const fn is_root(&self) -> bool {
        self.uid.0 == 0
    }

    #[must_use]
    pub fn in_group(&self, group: Gid) -> bool {
        self.gid == group || self.groups.contains(&group)
    }
}

/// Storage request options. Keep the vnext bit positions for supported options
/// and reject unknown or privileged bypass bits at the protocol boundary.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct FeatureFlags(u32);

impl FeatureFlags {
    pub const DEFAULT: Self = Self(0);
    pub const SEND_DATA_INLINE: Self = Self(1 << 2);
    pub const FORCE_VERIFY_CHECKSUM: Self = Self(1 << 5);
    pub const UPDATE_ACCESS_TS_PRIMARY: Self = Self(1 << 8);
    pub const UPDATE_ACCESS_TS_SECONDARY: Self = Self(1 << 9);
    /// A retry may apply the mutation again when this flag is set.
    pub const SKIP_DEDUPLICATION: Self = Self(1 << 11);

    pub fn from_bits(bits: u32) -> Result<Self> {
        let known = Self::SEND_DATA_INLINE
            | Self::FORCE_VERIFY_CHECKSUM
            | Self::UPDATE_ACCESS_TS_PRIMARY
            | Self::UPDATE_ACCESS_TS_SECONDARY
            | Self::SKIP_DEDUPLICATION;
        if bits & !known.bits() != 0 {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                format!(
                    "unsupported storage feature bits {:#x}",
                    bits & !known.bits()
                ),
            ));
        }
        Ok(Self(bits))
    }

    #[must_use]
    pub const fn bits(self) -> u32 {
        self.0
    }

    #[must_use]
    pub const fn contains(self, options: Self) -> bool {
        self.0 & options.0 == options.0
    }
}

impl std::ops::BitOr for FeatureFlags {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

/// Variable-length chunk identifier within a storage target. Cloning shares
/// the key bytes between the forward index, reverse index and read handles.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ChunkId(std::sync::Arc<[u8]>);

impl ChunkId {
    /// Creates a `ChunkId` from raw bytes.
    #[must_use]
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into().into())
    }

    /// Returns the raw byte slice.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

/// Public replication state of a storage target within a CRAQ chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

/// State reported by a storage target, independent of its public routing state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LocalTargetState {
    Online,
    Offline,
    UpToDate,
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

/// Stable Rust RPC failure codes. Zero is reserved for successful responses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum StatusCode {
    /// Operation has not been implemented yet in this milestone.
    Unimplemented = 1,
    /// Invalid request argument or configuration.
    InvalidArgument = 2,
    /// Requested entity (inode, chunk, chain, target, or key) does not exist.
    NotFound = 3,
    /// Entity already exists (e.g. `O_EXCL` create or duplicate registration).
    AlreadyExists = 4,
    /// Caller lacks permission or admin authorization.
    PermissionDenied = 5,
    /// Request carried a stale `ChainVersion`, `RoutingInfoVersion`, or lease epoch.
    VersionMismatch = 6,
    /// Data integrity verification (CRC32C) failed.
    ChecksumMismatch = 7,
    /// Transactional KV conflict; caller may retry inside a fresh transaction.
    TransactionConflict = 8,
    /// Operation timed out before completion.
    TimedOut = 9,
    /// Subsystem or target is temporarily unavailable.
    Unavailable = 10,
    /// Underlying I/O or internal invariant failure.
    Internal = 11,
    /// Directory still has entries (`ENOTEMPTY`).
    NotEmpty = 12,
    /// A path component is not a directory (`ENOTDIR`).
    NotDirectory = 13,
    /// The operation does not apply to a directory (`EISDIR`).
    IsDirectory = 14,
    /// Symbolic link resolution exceeded its limit (`ELOOP`).
    TooManySymlinks = 15,
    /// A name or path exceeds its limit (`ENAMETOOLONG`).
    NameTooLong = 16,
    /// The inode cannot take another hard link (`EMLINK`).
    TooManyLinks = 17,
    /// Another client holds the directory lock (`ENOLCK`).
    LockHeld = 18,
    /// An offset is beyond the largest addressable chunk (`EFBIG`).
    FileTooLarge = 19,
    /// The operation needs a regular file.
    NotFile = 20,
    /// The caller's condition on current state does not hold. The operation
    /// had no effect. Read the state again before deciding what to do.
    PreconditionFailed = 21,
    /// The server refused the request before it could have any effect, and may
    /// accept it later. [`Self::Unavailable`] leaves the outcome open.
    NotAdmitted = 22,
    /// Storage is full (`ENOSPC`, `EDQUOT`). The operation had no effect.
    NoSpace = 23,
}

impl From<StatusCode> for u16 {
    fn from(code: StatusCode) -> Self {
        code as Self
    }
}

impl TryFrom<u16> for StatusCode {
    type Error = ThreeFsError;

    fn try_from(value: u16) -> Result<Self> {
        match value {
            1 => Ok(Self::Unimplemented),
            2 => Ok(Self::InvalidArgument),
            3 => Ok(Self::NotFound),
            4 => Ok(Self::AlreadyExists),
            5 => Ok(Self::PermissionDenied),
            6 => Ok(Self::VersionMismatch),
            7 => Ok(Self::ChecksumMismatch),
            8 => Ok(Self::TransactionConflict),
            9 => Ok(Self::TimedOut),
            10 => Ok(Self::Unavailable),
            11 => Ok(Self::Internal),
            12 => Ok(Self::NotEmpty),
            13 => Ok(Self::NotDirectory),
            14 => Ok(Self::IsDirectory),
            15 => Ok(Self::TooManySymlinks),
            16 => Ok(Self::NameTooLong),
            17 => Ok(Self::TooManyLinks),
            18 => Ok(Self::LockHeld),
            19 => Ok(Self::FileTooLarge),
            20 => Ok(Self::NotFile),
            21 => Ok(Self::PreconditionFailed),
            22 => Ok(Self::NotAdmitted),
            23 => Ok(Self::NoSpace),
            _ => Err(ThreeFsError::new(
                Self::InvalidArgument,
                format!("unknown error code {value}"),
            )),
        }
    }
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
            Self::NotEmpty => "NOT_EMPTY",
            Self::NotDirectory => "NOT_DIRECTORY",
            Self::IsDirectory => "IS_DIRECTORY",
            Self::TooManySymlinks => "TOO_MANY_SYMLINKS",
            Self::NameTooLong => "NAME_TOO_LONG",
            Self::TooManyLinks => "TOO_MANY_LINKS",
            Self::LockHeld => "LOCK_HELD",
            Self::FileTooLarge => "FILE_TOO_LARGE",
            Self::NotFile => "NOT_FILE",
            Self::PreconditionFailed => "PRECONDITION_FAILED",
            Self::NotAdmitted => "NOT_ADMITTED",
            Self::NoSpace => "NO_SPACE",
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

impl From<io::Error> for ThreeFsError {
    fn from(error: io::Error) -> Self {
        use io::ErrorKind;
        let code = match error.kind() {
            ErrorKind::NotFound => StatusCode::NotFound,
            ErrorKind::AlreadyExists => StatusCode::AlreadyExists,
            ErrorKind::PermissionDenied => StatusCode::PermissionDenied,
            ErrorKind::InvalidInput => StatusCode::InvalidArgument,
            ErrorKind::Unsupported => StatusCode::Unimplemented,
            ErrorKind::TimedOut => StatusCode::TimedOut,
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => StatusCode::NoSpace,
            ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
            | ErrorKind::NetworkUnreachable
            | ErrorKind::HostUnreachable
            | ErrorKind::BrokenPipe
            | ErrorKind::WouldBlock => StatusCode::Unavailable,
            _ => StatusCode::Internal,
        };
        Self::new(code, error.to_string())
    }
}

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
        state: ImplementationState::Implemented,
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
        assert_ne!(ClientId(7), ClientId((1_u128 << 127) | 7));
        assert!(ChunkId::new([0x7f, 0xff]) < ChunkId::new([0x80]));
    }

    #[test]
    fn root_and_group_membership_have_distinct_meaning() {
        let mut user = UserInfo {
            uid: Uid(1),
            gid: Gid(0),
            groups: vec![Gid(5), Gid(8)],
        };
        assert!(!user.is_root());
        assert!(user.in_group(Gid(0)));
        assert!(user.in_group(Gid(5)));
        assert!(!user.in_group(Gid(1)));
        user.uid = Uid(0);
        assert!(user.is_root());
    }

    #[test]
    fn storage_flags_are_checked_and_deduplication_is_opt_out() {
        let skip = FeatureFlags::SKIP_DEDUPLICATION;
        let verify = FeatureFlags::FORCE_VERIFY_CHECKSUM;
        assert!(!FeatureFlags::default().contains(skip));
        let flags = FeatureFlags::from_bits(2048 | 32).unwrap();
        assert_eq!(flags, skip | verify);
        assert!(flags.contains(skip));
        assert!(!skip.contains(flags));
        for unknown in [1 << 3, 1 << 31] {
            assert_eq!(
                FeatureFlags::from_bits(flags.bits() | unknown)
                    .unwrap_err()
                    .code(),
                StatusCode::InvalidArgument
            );
        }
    }

    #[test]
    fn wire_errors_round_trip_and_reject_success_or_unknown_codes() {
        for value in 1..=23 {
            let code = StatusCode::try_from(value).unwrap();
            assert_eq!(u16::from(code), value);
        }
        for invalid in [0, 24, u16::MAX] {
            assert_eq!(
                StatusCode::try_from(invalid).unwrap_err().code(),
                StatusCode::InvalidArgument
            );
        }
    }

    #[test]
    fn io_mapping_preserves_context_and_distinguishes_failure_modes() {
        use io::ErrorKind;
        for (kind, code) in [
            (ErrorKind::ConnectionReset, StatusCode::Unavailable),
            (ErrorKind::TimedOut, StatusCode::TimedOut),
            (ErrorKind::StorageFull, StatusCode::NoSpace),
            (ErrorKind::QuotaExceeded, StatusCode::NoSpace),
            (ErrorKind::PermissionDenied, StatusCode::PermissionDenied),
            (ErrorKind::InvalidInput, StatusCode::InvalidArgument),
            (ErrorKind::Other, StatusCode::Internal),
        ] {
            let err = ThreeFsError::from(io::Error::new(kind, "operation failed"));
            assert_eq!(err.code(), code);
            assert_eq!(err.message(), "operation failed");
        }
    }

    #[test]
    fn unimplemented_error_reports_expected_code() {
        let err = ThreeFsError::unimplemented("storage::batch_read");
        assert_eq!(err.code(), StatusCode::Unimplemented);
        assert!(err.to_string().contains("UNIMPLEMENTED"));
        assert!(err.to_string().contains("storage::batch_read"));
    }
}
