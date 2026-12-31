//! Client surfaces for `3fsrs`.
//!
//! - [`KvCacheClient`]: chunk-direct blob cache for inference.
//! - [`BlobKvClient`]: packed key-value store with last-write-wins updates.
//! - [`FsClient`]: files and directories, on any metadata service.
//! - `fuse`: a mounted file system for Linux, behind the feature of that name.
//! - `fuse::Batches`: many reads or writes of a mount in one message, through
//!   shared memory. Takes the place of USRBIO.
//!
//! They run on any [`ChunkStore`], files on any [`FileStore`].

pub mod blobkv;
mod cluster;
mod codec;
pub mod fs;
#[cfg(all(target_os = "linux", feature = "fuse"))]
pub mod fuse;
pub mod kvcache;
mod networked;
mod placement;
mod replicated;
mod stamp;
mod store;
mod stripes;

pub use blobkv::{BlobKvClient, BlobKvConfig};
pub use cluster::{Cluster, ClusterConfig};
pub use codec::{Attrs, MAX_ATTRS};
pub use fs::{File, FsClient, FsConfig, OpenOptions, ReadAt};
pub use kvcache::{KvCacheClient, KvCacheConfig};
pub use networked::{NetworkStore, Servers};
pub use placement::{MAX_WIDTH, Placement, Spread};
pub use replicated::{ChainStore, Coordinators, Failed, InProcess, Replicas, ReplicatedStore};
pub use stamp::{Stamp, WallClock, system_clock};
pub use store::{ChunkStore, Decision, Expect, FileStore, MemoryStore, Surveyed, Versioned};
pub use stripes::StripeLayouts;

use threefs_core::{ImplementationState, SubsystemInfo};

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
