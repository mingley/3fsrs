//! POSIX metadata service of `3fsrs`.
//!
//! - [`TransactionalKv`] is the store that the service needs: ordered keys and
//!   serializable transactions.
//! - [`PartitionedKv`] implements it in this process, with an optional durable
//!   log. All metadata has to fit in memory.
//! - [`Replica`] keeps copies of it on other servers, one of which takes over
//!   after a failure.
//! - [`MetaStore`] implements inodes, directory entries, file sessions and
//!   garbage collection as transactions. It keeps no state of its own.
//! - [`MetaServer`] serves a store over TCP.
//!
//! The service trusts the identity in each request. Only let authenticated
//! peers reach its port.

mod kv;
mod partitioned;
mod server;
mod store;

pub use kv::{KeyValue, MAX_KEY, MAX_TRANSACTION, MAX_VALUE, Transaction, TransactionalKv};
pub use partitioned::{
    Arbiter, KvStatus, LocalArbiter, LogEnd, LogOptions, PartitionedKv, PartitionedTransaction,
    Replica, ReplicaNetwork, ReplicaOptions, TcpPeers, View, log_end, recovered_view,
};
pub use server::{MetaRole, MetaServer, MetaStatus};
pub use store::{
    ChainTables, Collected, FileStorage, FixedChains, MetaStore, NoStorage, StoreOptions,
    SystemClock, WallClock,
};

use threefs_core::{ImplementationState, SubsystemInfo};

/// Returns subsystem metadata for `threefs-meta`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-meta",
        upstream_path: "src/meta, src/fdb, src/kv, src/meta_cache_directory",
        target_phase: "Phase 5",
        state: ImplementationState::Partial,
    }
}
