//! Epoch-fenced chain replication over the same RPCs in simulation and TCP.
//! A trusted coordinator serializes each key. Each replica owns a dedicated
//! chunk store. Local rotation requires one exclusive store authority.

mod access;
mod batch;
mod cache;
mod chain;
mod client;
mod comeback;
mod dispatch;
mod epoch;
mod faults;
mod forget;
mod forward;
mod gates;
mod health;
mod lane;
mod ledger;
mod links;
mod list;
mod local;
mod managed;
mod membership;
mod qos;
mod reach;
mod reconfigure;
mod relays;
mod repair;
mod replica;
mod room;
mod route;
mod server;
mod session;
mod space;
mod target;
mod value;
mod wire;

pub use batch::{MAX_BATCH_READS, ReadRange, validate as validate_read_batch};
pub use chain::Chain;
pub use client::{ClientConfig, Lane, Routed, StorageClient};
pub use dispatch::Dispatcher;
#[cfg(feature = "fault-injection")]
pub use faults::Opening;
#[cfg(feature = "fault-injection")]
pub use faults::plan::{WriteFault, hang_opening};
pub use health::DISK_THREADS;
pub use list::{EntryState, ListEntry, ListPage, ListQuery, MAX_LIST_ROWS, MAX_PEEK};
pub use local::LocalChain;
pub use managed::ManagedMembership;
pub use membership::{
    ChainRoute, Claim, Grant, Member, Membership, Registration, RouteSource, Snapshot,
};
pub use qos::UserQosFairQueue;
pub use replica::Replica;
pub use route::LocalRoute;
pub use server::{ChunkCounters, StorageConfig, StorageServer, TargetPath, TargetStatus, Usage};
pub use target::{DEFAULT_LAYOUT, format_target};
pub use value::{
    Content, Guard, MAX_DESCRIPTOR, MAX_RECEIPTS, MAX_VALUE, Mutation, RequestId, Versioned,
};
pub use wire::{MAX_KEY, peer_method_name};

use threefs_core::{ImplementationState, SubsystemInfo};

/// Returns subsystem metadata for `threefs-storage`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-storage",
        upstream_path: "src/storage/{service,update,sync,aio,store,worker}",
        target_phase: "Phase 4",
        state: ImplementationState::Partial,
    }
}
