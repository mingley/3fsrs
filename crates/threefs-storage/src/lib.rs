//! Epoch-fenced chain replication over the same RPCs in simulation and TCP.
//! A trusted coordinator serializes each key. Each replica owns a dedicated
//! chunk store. Local rotation requires one exclusive store authority.

mod batch;
mod cache;
mod chain;
mod dispatch;
mod forward;
mod gates;
mod list;
mod local;
mod qos;
mod replica;
mod route;
mod session;
mod value;
mod wire;

pub use batch::{MAX_BATCH_READS, ReadRange, validate as validate_read_batch};
pub use chain::Chain;
pub use dispatch::Dispatcher;
pub use list::{EntryState, ListEntry, ListPage, ListQuery, MAX_LIST_ROWS};
pub use local::LocalChain;
pub use qos::UserQosFairQueue;
pub use replica::Replica;
pub use route::LocalRoute;
pub use value::{
    Content, Guard, MAX_DESCRIPTOR, MAX_RECEIPTS, MAX_VALUE, Mutation, RequestId, Versioned,
};
pub use wire::MAX_KEY;

use threefs_core::{ImplementationState, Result, SubsystemInfo, ThreeFsError};

/// Placeholder storage daemon handle.
#[derive(Debug)]
pub struct StorageServer;

impl StorageServer {
    /// Starts a storage daemon (standalone daemon is not configured).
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
        state: ImplementationState::Partial,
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
