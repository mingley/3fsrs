//! Transport abstraction for `3fsrs`: deterministic `SimNetwork` first,
//! async TCP second, and opt-in Linux RDMA (`ibverbs`) in Phase 9.

use threefs_core::{ImplementationState, NodeId, Result, SubsystemInfo, ThreeFsError};

/// Transport backend kind selected by a server or client runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransportKind {
    /// Deterministic in-process fault-injecting network simulator.
    Simulated,
    /// Portable asynchronous TCP transport.
    Tcp,
    /// Opt-in Linux RDMA (`ibverbs`) transport (Phase 9).
    Rdma,
}

/// Placeholder transport handle; fails explicitly until Phase 1.
#[derive(Debug, Clone)]
pub struct TransportHandle {
    kind: TransportKind,
    local_node: NodeId,
}

impl TransportHandle {
    /// Attempts to bind a transport handle (explicitly unimplemented in Phase 0).
    pub fn bind(kind: TransportKind, local_node: NodeId) -> Result<Self> {
        let _ = (kind, local_node);
        Err(ThreeFsError::unimplemented(
            "threefs_net::TransportHandle::bind",
        ))
    }

    /// Returns the configured transport kind.
    #[must_use]
    pub const fn kind(&self) -> TransportKind {
        self.kind
    }

    /// Returns the local node ID.
    #[must_use]
    pub const fn local_node(&self) -> NodeId {
        self.local_node
    }
}

/// Returns subsystem metadata for `threefs-net`.
#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-net",
        upstream_path: "src/common/net, src/core/service",
        target_phase: "Phase 1",
        state: ImplementationState::BootstrapStub,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threefs_core::StatusCode;

    #[test]
    fn bind_is_explicitly_unimplemented() {
        let err = TransportHandle::bind(TransportKind::Simulated, NodeId(1)).unwrap_err();
        assert_eq!(err.code(), StatusCode::Unimplemented);
    }
}
