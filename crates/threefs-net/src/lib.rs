//! Portable RPC transport. Both backends exchange the same checked wire frames.
//! A deadline limits how long the caller waits. On timeout the remote operation
//! may already have executed, so retrying a mutation needs service-level deduplication.

mod auth;
mod buffer;
mod hello;
pub mod metrics;
mod sim;
mod tcp;

pub use auth::{CertificateAuthority, Identity, Protection, Role, Security};
pub use buffer::{BufSlice, OwnedBuf, RegisteredBuf};
pub use sim::*;
pub use tcp::*;

use threefs_core::{ImplementationState, NodeId, Result, StatusCode, SubsystemInfo, ThreeFsError};
use threefs_proto::{MessageHeader, MessagePacket};

/// Monotonic time in a single clock domain. Never compare clock readings from
/// independent nodes. Simulation uses virtual time and TCP uses elapsed time.
pub trait Clock {
    fn now_micros(&self) -> u64;
}

/// A directed RPC endpoint. Implementations must match the entire response
/// identity, even when calls finish out of order. Zero selects the transport's
/// default timeout. Explicit deadlines are absolute in the caller's clock.
pub trait Transport: Clock + Send + Sync {
    fn local_node(&self) -> NodeId;
    fn call(
        &self,
        dst: NodeId,
        msg: MessagePacket,
    ) -> impl Future<Output = Result<MessagePacket>> + Send;
}

fn validate_response(request: &MessageHeader, response: &MessageHeader) -> Result<()> {
    if !response.is_response_to(request) {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "RPC response does not match request",
        ));
    }
    Ok(())
}

#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-net",
        upstream_path: "src/common/net, src/core/service",
        target_phase: "Phase 1",
        state: ImplementationState::Implemented,
    }
}
