//! Management messages. Any manager answers `GetManagers`. The rest need the
//! current leader and fail with `Unavailable` elsewhere, before any effect.

use bytes::{Bytes, BytesMut};
use threefs_core::{
    ChainId, ChainVersion, LocalTargetState, NodeId, Result, RoutingInfoVersion, TargetId,
    ThreeFsError,
};

use super::RpcRequest;
use super::wire::Body;
use crate::{MessagePacket, ServiceId, invalid};

impl Body for LocalTargetState {
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        match self {
            Self::Online => 1u8,
            Self::Offline => 2,
            Self::UpToDate => 3,
        }
        .write(out)
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        match u8::read(input)? {
            1 => Ok(Self::Online),
            2 => Ok(Self::Offline),
            3 => Ok(Self::UpToDate),
            _ => Err(invalid("unknown local target state")),
        }
    }
}

message! { GetRoutingInfo { known_version: RoutingInfoVersion } }
message! {
    /// An empty snapshot indicates that the caller already has this version.
    RoutingInfo { version: RoutingInfoVersion, snapshot: Bytes }
}

message! {
    /// Announce a storage process before its first heartbeat. Targets that do
    /// not exist yet are created. Registering from another address fails while
    /// the previous process may still hold a serving lease.
    RegisterNode { cluster: u64, node: NodeId, addr: String, targets: Vec<TargetId> }
}
message! {
    /// The incarnation fences every earlier process with the same node ID.
    Registration { version: RoutingInfoVersion, incarnation: u64 }
}

message! {
    /// Reports for an older chain version are ignored. Report `Offline` only
    /// after the target stopped serving.
    TargetReport {
        target: TargetId,
        chain: ChainId,
        chain_version: ChainVersion,
        state: LocalTargetState,
    }
}
message! {
    Heartbeat { cluster: u64, node: NodeId, incarnation: u64, targets: Vec<TargetReport> }
}
message! {
    /// The node may serve for `lease_micros` on its own clock, counted from
    /// before it sent the heartbeat. `VersionMismatch` instead of a reply
    /// means that another incarnation took over, so stop serving at once.
    HeartbeatReply { version: RoutingInfoVersion, lease_micros: u64 }
}

message! {
    /// Apply one JSON encoded routing command. With an expected version a
    /// retry after an unknown outcome cannot apply the command twice.
    Mutate { cluster: u64, expected: Option<RoutingInfoVersion>, command: Bytes }
}
message! { Revision { version: RoutingInfoVersion } }

message! { Manager { node: NodeId, addr: String, voter: bool } }
message! { GetManagers {} }
message! {
    Managers { cluster: u64, term: u64, leader: Option<NodeId>, members: Vec<Manager> }
}
message! {
    /// Without a member, remove the manager. A new manager must first catch
    /// up as a nonvoter. IDs of removed managers cannot return.
    ChangeManager { cluster: u64, node: NodeId, member: Option<Manager> }
}

message! {
    /// One message between managers, in the consensus module's own encoding.
    Consensus { body: Bytes }
}
message! { ConsensusReply { body: Bytes } }

service!(MgmtdService, Mgmtd {
    heartbeat = 3: Heartbeat -> HeartbeatReply,
    register_node = 4: RegisterNode -> Registration,
    get_routing_info = 5: GetRoutingInfo -> RoutingInfo,
    get_managers = 34: GetManagers -> Managers,
    change_manager = 35: ChangeManager -> Managers,
    mutate = 36: Mutate -> Revision,
    consensus = 37: Consensus -> ConsensusReply,
});
