//! Management messages. Any manager answers `GetManagers`. The rest need the
//! current leader and fail with `Unavailable` elsewhere, before any effect.

use std::collections::BTreeSet;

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

message! {
    /// Refused by the managers of any cluster but the one named. Zero accepts
    /// any, for a client that does not know its cluster yet.
    GetRoutingInfo { cluster: u64, known_version: RoutingInfoVersion }
}
message! {
    /// An empty snapshot indicates that the caller already has this version.
    RoutingInfo { version: RoutingInfoVersion, snapshot: Bytes }
}
message! {
    /// Like `GetRoutingInfo`, but a client that still has the known version
    /// sends the checksum that came with it, and may then get only the
    /// changes. Zero asks for the whole table.
    GetRoutingChanges { cluster: u64, known_version: RoutingInfoVersion, checksum: u32 }
}
message! {
    /// An empty snapshot indicates that the caller already has this version.
    /// Unless `base` is zero, it contains only the changes since that version.
    RoutingChanges {
        version: RoutingInfoVersion,
        checksum: u32,
        base: RoutingInfoVersion,
        snapshot: Bytes
    }
}

message! { Adopted { chain: ChainId, version: ChainVersion } }
/// `disk` is a random ID that the disk itself stores, created once with
/// the target. `adopted` is the last chain version that is durable there,
/// and `complete` says that no write acknowledged up to then is missing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisterTarget {
    pub target: TargetId,
    pub disk: String,
    pub adopted: Option<Adopted>,
    pub complete: bool,
}

/// Announce a storage process before its first heartbeat. Targets that do
/// not exist yet are created. A target with another disk than before, or
/// one that lost a chain version it had confirmed, stays offline. The
/// routing table says so in its `fault` field. This fails while the
/// previous process may still hold a serving lease that matters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisterNode {
    pub cluster: u64,
    pub node: NodeId,
    pub addr: String,
    pub peer_addr: Option<String>,
    pub targets: Vec<RegisterTarget>,
}

message! {
    /// A target as every build sends it.
    KnownTarget { target: TargetId, disk: String, adopted: Option<Adopted> }
}

/// The complete targets follow as a list of their own, which older storage
/// servers leave out. Managers then assume that no target is complete.
impl Body for RegisterNode {
    fn write(&self, out: &mut BytesMut) -> Result<()> {
        self.cluster.write(out)?;
        self.node.write(out)?;
        self.addr.write(out)?;
        self.peer_addr.write(out)?;
        let known = self.targets.iter().map(|target| KnownTarget {
            target: target.target,
            disk: target.disk.clone(),
            adopted: target.adopted.clone(),
        });
        known.collect::<Vec<_>>().write(out)?;
        let complete = self.targets.iter().filter(|target| target.complete);
        let complete: Vec<_> = complete.map(|target| target.target).collect();
        if complete.is_empty() {
            return Ok(());
        }
        complete.write(out)
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        let (cluster, node) = (Body::read(input)?, Body::read(input)?);
        let (addr, peer_addr) = (Body::read(input)?, Body::read(input)?);
        let known: Vec<KnownTarget> = Body::read(input)?;
        let complete: BTreeSet<TargetId> = match input.is_empty() {
            true => BTreeSet::new(),
            false => Vec::read(input)?.into_iter().collect(),
        };
        let targets = known.into_iter().map(|target| RegisterTarget {
            complete: complete.contains(&target.target),
            target: target.target,
            disk: target.disk,
            adopted: target.adopted,
        });
        Ok(Self {
            cluster,
            node,
            addr,
            peer_addr,
            targets: targets.collect(),
        })
    }
}

message! {
    /// The incarnation fences every earlier process with the same node ID.
    Registration { version: RoutingInfoVersion, incarnation: u64 }
}

message! {
    /// Reports for an older chain version are ignored. Unless the state is
    /// `Offline`, the chain version must already be durable on the target's
    /// disk, because the managers refuse a disk that knows less. Report
    /// `Offline` only after the target stopped serving.
    TargetReport {
        target: TargetId,
        chain: ChainId,
        chain_version: ChainVersion,
        state: LocalTargetState,
    }
}
message! {
    /// `target` works, but has not reached `peer` in the same chain for a while,
    /// and the chain has to wait for both.
    Unreachable { target: TargetId, peer: TargetId, chain: ChainId, chain_version: ChainVersion }
}
message! {
    /// Stop serving this target and report it as offline, because it and
    /// another member cannot reach each other. Void in any other chain version.
    LeaveChain { target: TargetId, chain: ChainId, chain_version: ChainVersion }
}
message! {
    Heartbeat {
        cluster: u64,
        node: NodeId,
        incarnation: u64,
        targets: Vec<TargetReport>,
        unreachable: Vec<Unreachable>,
    }
}
message! {
    /// The node may serve for `lease_micros` on its own clock, counted from
    /// before it sent the heartbeat. `VersionMismatch` instead of a reply
    /// means that another incarnation took over, so stop serving at once.
    /// `config_version` is the current one for storage nodes, zero if none.
    HeartbeatReply {
        version: RoutingInfoVersion,
        lease_micros: u64,
        config_version: u64,
        leave: Vec<LeaveChain>,
    }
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
    /// Publish the version after `current`, which must be the latest one.
    SetConfig {
        cluster: u64,
        kind: String,
        current: u64,
        content: String,
        description: String,
    }
}
message! { ConfigVersion { version: u64 } }
message! {
    /// Read one version, or the latest one unless the caller already has it.
    GetConfig { cluster: u64, kind: String, version: Option<u64>, known: u64 }
}
message! { ConfigInfo { version: u64, content: String, description: String } }
message! { ConfigReply { config: Option<ConfigInfo> } }
message! { ListConfigs { cluster: u64 } }
message! { ConfigKind { kind: String, versions: Vec<u64> } }
message! { ConfigKinds { kinds: Vec<ConfigKind> } }

message! { Label { key: String, value: String } }
message! {
    /// Label all sessions of the clients that present this universal ID.
    TagClients { cluster: u64, universal: String, set: Vec<Label>, remove: Vec<String> }
}
message! { Tagged { labels: Vec<Label> } }

message! {
    /// Start or extend a client's session. `start` orders the processes that
    /// use the same client ID, and an earlier one gets `VersionMismatch`.
    ExtendSession {
        cluster: u64,
        client: String,
        start: u64,
        kind: String,
        universal: String,
        description: String,
        config_version: u64,
    }
}
message! {
    /// Holds the configuration only if it is not the one that was named.
    SessionReply { config: Option<ConfigInfo>, labels: Vec<Label>, timeout_micros: u64 }
}
message! { ListSessions { cluster: u64 } }
message! {
    Session {
        client: String,
        start: u64,
        kind: String,
        universal: String,
        description: String,
        idle_micros: u64,
    }
}
message! {
    /// Sessions do not survive a failover. Until `complete`, a live client may
    /// be missing here, so do not treat an absent one as dead.
    Sessions { complete: bool, sessions: Vec<Session> }
}

message! { GroupMember { node: NodeId, addr: String } }
message! {
    /// Who leads a group of servers, such as replicated metadata servers.
    GroupView { epoch: u64, primary: NodeId, members: Vec<GroupMember> }
}
message! { GetGroup { cluster: u64, group: u64 } }
message! { GroupReply { view: Option<GroupView> } }
message! {
    /// Store a view if the current epoch is exactly one less, or if there is
    /// none and this one has epoch 1. Recovery from a lost record may skip to
    /// an epoch whose low 32 bits are 1 and whose high 32 bits are greater.
    ReplaceGroup { cluster: u64, group: u64, view: GroupView }
}
message! { GroupReplaced { replaced: bool } }

message! { ExportState { cluster: u64 } }
message! {
    /// All that the managers know, as JSON.
    StateExport { state: Bytes }
}
message! {
    /// Continue from an export, in managers that have no chains yet.
    ImportState { cluster: u64, state: Bytes }
}

message! {
    /// Ask for a value that proves one administrative request.
    GetChallenge { cluster: u64 }
}
message! { Challenge { nonce: Bytes } }
message! {
    /// An administrative request with a proof that the sender knows the admin
    /// secret: HMAC-SHA256 over nonce, method (u16), cluster (u64) and body.
    /// Each nonce works once, on the manager that issued it.
    Authorized { cluster: u64, nonce: Bytes, method: u16, body: Bytes, proof: Bytes }
}
message! { AuthorizedReply { body: Bytes } }

message! {
    /// One message between managers, in the consensus module's own encoding.
    Consensus { body: Bytes }
}
message! { ConsensusReply { body: Bytes } }

service!(MgmtdService, MGMTD, Mgmtd {
    heartbeat = 3: Heartbeat -> HeartbeatReply,
    register_node = 4: RegisterNode -> Registration,
    get_routing_info = 5: GetRoutingInfo -> RoutingInfo,
    get_managers = 34: GetManagers -> Managers,
    change_manager = 35: ChangeManager -> Managers,
    mutate = 36: Mutate -> Revision,
    consensus = 37: Consensus -> ConsensusReply,
    set_config = 38: SetConfig -> ConfigVersion,
    get_config = 39: GetConfig -> ConfigReply,
    list_configs = 40: ListConfigs -> ConfigKinds,
    tag_clients = 41: TagClients -> Tagged,
    extend_session = 42: ExtendSession -> SessionReply,
    list_sessions = 43: ListSessions -> Sessions,
    get_challenge = 44: GetChallenge -> Challenge,
    authorized = 45: Authorized -> AuthorizedReply,
    get_group = 46: GetGroup -> GroupReply,
    replace_group = 47: ReplaceGroup -> GroupReplaced,
    export_state = 48: ExportState -> StateExport,
    import_state = 49: ImportState -> Revision,
    get_routing_changes = 50: GetRoutingChanges -> RoutingChanges,
});
