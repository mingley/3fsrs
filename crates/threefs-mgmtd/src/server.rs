//! A manager process on TCP. It drives one [`Replica`] and serves the typed
//! management RPCs. Without a certificate the network is trusted: an admin
//! secret can protect the operator's requests, but nothing protects the other
//! messages.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{
    Clock, Identity, Role, Security, ServerLimits, TcpServer, TcpTransport, Transport,
};
use threefs_proto::services::{
    Authorized, AuthorizedReply, Challenge, ChangeManager, ConfigInfo, ConfigKind, ConfigKinds,
    ConfigReply, ConfigVersion, Consensus, ConsensusReply, ExportState, ExtendSession,
    GetChallenge, GetConfig, GetGroup, GetManagers, GetRoutingChanges, GetRoutingInfo, GroupMember,
    GroupReplaced, GroupReply, GroupView, Heartbeat, HeartbeatReply, ImportState, ListConfigs,
    ListSessions, Manager, Managers, MgmtdService, Mutate, RegisterNode, Registration,
    ReplaceGroup, Revision, RoutingChanges, RoutingInfo as RoutingReply, RpcRequest, SessionReply,
    Sessions, SetConfig, StateExport, TagClients, Tagged,
};
use threefs_proto::{MessagePacket, ServiceId};
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_blocking};

use crate::auth::{Challenges, is_admin};
use crate::consensus::{Change, Envelope, Member, Outgoing, Reply};
use crate::session::{SessionTable, labels};
use crate::{
    AdminSecret, Applied, Beat, ClusterChange, ClusterState, Command, Complaints, Config, Group,
    Heard, JoinTarget, NodeLease, Observation, Replica, RoutingService, RoutingSource,
    SESSION_TIMEOUT, STORAGE_CONFIG,
};

/// For log entries and snapshots. The follower gets nothing else meanwhile, so
/// a lost message must not take long to notice. A large one gets more time.
fn bulk_timeout(bytes: usize) -> Duration {
    Duration::from_secs(2) + Duration::from_secs(1) * (bytes >> 19) as u32
}

/// Two heartbeats, so that everyone in a chain can complain before one of its
/// members has to leave.
const SETTLE: Duration = Duration::from_secs(5);

/// Every storage node and client keeps one connection to the leader.
const LIMITS: ServerLimits = ServerLimits {
    connections: 4096,
    slots: 8192,
};

#[derive(Debug, Clone, Default)]
pub struct ServerOptions {
    /// Demand proof of this secret for every administrative request, and let
    /// only nodes register that an administrator added before.
    pub secret: Option<AdminSecret>,
    /// The certificate of this manager, if the cluster uses them.
    pub security: Security,
}

fn invalid(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

pub(crate) async fn within<T>(
    budget: Duration,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(budget, work)
        .await
        .map_err(|_| ThreeFsError::new(StatusCode::TimedOut, "management RPC timed out"))?
}

const UNKNOWN: NodeId = NodeId(0);

/// One reconnecting stream to an address, which may be a host name.
pub(crate) struct Link {
    security: Security,
    local: NodeId,
    /// None if only the address is known.
    peer: Option<NodeId>,
    addr: String,
    current: tokio::sync::Mutex<(u64, Option<TcpTransport>)>,
}

impl Link {
    pub(crate) fn new(
        security: Security,
        local: NodeId,
        peer: Option<NodeId>,
        addr: String,
    ) -> Self {
        Self {
            security,
            local,
            peer,
            addr,
            current: tokio::sync::Mutex::default(),
        }
    }

    async fn connect(&self) -> Result<(u64, TcpTransport)> {
        let mut current = self.current.lock().await;
        if let (serial, Some(transport)) = &*current {
            return Ok((*serial, transport.clone()));
        }
        let mut error = invalid("manager address has no IP address");
        for addr in tokio::net::lookup_host(&self.addr).await? {
            let (peer, named) = (self.peer.unwrap_or(UNKNOWN), self.peer.is_some());
            let (security, role) = (&self.security, Role::Manager);
            match TcpTransport::connect_secure(security, self.local, peer, named, role, addr, 1)
                .await
            {
                Ok(transport) => {
                    *current = (current.0 + 1, Some(transport.clone()));
                    return Ok((current.0, transport));
                }
                // Another manager may have a certificate that is in order.
                Err(failed) => {
                    error = ThreeFsError::new(StatusCode::Unavailable, failed.message());
                }
            }
        }
        Err(error)
    }

    /// The protocol number for messages to this manager.
    pub(crate) async fn protocol(&self, budget: Duration) -> Result<u8> {
        within(budget, async { Ok(self.connect().await?.1.protocol()) }).await
    }

    pub(crate) async fn call(
        &self,
        mut packet: MessagePacket,
        budget: Duration,
    ) -> Result<MessagePacket> {
        within(budget, async {
            let (serial, transport) = self.connect().await?;
            packet.header.deadline_micros = transport.now_micros() + budget.as_micros() as u64;
            let result = transport.call(self.peer.unwrap_or(UNKNOWN), packet).await;
            if let Err(error) = &result
                && matches!(error.code(), StatusCode::Unavailable | StatusCode::TimedOut)
                && error.message() != crate::NOT_LEADER
            {
                // The stream may be dead. Another call may already have
                // replaced it.
                let mut current = self.current.lock().await;
                if current.0 == serial {
                    current.1 = None;
                }
            }
            result
        })
        .await
    }
}

/// Heartbeats must not queue behind large transfers.
struct Peer {
    addr: String,
    control: Link,
    bulk: Link,
}

struct Shared {
    replica: Arc<Replica>,
    routing: RoutingService,
    peers: Mutex<BTreeMap<NodeId, Arc<Peer>>>,
    failed: watch::Sender<Option<ThreeFsError>>,
    secret: Option<AdminSecret>,
    security: Security,
    challenges: Challenges,
    sessions: SessionTable,
    complaints: Complaints,
}

/// Run blocking protocol work, which may wait for the disk.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    spawn_blocking(work)
        .await
        .map_err(|_| ThreeFsError::new(StatusCode::Internal, "management task panicked"))?
}

fn unknown() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::TimedOut,
        "manager stopped, the command may still take effect",
    )
}

impl Shared {
    fn check_cluster(&self, cluster: u64) -> Result<()> {
        if cluster != self.replica.identity().cluster {
            return Err(invalid("request for a different cluster"));
        }
        Ok(())
    }

    /// Surface a fatal protocol error, which ends the process.
    fn note<T>(&self, result: Result<T>) -> Result<T> {
        if result.is_err()
            && let Some(error) = self.replica.failure()
        {
            self.failed.send_replace(Some(error));
        }
        result
    }

    fn peer(&self, id: NodeId) -> Option<Arc<Peer>> {
        let membership = self.replica.status().membership;
        let member = membership.members.get(&id)?;
        let mut peers = self.peers.lock().unwrap();
        peers.retain(|id, _| membership.members.contains_key(id));
        if let Some(peer) = peers.get(&id).filter(|peer| peer.addr == member.addr) {
            return Some(Arc::clone(peer));
        }
        let local = self.replica.identity().node;
        let link = || Link::new(self.security.clone(), local, Some(id), member.addr.clone());
        let peer = Arc::new(Peer {
            addr: member.addr.clone(),
            control: link(),
            bulk: link(),
        });
        peers.insert(id, Arc::clone(&peer));
        Some(peer)
    }

    /// Run a step of the protocol and send its messages. The protocol waits for
    /// the result of each message, so they must go out even if the caller is
    /// dropped meanwhile, as the server does with a request at its deadline.
    async fn drive<T: Send + 'static>(
        self: &Arc<Self>,
        step: impl FnOnce(&Replica) -> Result<(T, Vec<Outgoing>)> + Send + 'static,
    ) -> Result<T> {
        let shared = Arc::clone(self);
        blocking(move || {
            let (value, outgoing) = shared.note(step(&shared.replica))?;
            shared.deliver(outgoing);
            Ok(value)
        })
        .await
    }

    fn deliver(self: &Arc<Self>, outgoing: Vec<Outgoing>) {
        for message in outgoing {
            tokio::spawn(Arc::clone(self).exchange(message));
        }
    }

    /// Boxed, since an answer can cause further messages.
    fn exchange(
        self: Arc<Self>,
        message: Outgoing,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            let reply = self.ask(&message).await.ok();
            let answer = move |replica: &Replica| Ok(((), replica.answer(message.sent, reply)?));
            // `drive` noted a failure, which ends the process.
            let _ = self.drive(answer).await;
        })
    }

    async fn ask(&self, message: &Outgoing) -> Result<Reply> {
        let peer = self
            .peer(message.sent.to())
            .ok_or_else(|| invalid("unknown manager"))?;
        let request = Consensus {
            body: self.replica.envelope(message).encode(),
        };
        let election = self.replica.config().timing.election_micros;
        let (link, budget) = if message.sent.is_bulk() {
            (&peer.bulk, bulk_timeout(request.body.len()))
        } else {
            (&peer.control, Duration::from_micros(election / 2))
        };
        let packet = link.call(request.encode_request(1)?, budget).await?;
        Reply::decode(Consensus::decode_response(1, &packet)?.body)
    }

    async fn commit(self: &Arc<Self>, pending: crate::Pending) -> Result<Applied> {
        self.drive(|replica| Ok(((), replica.flush()?))).await?;
        pending.await.map_err(|_| unknown())?
    }

    fn managers(&self) -> Managers {
        let status = self.replica.status();
        Managers {
            cluster: status.cluster,
            term: status.term,
            leader: status.leader,
            members: status
                .membership
                .members
                .iter()
                .map(|(&node, member)| Manager {
                    node,
                    addr: member.addr.clone(),
                    voter: member.voter,
                })
                .collect(),
        }
    }
}

/// The managers as one caller sees them, if it presented a certificate. The
/// number is the protocol that it speaks.
struct Service(Arc<Shared>, Option<Identity>, u8);

impl Service {
    async fn serve(self, packet: MessagePacket) -> Result<MessagePacket> {
        let cluster = match packet.header.method_id {
            GetRoutingInfo::METHOD_ID => Some(GetRoutingInfo::decode_request(&packet)?.cluster),
            GetRoutingChanges::METHOD_ID => {
                Some(GetRoutingChanges::decode_request(&packet)?.cluster)
            }
            _ => None,
        };
        if let Some(cluster) = cluster {
            if cluster != 0 {
                self.0.check_cluster(cluster)?;
            }
            // Share one serialized snapshot among all callers.
            return self.0.routing.handle(packet);
        }
        if self.0.secret.is_some() && is_admin(packet.header.method_id) {
            return Err(ThreeFsError::new(
                StatusCode::PermissionDenied,
                "this request needs the admin secret",
            ));
        }
        self.dispatch(&packet).await
    }
}

impl MgmtdService for Service {
    async fn heartbeat(&self, request: Heartbeat) -> Result<HeartbeatReply> {
        self.0.check_cluster(request.cluster)?;
        let (node, incarnation) = (request.node, request.incarnation);
        let beat = Beat {
            node,
            incarnation,
            reports: request
                .targets
                .into_iter()
                .map(|report| Observation {
                    target: report.target,
                    chain: report.chain,
                    version: report.chain_version,
                    state: report.state,
                })
                .collect(),
        };
        let NodeLease {
            version,
            lease_micros,
        } = match self.0.replica.heartbeat(beat)? {
            Heard::Lease(lease) => lease,
            Heard::Pending(pending) => {
                self.0.commit(pending).await?;
                self.0.replica.grant(node, incarnation)?
            }
        };
        let leave = self.0.complaints.hear(
            self.0.replica.leading()?,
            &*self.0.replica.confirmed_snapshot()?,
            node,
            &request.unreachable,
        );
        Ok(HeartbeatReply {
            version,
            lease_micros,
            config_version: self.0.replica.config_version(STORAGE_CONFIG),
            leave,
        })
    }

    async fn register_node(&self, request: RegisterNode) -> Result<Registration> {
        self.0.check_cluster(request.cluster)?;
        if self.0.secret.is_some()
            && !self
                .0
                .replica
                .confirmed_snapshot()?
                .nodes
                .contains_key(&request.node)
        {
            return Err(ThreeFsError::new(
                StatusCode::PermissionDenied,
                "an administrator must add this node first",
            ));
        }
        let command = Command::Join {
            node: request.node,
            addr: request.addr,
            peer_addr: request.peer_addr,
            targets: request
                .targets
                .into_iter()
                .map(|target| JoinTarget {
                    id: target.target,
                    disk: target.disk,
                    adopted: target.adopted.map(|at| (at.chain, at.version)),
                    complete: target.complete,
                })
                .collect(),
            rolled_back: Vec::new(),
        };
        let applied = self.0.commit(self.0.replica.submit(None, command)?).await?;
        Ok(Registration {
            version: applied.version,
            incarnation: applied.incarnation,
        })
    }

    async fn get_routing_info(&self, request: GetRoutingInfo) -> Result<RoutingReply> {
        let packet = self.0.routing.handle(request.encode_request(0)?)?;
        GetRoutingInfo::decode_response(0, &packet)
    }

    async fn get_routing_changes(&self, request: GetRoutingChanges) -> Result<RoutingChanges> {
        let packet = self.0.routing.handle(request.encode_request(0)?)?;
        GetRoutingChanges::decode_response(0, &packet)
    }

    async fn get_managers(&self, _: GetManagers) -> Result<Managers> {
        Ok(self.0.managers())
    }

    async fn change_manager(&self, request: ChangeManager) -> Result<Managers> {
        self.0.check_cluster(request.cluster)?;
        let change = match request.member {
            None => Change::Remove(request.node),
            Some(member) if member.node != request.node => {
                return Err(invalid("inconsistent manager ID"));
            }
            Some(member) => Change::Put(
                member.node,
                Member {
                    addr: member.addr,
                    voter: member.voter,
                },
            ),
        };
        let change = move |replica: &Replica| replica.change_manager(change);
        let pending = self.0.drive(change).await?;
        pending.await.map_err(|_| unknown())??;
        Ok(self.0.managers())
    }

    async fn mutate(&self, request: Mutate) -> Result<Revision> {
        self.0.check_cluster(request.cluster)?;
        let command = Command::from_json(&request.command)?;
        // The others follow from registration and leases. Taking a node
        // offline by hand would ignore a lease that it still holds.
        if !matches!(
            command,
            Command::SetChain { .. }
                | Command::Prefer { .. }
                | Command::Rotate(_)
                | Command::SetTable { .. }
                | Command::CreateMapping { .. }
                | Command::DeleteMapping(_)
                | Command::AddNode(_)
                | Command::DisableNode(_)
                | Command::EnableNode(_)
                | Command::RemoveNode(_)
                | Command::TagNode { .. }
                | Command::DisableTarget(_)
                | Command::EnableTarget(_)
                | Command::RemoveTarget(_)
                | Command::RemoveChain(_)
                | Command::AdoptStale { .. }
        ) {
            return Err(invalid("this command is reserved for node registration"));
        }
        let pending = self.0.replica.submit(request.expected, command)?;
        let applied = self.0.commit(pending).await?;
        Ok(Revision {
            version: applied.version,
        })
    }

    async fn set_config(&self, request: SetConfig) -> Result<ConfigVersion> {
        self.0.check_cluster(request.cluster)?;
        let change = ClusterChange::SetConfig {
            kind: request.kind,
            current: request.current,
            config: Config {
                content: request.content,
                description: request.description,
            },
        };
        let applied = self.0.commit(self.0.replica.share(change)?).await?;
        Ok(ConfigVersion {
            version: applied.config_version,
        })
    }

    async fn get_config(&self, request: GetConfig) -> Result<ConfigReply> {
        self.0.check_cluster(request.cluster)?;
        let cluster = self.0.replica.confirmed_cluster()?;
        let config = match request.version {
            None => latest(&cluster, &request.kind, request.known),
            Some(version) => {
                let versions = cluster.configs.get(&request.kind);
                versions
                    .and_then(|versions| versions.get(&version))
                    .map(|config| config_info(version, config))
            }
        };
        Ok(ConfigReply { config })
    }

    async fn list_configs(&self, request: ListConfigs) -> Result<ConfigKinds> {
        self.0.check_cluster(request.cluster)?;
        let cluster = self.0.replica.confirmed_cluster()?;
        let kinds = cluster.configs.iter().map(|(kind, versions)| ConfigKind {
            kind: kind.clone(),
            versions: versions.keys().copied().collect(),
        });
        Ok(ConfigKinds {
            kinds: kinds.collect(),
        })
    }

    async fn tag_clients(&self, request: TagClients) -> Result<Tagged> {
        self.0.check_cluster(request.cluster)?;
        let universal = request.universal.clone();
        let change = ClusterChange::TagClients {
            id: request.universal,
            set: request.set.into_iter().map(|l| (l.key, l.value)).collect(),
            remove: request.remove,
        };
        self.0.commit(self.0.replica.share(change)?).await?;
        let cluster = self.0.replica.confirmed_cluster()?;
        Ok(Tagged {
            labels: cluster.universal.get(&universal).map_or(Vec::new(), labels),
        })
    }

    async fn extend_session(&self, request: ExtendSession) -> Result<SessionReply> {
        self.0.check_cluster(request.cluster)?;
        let (term, now) = self.0.replica.leading()?;
        let cluster = self.0.replica.confirmed_cluster()?;
        let reply = SessionReply {
            config: latest(&cluster, &request.kind, request.config_version),
            labels: cluster
                .universal
                .get(&request.universal)
                .map_or(Vec::new(), labels),
            timeout_micros: SESSION_TIMEOUT.as_micros() as u64,
        };
        self.0.sessions.extend(request, term, now)?;
        Ok(reply)
    }

    async fn list_sessions(&self, request: ListSessions) -> Result<Sessions> {
        self.0.check_cluster(request.cluster)?;
        let (term, now) = self.0.replica.leading()?;
        Ok(self.0.sessions.list(term, now))
    }

    async fn export_state(&self, request: ExportState) -> Result<StateExport> {
        self.0.check_cluster(request.cluster)?;
        let shared = Arc::clone(&self.0);
        let state = blocking(move || shared.replica.export()).await?;
        Ok(StateExport { state })
    }

    async fn import_state(&self, request: ImportState) -> Result<Revision> {
        self.0.check_cluster(request.cluster)?;
        let shared = Arc::clone(&self.0);
        let pending = blocking(move || shared.replica.import(&request.state)).await?;
        let applied = self.0.commit(pending).await?;
        Ok(Revision {
            version: applied.version,
        })
    }

    async fn get_group(&self, request: GetGroup) -> Result<GroupReply> {
        self.0.check_cluster(request.cluster)?;
        let cluster = self.0.replica.confirmed_cluster()?;
        let view = cluster.groups.get(&request.group).map(|group| GroupView {
            epoch: group.epoch,
            primary: group.primary,
            members: group
                .members
                .iter()
                .map(|(&node, addr)| GroupMember {
                    node,
                    addr: addr.clone(),
                })
                .collect(),
        });
        Ok(GroupReply { view })
    }

    async fn replace_group(&self, request: ReplaceGroup) -> Result<GroupReplaced> {
        self.0.check_cluster(request.cluster)?;
        let count = request.view.members.len();
        let group = Group {
            epoch: request.view.epoch,
            primary: request.view.primary,
            members: request
                .view
                .members
                .into_iter()
                .map(|member| (member.node, member.addr))
                .collect(),
        };
        if group.members.len() != count {
            return Err(invalid("duplicate group member"));
        }
        let change = ClusterChange::SetGroup {
            id: request.group,
            group,
        };
        let result = self.0.commit(self.0.replica.share(change)?).await;
        match result {
            Ok(_) => Ok(GroupReplaced { replaced: true }),
            Err(error) if error.code() == StatusCode::VersionMismatch => {
                Ok(GroupReplaced { replaced: false })
            }
            Err(error) => Err(error),
        }
    }

    async fn get_challenge(&self, request: GetChallenge) -> Result<Challenge> {
        self.0.check_cluster(request.cluster)?;
        if self.0.secret.is_none() {
            return Err(invalid("the managers run without an admin secret"));
        }
        let (_, now) = self.0.replica.leading()?;
        Ok(Challenge {
            nonce: self.0.challenges.issue(now)?,
        })
    }

    async fn authorized(&self, request: Authorized) -> Result<AuthorizedReply> {
        self.0.check_cluster(request.cluster)?;
        let Some(secret) = &self.0.secret else {
            return Err(invalid("the managers run without an admin secret"));
        };
        let now = self.0.replica.now();
        self.0.challenges.verify(secret, &request, now)?;
        if !is_admin(request.method) {
            return Err(invalid("not an administrative request"));
        }
        let mut inner = MessagePacket::request(ServiceId::Mgmtd, request.method, 0, request.body);
        inner.header.peer = self.2;
        // Not recursive in fact, as `Authorized` is no administrative method.
        let reply: std::pin::Pin<Box<dyn Future<Output = _> + Send>> =
            Box::pin(self.dispatch(&inner));
        Ok(AuthorizedReply {
            body: reply.await?.into_result()?.payload.bytes().clone(),
        })
    }

    async fn consensus(&self, request: Consensus) -> Result<ConsensusReply> {
        let envelope = Envelope::decode(request.body)?;
        if self.1.is_some_and(|caller| caller.node != envelope.from) {
            return Err(ThreeFsError::new(
                StatusCode::PermissionDenied,
                "a manager cannot speak for another one",
            ));
        }
        let receive = move |replica: &Replica| replica.receive(envelope);
        let reply = self.0.drive(receive).await?;
        Ok(ConsensusReply {
            body: reply.encode(),
        })
    }
}

fn config_info(version: u64, config: &Config) -> ConfigInfo {
    ConfigInfo {
        version,
        content: config.content.clone(),
        description: config.description.clone(),
    }
}

fn latest(cluster: &ClusterState, kind: &str, known: u64) -> Option<ConfigInfo> {
    let (version, config) = cluster.config(kind, known)?;
    Some(config_info(version, config))
}

/// Dropping it stops the manager. Nothing is lost, as every confirmed change
/// is on disk.
pub struct ManagerServer {
    shared: Arc<Shared>,
    tcp: TcpServer,
    ticker: JoinHandle<()>,
}

impl ManagerServer {
    pub async fn start(
        replica: Replica,
        listen: SocketAddr,
        options: ServerOptions,
    ) -> Result<Self> {
        options
            .security
            .expect(Role::Manager, replica.identity().node)?;
        let replica = Arc::new(replica);
        let shared = Arc::new(Shared {
            routing: RoutingService::new(Arc::clone(&replica)),
            replica,
            peers: Mutex::default(),
            failed: watch::Sender::new(None),
            secret: options.secret,
            security: options.security.clone(),
            challenges: Challenges::default(),
            sessions: SessionTable::default(),
            complaints: Complaints::new(SETTLE),
        });
        let service = Arc::clone(&shared);
        let handler = move |caller, packet: MessagePacket| {
            Service(Arc::clone(&service), caller, packet.header.peer).serve(packet)
        };
        let tcp = TcpServer::bind_secure(listen, LIMITS, &options.security, handler).await?;
        let ticker = tokio::spawn({
            let shared = Arc::clone(&shared);
            async move {
                let heartbeat = shared.replica.config().timing.heartbeat_micros;
                let mut timer = tokio::time::interval(Duration::from_micros(heartbeat / 5 + 1));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    timer.tick().await;
                    let tick = |replica: &Replica| Ok(((), replica.tick()?));
                    if shared.drive(tick).await.is_err() {
                        return;
                    }
                }
            }
        });
        Ok(Self {
            shared,
            tcp,
            ticker,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.tcp.local_addr()
    }

    pub fn replica(&self) -> &Replica {
        &self.shared.replica
    }

    /// Wait until this manager must stop, normally because its disk failed.
    pub async fn failed(&self) -> ThreeFsError {
        let mut failed = self.shared.failed.subscribe();
        loop {
            if let Some(error) = &*failed.borrow_and_update() {
                return error.clone();
            }
            if failed.changed().await.is_err() {
                return unknown();
            }
        }
    }
}

impl Drop for ManagerServer {
    fn drop(&mut self) {
        self.ticker.abort();
    }
}
