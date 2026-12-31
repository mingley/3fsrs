//! A manager process on TCP. It drives one [`Replica`] and serves the typed
//! management RPCs. The network is trusted, as there is no authentication.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{Clock, TcpServer, TcpTransport, Transport};
use threefs_proto::MessagePacket;
use threefs_proto::services::{
    ChangeManager, Consensus, ConsensusReply, GetManagers, GetRoutingInfo, Heartbeat,
    HeartbeatReply, Manager, Managers, MgmtdService, Mutate, RegisterNode, Registration, Revision,
    RoutingInfo as RoutingReply, RpcRequest,
};
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_blocking};

use crate::consensus::{Change, Envelope, Member, Outgoing, Reply};
use crate::{Applied, Beat, Command, Heard, NodeLease, Observation, Replica, RoutingService};

/// A snapshot can be several megabytes.
const BULK_TIMEOUT: Duration = Duration::from_secs(20);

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

/// One reconnecting stream to an address, which may be a host name.
pub(crate) struct Link {
    local: NodeId,
    peer: NodeId,
    addr: String,
    current: tokio::sync::Mutex<(u64, Option<TcpTransport>)>,
}

impl Link {
    pub(crate) fn new(local: NodeId, peer: NodeId, addr: String) -> Self {
        Self {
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
            match TcpTransport::connect(self.local, self.peer, addr).await {
                Ok(transport) => {
                    *current = (current.0 + 1, Some(transport.clone()));
                    return Ok((current.0, transport));
                }
                Err(failed) => error = failed,
            }
        }
        Err(error)
    }

    pub(crate) async fn call(
        &self,
        mut packet: MessagePacket,
        budget: Duration,
    ) -> Result<MessagePacket> {
        within(budget, async {
            let (serial, transport) = self.connect().await?;
            packet.header.deadline_micros = transport.now_micros() + budget.as_micros() as u64;
            let result = transport.call(self.peer, packet).await;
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
        let link = || Link::new(local, id, member.addr.clone());
        let peer = Arc::new(Peer {
            addr: member.addr.clone(),
            control: link(),
            bulk: link(),
        });
        peers.insert(id, Arc::clone(&peer));
        Some(peer)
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
            let shared = Arc::clone(&self);
            let result =
                blocking(move || shared.note(shared.replica.answer(message.sent, reply))).await;
            if let Ok(outgoing) = result {
                self.deliver(outgoing);
            }
        })
    }

    async fn ask(&self, message: &Outgoing) -> Result<Reply> {
        let peer = self
            .peer(message.sent.to())
            .ok_or_else(|| invalid("unknown manager"))?;
        let election = self.replica.config().timing.election_micros;
        let (link, budget) = if message.sent.is_bulk() {
            (&peer.bulk, BULK_TIMEOUT)
        } else {
            (&peer.control, Duration::from_micros(election / 2))
        };
        let request = Consensus {
            body: self.replica.envelope(message).encode(),
        };
        let packet = link.call(request.encode_request(1)?, budget).await?;
        Reply::decode(Consensus::decode_response(1, &packet)?.body)
    }

    async fn commit(self: &Arc<Self>, pending: crate::Pending) -> Result<Applied> {
        let shared = Arc::clone(self);
        let outgoing = blocking(move || shared.note(shared.replica.flush())).await?;
        self.deliver(outgoing);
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

#[derive(Clone)]
struct Service(Arc<Shared>);

impl Service {
    async fn serve(self, packet: MessagePacket) -> Result<MessagePacket> {
        if packet.header.method_id == GetRoutingInfo::METHOD_ID {
            // Share one serialized snapshot among all callers.
            return self.0.routing.handle(packet);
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
        Ok(HeartbeatReply {
            version,
            lease_micros,
        })
    }

    async fn register_node(&self, request: RegisterNode) -> Result<Registration> {
        self.0.check_cluster(request.cluster)?;
        let command = Command::Join {
            node: request.node,
            addr: request.addr,
            targets: request.targets,
        };
        let applied = self.0.commit(self.0.replica.submit(None, command)?).await?;
        Ok(Registration {
            version: applied.version,
            incarnation: applied.incarnation,
        })
    }

    async fn get_routing_info(&self, request: GetRoutingInfo) -> Result<RoutingReply> {
        self.0.routing.query(request)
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
        let shared = Arc::clone(&self.0);
        let (pending, outgoing) =
            blocking(move || shared.note(shared.replica.change_manager(change))).await?;
        self.0.deliver(outgoing);
        pending.await.map_err(|_| unknown())??;
        Ok(self.0.managers())
    }

    async fn mutate(&self, request: Mutate) -> Result<Revision> {
        self.0.check_cluster(request.cluster)?;
        let command: Command = serde_json::from_slice(&request.command)
            .map_err(|error| invalid(format!("invalid management command: {error}")))?;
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
        ) {
            return Err(invalid("this command is reserved for node registration"));
        }
        let pending = self.0.replica.submit(request.expected, command)?;
        let applied = self.0.commit(pending).await?;
        Ok(Revision {
            version: applied.version,
        })
    }

    async fn consensus(&self, request: Consensus) -> Result<ConsensusReply> {
        let envelope = Envelope::decode(request.body)?;
        let shared = Arc::clone(&self.0);
        let (reply, outgoing) =
            blocking(move || shared.note(shared.replica.receive(envelope))).await?;
        self.0.deliver(outgoing);
        Ok(ConsensusReply {
            body: reply.encode(),
        })
    }
}

/// Dropping it stops the manager. Nothing is lost, as every confirmed change
/// is on disk.
pub struct ManagerServer {
    shared: Arc<Shared>,
    tcp: TcpServer,
    ticker: JoinHandle<()>,
}

impl ManagerServer {
    pub async fn start(replica: Replica, listen: SocketAddr) -> Result<Self> {
        let replica = Arc::new(replica);
        let shared = Arc::new(Shared {
            routing: RoutingService::new(Arc::clone(&replica)),
            replica,
            peers: Mutex::default(),
            failed: watch::Sender::new(None),
        });
        let service = Service(Arc::clone(&shared));
        let tcp = TcpServer::bind(listen, move |packet| service.clone().serve(packet)).await?;
        let ticker = tokio::spawn({
            let shared = Arc::clone(&shared);
            async move {
                let heartbeat = shared.replica.config().timing.heartbeat_micros;
                let mut timer = tokio::time::interval(Duration::from_micros(heartbeat / 5 + 1));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    timer.tick().await;
                    let ticking = Arc::clone(&shared);
                    match blocking(move || ticking.note(ticking.replica.tick())).await {
                        Ok(outgoing) => shared.deliver(outgoing),
                        Err(_) => return,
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
