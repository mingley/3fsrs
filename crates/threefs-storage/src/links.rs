//! Connections to other storage servers. They open on first use, reopen after
//! a failure and follow address changes. Forwarded writes occupy a server slot
//! until the end of the chain has answered, so they get their own connection.
//!
//! A server passes on a limited number of them at a time, see `relays.rs`. It
//! refuses others at once instead of letting them wait, because all that it
//! receives shares its slots. So they wait here, at the sender, where they take
//! nothing away from anyone. As most of the work there is usually ours, the next
//! one tries again when one of ours has ended.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{Clock, Role, Security, TcpTransport, Transport};
use threefs_proto::MessagePacket;
use threefs_proto::services::RpcRequest;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

use crate::forward::Load;
use crate::wire::Request;

/// The answer to a forwarded write that the server has not even looked at,
/// because it is passing on too many already.
pub(crate) const BUSY: &str = "too many forwarded writes";
/// Before asking a busy server again if nothing of ours ends there. Doubles
/// each time.
const PAUSE: Duration = Duration::from_millis(10);

pub(crate) struct Links {
    security: Security,
    local: NodeId,
    start: Instant,
    /// Applies to calls without a deadline, including connecting.
    timeout: Duration,
    pub load: Load,
    addresses: Mutex<BTreeMap<NodeId, SocketAddr>>,
    #[cfg(feature = "fault-injection")]
    pub cut: Mutex<std::collections::BTreeSet<NodeId>>,
    /// Keyed by peer and whether the connection is for forwarded writes.
    open: Mutex<BTreeMap<(NodeId, bool), (SocketAddr, TcpTransport)>>,
    /// Tells that a forwarded write to this peer has ended.
    freed: Mutex<BTreeMap<NodeId, Arc<Notify>>>,
}

fn expired() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, "peer deadline elapsed")
}

impl Links {
    pub fn new(security: Security, local: NodeId, timeout: Duration) -> Self {
        Self {
            security,
            local,
            start: Instant::now(),
            timeout,
            load: Load::default(),
            addresses: Mutex::default(),
            #[cfg(feature = "fault-injection")]
            cut: Mutex::default(),
            open: Mutex::default(),
            freed: Mutex::default(),
        }
    }

    pub fn update(&self, addresses: BTreeMap<NodeId, SocketAddr>) {
        self.open
            .lock()
            .unwrap()
            .retain(|(peer, _), (address, _)| addresses.get(peer) == Some(address));
        *self.addresses.lock().unwrap() = addresses;
    }

    async fn connection(&self, peer: NodeId, forwards: bool) -> Result<TcpTransport> {
        let address = self.addresses.lock().unwrap().get(&peer).copied();
        let address = address.ok_or_else(|| {
            ThreeFsError::new(StatusCode::Unavailable, format!("no address for {peer}"))
        })?;
        if let Some((known, transport)) = self.open.lock().unwrap().get(&(peer, forwards))
            && *known == address
            && transport.is_connected()
        {
            return Ok(transport.clone());
        }
        // Racing callers may each connect. The last one is kept, and the
        // others close once their calls finish.
        let (security, role) = (&self.security, Role::Storage);
        let transport =
            TcpTransport::connect_secure(security, self.local, peer, true, role, address, 1)
                .await?;
        self.open
            .lock()
            .unwrap()
            .insert((peer, forwards), (address, transport.clone()));
        Ok(transport)
    }

    pub async fn send(&self, peer: NodeId, packet: MessagePacket) -> Result<MessagePacket> {
        let deadline = match packet.header.deadline_micros {
            0 => Instant::now() + self.timeout,
            micros => self
                .start
                .checked_add(Duration::from_micros(micros))
                .ok_or_else(expired)?,
        };
        let result = match Request::is_forward(&packet) {
            true => self.forward(peer, packet, deadline).await,
            false => self.attempt(peer, packet, deadline).await,
        };
        result.map_err(|error| {
            // This server admitted the request. If a peer is at another chain
            // version, the caller's route may still be the right one. If a
            // peer refused its part, that says nothing about the whole.
            if matches!(
                error.code(),
                StatusCode::VersionMismatch | StatusCode::NotAdmitted
            ) {
                ThreeFsError::new(StatusCode::Unavailable, format!("{peer}: {error}"))
            } else {
                error
            }
        })
    }

    /// Wait for a busy peer as long as the request may take.
    async fn forward(
        &self,
        peer: NodeId,
        packet: MessagePacket,
        deadline: Instant,
    ) -> Result<MessagePacket> {
        let freed = Arc::clone(self.freed.lock().unwrap().entry(peer).or_default());
        let mut pause = PAUSE;
        loop {
            let result = self.attempt(peer, packet.clone(), deadline).await;
            let refused = matches!(
                &result,
                Err(error) if error.code() == StatusCode::NotAdmitted && error.message() == BUSY
            );
            if !refused {
                freed.notify_one();
                return result;
            }
            let again = deadline.min(Instant::now() + pause);
            let _ = timeout_at(again, freed.notified()).await;
            if Instant::now() >= deadline {
                return result;
            }
            pause *= 2;
        }
    }

    async fn attempt(
        &self,
        peer: NodeId,
        mut packet: MessagePacket,
        deadline: Instant,
    ) -> Result<MessagePacket> {
        #[cfg(feature = "fault-injection")]
        if self.cut.lock().unwrap().contains(&peer) {
            return Err(expired());
        }
        let requested = packet.header.deadline_micros;
        let forwards = Request::is_forward(&packet);
        let transport = timeout_at(deadline, self.connection(peer, forwards))
            .await
            .map_err(|_| expired())??;
        // Each connection has a clock of its own.
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(expired());
        }
        packet.header.deadline_micros = transport.now_micros() + left.as_micros().max(1) as u64;
        let mut reply = transport.call(peer, packet).await?;
        reply.header.deadline_micros = requested;
        Ok(reply)
    }

    /// Call a typed method of a peer.
    pub async fn ask<R: RpcRequest>(&self, peer: NodeId, request: &R) -> Result<R::Response> {
        let reply = self.send(peer, request.encode_request(1)?).await?;
        R::decode_response(1, &reply)
    }
}

/// The next replica in the chain, as the forwarding code sees it.
#[derive(Clone)]
pub(crate) struct Onward {
    pub links: Arc<Links>,
    /// The successor catches up. It may lack the previous version of a key,
    /// so it installs the complete image instead of publishing the next one.
    pub install: bool,
}

impl Clock for Onward {
    fn now_micros(&self) -> u64 {
        self.links.start.elapsed().as_micros() as u64
    }
}

impl Transport for Onward {
    fn local_node(&self) -> NodeId {
        self.links.local
    }

    async fn call(&self, dst: NodeId, mut packet: MessagePacket) -> Result<MessagePacket> {
        let method = packet.header.method_id;
        if self.install {
            Request::publish_as_install(&mut packet);
        }
        let mut reply = self.links.send(dst, packet).await?;
        reply.header.method_id = method;
        Ok(reply)
    }
}
