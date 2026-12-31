//! A fixed set of multiplexed connections in a common deadline domain.
//! Requests that occupy a peer for long can have connections of their own.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_proto::MessagePacket;
use tokio::time::Instant;

use super::TcpTransport;
use crate::{Clock, Transport};

#[derive(Clone)]
pub struct TcpMesh {
    local: NodeId,
    start: Instant,
    peers: BTreeMap<NodeId, TcpTransport>,
    reserved: Option<Reserved>,
}

#[derive(Clone)]
struct Reserved {
    applies: fn(&MessagePacket) -> bool,
    peer: TcpTransport,
}

impl TcpMesh {
    /// Give private socket pairs a common time origin. Local and peer IDs
    /// come from the endpoints, so callers cannot accidentally swap roles.
    pub fn from_connections(connections: impl IntoIterator<Item = TcpTransport>) -> Result<Self> {
        let mut connections = connections.into_iter().peekable();
        let local = connections
            .peek()
            .ok_or_else(|| ThreeFsError::new(StatusCode::InvalidArgument, "empty TCP mesh"))?
            .local;
        let start = Instant::now();
        let mut peers = BTreeMap::new();
        for mut connection in connections {
            connection.start = start;
            if connection.local != local || peers.insert(connection.peer, connection).is_some() {
                return Err(ThreeFsError::new(
                    StatusCode::InvalidArgument,
                    "inconsistent TCP mesh",
                ));
            }
        }
        Ok(Self {
            local,
            start,
            peers,
            reserved: None,
        })
    }

    /// Send matching requests for one member over `connection` only. They no
    /// longer compete with the member's other requests for in-flight or server
    /// slots, nor delay them behind large frames. If this connection is lost,
    /// matching requests fail instead of moving to the remaining ones.
    pub fn with_reserved(
        mut self,
        mut connection: TcpTransport,
        applies: fn(&MessagePacket) -> bool,
    ) -> Result<Self> {
        if connection.local != self.local
            || !self.peers.contains_key(&connection.peer)
            || self.reserved.is_some()
        {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "inconsistent reserved TCP connection",
            ));
        }
        connection.start = self.start;
        self.reserved = Some(Reserved {
            applies,
            peer: connection,
        });
        Ok(self)
    }

    /// Connect once to each peer. Callers rebuild the mesh after disconnection.
    pub async fn connect(
        local: NodeId,
        peers: impl IntoIterator<Item = (NodeId, SocketAddr)>,
    ) -> Result<Self> {
        let start = Instant::now();
        let mut connections = BTreeMap::new();
        for (peer, addr) in peers {
            if connections.contains_key(&peer) {
                return Err(ThreeFsError::new(
                    StatusCode::InvalidArgument,
                    "duplicate TCP peer",
                ));
            }
            let mut connection = TcpTransport::connect(local, peer, addr).await?;
            // exchange() and call() compute all timestamps relative to this
            // origin. Set it before publishing the first clone of the endpoint.
            connection.start = start;
            connections.insert(peer, connection);
        }
        if connections.is_empty() {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                "empty TCP mesh",
            ));
        }
        Ok(Self {
            local,
            start,
            peers: connections,
            reserved: None,
        })
    }
}

impl Clock for TcpMesh {
    fn now_micros(&self) -> u64 {
        self.start
            .elapsed()
            .as_micros()
            .try_into()
            .unwrap_or(u64::MAX)
    }
}

impl Transport for TcpMesh {
    fn local_node(&self) -> NodeId {
        self.local
    }

    async fn call(&self, dst: NodeId, msg: MessagePacket) -> Result<MessagePacket> {
        if let Some(reserved) = &self.reserved
            && reserved.peer.peer == dst
            && (reserved.applies)(&msg)
        {
            return reserved.peer.call(dst, msg).await;
        }
        self.peers
            .get(&dst)
            .ok_or_else(|| ThreeFsError::new(StatusCode::Unavailable, "unknown TCP peer"))?
            .call(dst, msg)
            .await
    }
}
