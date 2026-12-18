//! A fixed set of multiplexed connections in a common deadline domain.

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
}

impl TcpMesh {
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
        self.peers
            .get(&dst)
            .ok_or_else(|| ThreeFsError::new(StatusCode::Unavailable, "unknown TCP peer"))?
            .call(dst, msg)
            .await
    }
}
