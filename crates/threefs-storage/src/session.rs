//! One incarnation of a local coordinator. A client future may disappear
//! while its blocking disk task is still running. The task itself therefore
//! holds admission until the final state change, not just until dispatch.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use threefs_chunk::ChunkEngine;
use threefs_core::{ChainId, NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{TcpMesh, TcpServer, TcpTransport};
use threefs_proto::MessagePacket;
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

use crate::forward::{self, Successor};
use crate::{Chain, LocalRoute, Replica};

pub(crate) type Disks = BTreeMap<NodeId, Arc<ChunkEngine>>;
type Members = BTreeMap<NodeId, Replica>;
type Gate = RwLock<Option<Members>>;

fn retired() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::Unavailable,
        "storage session retired, reopen the chain",
    )
}

async fn admit(gate: Weak<Gate>) -> Result<OwnedRwLockReadGuard<Option<Members>>> {
    let admitted = gate.upgrade().ok_or_else(retired)?.read_owned().await;
    if admitted.is_none() {
        return Err(retired());
    }
    Ok(admitted)
}

/// Serve one packet. Requests answered from memory stay on this worker.
/// Two thread handoffs would cost more than the whole lookup.
async fn serve(gate: Weak<Gate>, node: NodeId, packet: MessagePacket) -> Result<MessagePacket> {
    let admitted = admit(gate).await?;
    if let Some(replica) = admitted.as_ref().and_then(|m| m.get(&node))
        && let Some(reply) = replica.handle_resident(&packet)
    {
        return reply;
    }
    blocking(admitted, node, move |r| r.handle(packet)).await
}

#[cfg(test)]
async fn dispatch<T: Send + 'static>(
    gate: Weak<Gate>,
    node: NodeId,
    task: impl FnOnce(&Replica) -> Result<T> + Send + 'static,
) -> Result<T> {
    blocking(admit(gate).await?, node, task).await
}

async fn blocking<T: Send + 'static>(
    admitted: OwnedRwLockReadGuard<Option<Members>>,
    node: NodeId,
    task: impl FnOnce(&Replica) -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(move || {
        let replica = admitted
            .as_ref()
            .and_then(|m| m.get(&node))
            .ok_or_else(retired)?;
        task(replica)
    })
    .await
    .map_err(|_| ThreeFsError::new(StatusCode::Internal, "replica task aborted"))?
}

pub(crate) struct Session {
    pub(crate) chain: Chain<TcpMesh>,
    gate: Arc<Gate>,
    _servers: Vec<TcpServer>,
}

impl Session {
    pub(crate) async fn start(disks: &Disks, route: LocalRoute) -> Result<Self> {
        let mut members = Members::new();
        for &node in &route.peers {
            let engine = disks.get(&node).ok_or_else(retired)?;
            members.insert(
                node,
                Replica::new(
                    Arc::clone(engine),
                    ChainId(1),
                    route.epoch,
                    node == route.peers[2],
                ),
            );
        }
        let gate = Arc::new(RwLock::new(Some(members)));
        let mut servers = Vec::new();
        let mut endpoints = Vec::new();
        // Bind from the tail backwards. Each predecessor gets a dedicated
        // link so the coordinator's connections remain available for reads.
        let mut next: Option<Successor<TcpTransport>> = None;
        for (i, &node) in route.peers.iter().enumerate().rev() {
            let target = Arc::downgrade(&gate);
            let handler = move |packet| {
                let target = target.clone();
                let next = next.clone();
                async move {
                    forward::handle(next.as_ref(), packet, move |msg| {
                        serve(target.clone(), node, msg)
                    })
                    .await
                }
            };
            let (endpoint, server) = TcpServer::pair(NodeId(4), node, handler.clone()).await?;
            endpoints.push(endpoint);
            servers.push(server);
            if i == 0 {
                break;
            }
            let (transport, server) = TcpServer::pair(route.peers[i - 1], node, handler).await?;
            servers.push(server);
            next = Some(Successor {
                peer: node,
                tail: node == route.peers[2],
                transport,
            });
        }
        let mesh = TcpMesh::from_connections(endpoints)?;
        Ok(Self {
            chain: Chain::new(ChainId(1), route.epoch, route.peers.to_vec(), mesh)?
                .with_forwarding(),
            gate,
            _servers: servers,
        })
    }

    /// The writer drains all admitted handlers. Tokio queues future readers
    /// behind it. A delayed frame on this session can never join the next one.
    pub(crate) async fn retire(&self) -> Result<()> {
        self.gate.write().await.take().ok_or_else(retired)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Mutation, RequestId, value, wire::Request};
    use std::fs;
    use std::path::PathBuf;
    use threefs_core::{ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ClientId, FeatureFlags};
    use tokio::sync::oneshot;

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn cancelled_rpc_cannot_cross_an_epoch_transition() -> Result<()> {
        let dir = Scratch(std::env::temp_dir().join(format!("fence-{}", std::process::id())));
        fs::create_dir(&dir.0)?;
        fs::write(dir.0.join("chain.lock"), b"3fsrs-local-chain-v1\n")?;
        let mut disks = Disks::new();
        for id in 1..=3 {
            let engine = ChunkEngine::open(&dir.0.join(id.to_string()))?;
            disks.insert(NodeId(id), Arc::new(engine));
        }
        let route = LocalRoute::load(&dir.0, None)?;
        let session = Session::start(&disks, route).await?;
        let head = route.peers[0];
        let id = ChunkId::new(b"key");
        let req = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(1),
        };
        let write = Mutation::Write {
            offset: 0,
            data: "committed".into(),
        };
        let value::Outcome::Update(image) = value::apply(None, req, &write, FeatureFlags::DEFAULT)?
        else {
            unreachable!()
        };
        // Put the head and middle in the state immediately before publication.
        let (stage, publish) = image.packets(ChainId(1), route.epoch, &id)?;
        for &peer in &route.peers[..2] {
            let packet = stage.clone();
            dispatch(Arc::downgrade(&session.gate), peer, move |r| {
                r.handle(packet)
            })
            .await?;
        }
        let (started, start) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        let writer = tokio::spawn(dispatch(
            Arc::downgrade(&session.gate),
            route.peers[2],
            move |r| {
                started.send(()).unwrap();
                blocked.blocking_recv().unwrap();
                r.handle(publish)
            },
        ));
        start.await.unwrap();
        // Dropping the RPC detaches an already-running blocking worker.
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        let mut retiring = std::pin::pin!(session.retire());
        tokio::select! {
            biased;
            _ = &mut retiring => panic!("admitted operation escaped the barrier"),
            _ = std::future::ready(()) => {}
        }
        let read = Request::Read.packet(ChainId(1), route.epoch, &id, 3)?;
        let delayed = read.clone();
        let mut late = std::pin::pin!(dispatch(Arc::downgrade(&session.gate), head, move |r| r
            .handle(delayed)));
        tokio::select! {
            biased;
            _ = &mut late => panic!("new admission overtook a queued barrier"),
            _ = std::future::ready(()) => {}
        }
        release.send(()).unwrap();
        retiring.await?;
        assert!(disks[&route.peers[2]].get(&id).is_ok());
        assert_eq!(late.await.unwrap_err().code(), StatusCode::Unavailable);
        assert_eq!(
            session.chain.read(head, &id).await.unwrap_err().code(),
            StatusCode::Unavailable
        );

        let recovery = Session::start(&disks, route).await?;
        recovery.chain.recover(&id).await?;
        assert_eq!(recovery.chain.verify().await?, 1);
        recovery.retire().await?;
        let next = route.rotate(&dir.0, ChainVersion(1))?;
        let active = Session::start(&disks, next).await?;
        for packet in [read, stage] {
            let stale = dispatch(Arc::downgrade(&active.gate), head, move |r| {
                r.handle(packet)
            })
            .await
            .unwrap_err();
            assert_eq!(stale.code(), StatusCode::VersionMismatch);
        }
        assert_eq!(
            active
                .chain
                .update(&id, req, write, FeatureFlags::DEFAULT)
                .await?
                .get(),
            1
        );
        for peer in next.peers {
            assert_eq!(active.chain.read(peer, &id).await?.unwrap(), "committed");
        }
        Ok(())
    }
}
