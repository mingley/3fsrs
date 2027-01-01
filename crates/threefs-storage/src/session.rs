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

use crate::forward::{self, Load, Successor};
use crate::health::Health;
use crate::replica::Answer;
use crate::wire::Request;
use crate::{Chain, LocalRoute, Replica};

/// Connections from the coordinator to each member. The second one is idle
/// and without receive buffers until enough bulk calls overlap.
const CONNECTIONS: usize = 2;

pub(crate) type Disks = BTreeMap<NodeId, Arc<ChunkEngine>>;
pub(crate) type Members = BTreeMap<NodeId, Replica>;
pub(crate) type Gate = RwLock<Option<Members>>;
pub(crate) type Admitted = OwnedRwLockReadGuard<Option<Members>>;

fn retired() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::Unavailable,
        "storage session retired, reopen the chain",
    )
}

async fn admit(gate: Weak<Gate>) -> Result<Admitted> {
    let admitted = gate.upgrade().ok_or_else(retired)?.read_owned().await;
    if admitted.is_none() {
        return Err(retired());
    }
    Ok(admitted)
}

/// Like [`serve`], with blocking work under the watch of one disk.
pub(crate) async fn serve_watched(
    gate: Weak<Gate>,
    node: NodeId,
    packet: MessagePacket,
    disk: &Arc<Health>,
) -> Result<MessagePacket> {
    let admitted = admit(gate.clone()).await?;
    // Memory still answers queries when the disk is lost, but takes no changes.
    if Request::is_commit(&packet)
        && let Some(error) = disk.failure()
    {
        return Err(error);
    }
    if let Some(reply) = resident(&admitted, node, &packet) {
        return reply;
    }
    let (admitted, packet) = if Replica::tries_direct(&packet) {
        // The watch owns admission until the read ends, even if this call is
        // dropped, exactly as a blocking thread does.
        let read = async move {
            let reply = direct(&admitted, node, &packet).await;
            (admitted, packet, reply)
        };
        let (admitted, packet, reply) = disk.watch(read).await?;
        if let Some(reply) = reply {
            return Ok(reply);
        }
        (admitted, packet)
    } else {
        (admitted, packet)
    };
    let admitted = match together(admitted, node, &packet, Some(disk)) {
        Ok(joined) => {
            let served = tokio::select! {
                biased;
                error = disk.failed() => Err(error),
                answer = joined => answer,
            };
            if let Some(reply) = served? {
                return reply;
            }
            admit(gate).await?
        }
        Err(admitted) => admitted,
    };
    disk.run(move || with_member(&admitted, node, |r| r.handle(packet)))
        .await
}

fn resident(
    admitted: &Option<Members>,
    node: NodeId,
    packet: &MessagePacket,
) -> Option<Result<MessagePacket>> {
    admitted.as_ref()?.get(&node)?.handle_resident(packet)
}

async fn direct(
    admitted: &Option<Members>,
    node: NodeId,
    packet: &MessagePacket,
) -> Option<MessagePacket> {
    admitted.as_ref()?.get(&node)?.handle_direct(packet).await
}

/// Hand the request to a thread that serves others too, or give admission back.
fn together(
    admitted: Admitted,
    node: NodeId,
    packet: &MessagePacket,
    disk: Option<&Arc<Health>>,
) -> std::result::Result<impl Future<Output = Result<Answer>> + use<>, Admitted> {
    let lanes = admitted
        .as_ref()
        .and_then(|m| m.get(&node))
        .map(Replica::lanes);
    let (Some(kind), Some(lanes)) = (Replica::kind(packet), lanes) else {
        return Err(admitted);
    };
    let lanes = lanes.clone();
    Ok(lanes.join(kind, admitted, node, packet.clone(), disk))
}

fn with_member<T>(
    admitted: &Option<Members>,
    node: NodeId,
    task: impl FnOnce(&Replica) -> Result<T>,
) -> Result<T> {
    let replica = admitted.as_ref().and_then(|m| m.get(&node));
    task(replica.ok_or_else(retired)?)
}

/// Serve one packet. Requests answered from memory stay on this worker.
/// Two thread handoffs would cost more than the whole lookup.
pub(crate) async fn serve(
    gate: Weak<Gate>,
    node: NodeId,
    packet: MessagePacket,
) -> Result<MessagePacket> {
    let admitted = admit(gate.clone()).await?;
    if let Some(reply) = resident(&admitted, node, &packet) {
        return reply;
    }
    if let Some(reply) = direct(&admitted, node, &packet).await {
        return Ok(reply);
    }
    let admitted = match together(admitted, node, &packet, None) {
        Ok(joined) => match joined.await? {
            Some(reply) => return reply,
            None => admit(gate).await?,
        },
        Err(admitted) => admitted,
    };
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
    admitted: Admitted,
    node: NodeId,
    task: impl FnOnce(&Replica) -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(move || with_member(&admitted, node, task))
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
        let mut forwards = None;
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
            let (endpoint, server) =
                TcpServer::pair_many(NodeId(4), node, CONNECTIONS, handler.clone()).await?;
            endpoints.push(endpoint);
            servers.push(server);
            if i == 0 {
                // A forward holds its slots for the whole trip along the
                // chain. Give it a connection of its own, so that neither
                // these slots nor large images delay reads at the head.
                let (transport, server) = TcpServer::pair(NodeId(4), node, handler).await?;
                forwards = Some(transport);
                servers.push(server);
                break;
            }
            let (transport, server) = TcpServer::pair(route.peers[i - 1], node, handler).await?;
            servers.push(server);
            next = Some(Successor {
                peer: node,
                tail: node == route.peers[2],
                early: (i == 1).then(Load::default),
                transport,
            });
        }
        let mut mesh = TcpMesh::from_connections(endpoints)?;
        if let Some(forwards) = forwards {
            mesh = mesh.with_reserved(forwards, Request::is_forward)?;
        }
        Ok(Self {
            chain: Chain::new(ChainId(1), route.epoch, route.peers.to_vec(), mesh)?
                .with_forwarding(),
            gate,
            _servers: servers,
        })
    }

    /// The writer drains all admitted handlers. Those of every connection go
    /// through this one gate. Tokio queues future readers behind it. A delayed
    /// frame on this session can never join the next one.
    pub(crate) async fn retire(&self) -> Result<()> {
        self.gate.write().await.take().ok_or_else(retired)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Mutation, RequestId, value};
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

    fn prepare(name: &str) -> Result<(Scratch, Disks, LocalRoute)> {
        let dir = Scratch(std::env::temp_dir().join(format!("{name}-{}", std::process::id())));
        fs::create_dir(&dir.0)?;
        fs::write(dir.0.join("chain.lock"), b"3fsrs-local-chain-v1\n")?;
        let mut disks = Disks::new();
        for id in 1..=3 {
            let engine = ChunkEngine::open(&dir.0.join(id.to_string()))?;
            disks.insert(NodeId(id), Arc::new(engine));
        }
        let route = LocalRoute::load(&dir.0, None)?;
        Ok((dir, disks, route))
    }

    fn key(lane: u16) -> ChunkId {
        ChunkId::new(lane.to_be_bytes())
    }

    async fn overwrite(chain: &Chain<TcpMesh>, lane: u16, sequence: u32) -> Result<u32> {
        let req = RequestId {
            client: ClientId(1),
            channel: ChannelId(lane),
            sequence: ChannelSeqNum(sequence.into()),
        };
        let op = Mutation::Write {
            offset: 0,
            data: vec![sequence as u8; 60_000].into(),
        };
        let id = key(lane);
        let version = chain.update(&id, req, op, FeatureFlags::DEFAULT).await?;
        Ok(version.get())
    }

    /// Bulk reads and writes occupy all connections when the session retires.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn retirement_fences_every_connection_under_load() -> Result<()> {
        const LANES: u16 = 24;
        let (_dir, disks, route) = prepare("lanes")?;
        let session = Arc::new(Session::start(&disks, route).await?);
        for lane in 0..LANES {
            assert_eq!(overwrite(&session.chain, lane, 1).await?, 1);
        }
        let mut tasks = tokio::task::JoinSet::new();
        for lane in 0..LANES {
            let writer = Arc::clone(&session);
            tasks.spawn(async move {
                let mut acknowledged = 1;
                loop {
                    match overwrite(&writer.chain, lane, acknowledged + 1).await {
                        Ok(_) => acknowledged += 1,
                        Err(error) => return (Some((lane, acknowledged)), error),
                    }
                }
            });
            let reader = Arc::clone(&session);
            tasks.spawn(async move {
                loop {
                    let at = NodeId(u32::from(lane) % 3 + 1);
                    if let Err(error) = reader.chain.read(at, &key(lane)).await {
                        return (None, error);
                    }
                }
            });
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        session.retire().await?;
        let state = || {
            let page = |disk: &Arc<ChunkEngine>| disk.sync_page(&[], None, 256, 1 << 20);
            disks
                .values()
                .map(|disk| Ok(format!("{:?}", page(disk)?.entries)))
                .collect::<Result<Vec<_>>>()
        };
        // Delayed frames keep arriving on all connections but change nothing.
        let fenced = state()?;
        let mut acknowledged = BTreeMap::new();
        while let Some(result) = tasks.join_next().await {
            let (last, error) = result.expect("load task panicked");
            assert_eq!(error.code(), StatusCode::Unavailable);
            acknowledged.extend(last);
        }
        assert_eq!(state()?, fenced);

        let recovery = Session::start(&disks, route).await?;
        for lane in 0..LANES {
            recovery.chain.recover(&key(lane)).await?;
            // The write in flight at the fence may or may not have a record.
            let next = acknowledged[&lane] + 1;
            assert_eq!(overwrite(&recovery.chain, lane, next).await?, next);
        }
        assert_eq!(recovery.chain.verify().await?, usize::from(LANES));
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_rpc_cannot_cross_an_epoch_transition() -> Result<()> {
        let (dir, disks, route) = prepare("fence")?;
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
