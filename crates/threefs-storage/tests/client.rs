//! The client against scripted servers, to observe every attempt.

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, FeatureFlags, NodeId, PublicTargetState, Result,
    RoutingInfoVersion, StatusCode, TargetId, ThreeFsError,
};
use threefs_net::TcpServer;
use threefs_proto::services::{
    ChainEpoch, ChunkUpdated, ChunksRead, ReadChunks, RpcRequest, UpdateTag, WriteChunk,
};
use threefs_storage::{ChainRoute, ClientConfig, Member, RouteSource, Snapshot, StorageClient};

const CHAIN: ChainId = ChainId(1);
const BUDGET: Duration = Duration::from_secs(20);

struct Routes(Mutex<Arc<Snapshot>>);

impl RouteSource for Routes {
    async fn snapshot(&self) -> Result<Arc<Snapshot>> {
        Ok(Arc::clone(&self.0.lock().unwrap()))
    }
}

impl Routes {
    fn set(&self, version: u32, nodes: &[(u32, SocketAddr)]) {
        let member = |&(node, addr): &(u32, SocketAddr)| Member {
            target: TargetId(node.into()),
            node: NodeId(node),
            state: PublicTargetState::Serving,
            disabled: false,
            enabled: Default::default(),
            client: addr,
            peer: addr,
        };
        let route = ChainRoute {
            version: ChainVersion(version),
            members: nodes.iter().map(member).collect(),
        };
        *self.0.lock().unwrap() = Arc::new(Snapshot {
            cluster: 1,
            version: RoutingInfoVersion(version.into()),
            chains: BTreeMap::from([(CHAIN, route)]),
        });
    }
}

#[derive(Default)]
struct Script {
    /// Answers in this order, then succeeds.
    failures: Mutex<VecDeque<StatusCode>>,
    seen: Mutex<Vec<(u32, u32, Option<UpdateTag>)>>,
}

async fn server(node: u32, script: &Arc<Script>) -> Result<TcpServer> {
    let script = Arc::clone(script);
    TcpServer::bind(([127, 0, 0, 1], 0).into(), move |packet| {
        let script = Arc::clone(&script);
        async move {
            let write = WriteChunk::decode_request(&packet).ok();
            let version = match &write {
                Some(write) => write.at.version,
                None => ReadChunks::decode_request(&packet)?.at.version,
            };
            let tag = write.as_ref().map(|write| write.tag.clone());
            let entry = (node, version.get(), tag);
            script.seen.lock().unwrap().push(entry);
            let failure = script.failures.lock().unwrap().pop_front();
            match failure {
                // A server that hangs instead of answering.
                Some(StatusCode::TimedOut) => std::future::pending().await,
                Some(code) => Err(ThreeFsError::new(code, "scripted")),
                None if write.is_some() => {
                    let version = ChunkVer(node);
                    WriteChunk::encode_response(&packet, Ok(ChunkUpdated { version }))
                }
                None => ReadChunks::encode_response(&packet, Ok(ChunksRead { values: vec![] })),
            }
        }
    })
    .await
}

struct Setup {
    script: Arc<Script>,
    routes: Arc<Routes>,
    client: StorageClient<Routes>,
    servers: Vec<TcpServer>,
}

impl Setup {
    async fn new(nodes: u32) -> Result<Self> {
        let script = Arc::new(Script::default());
        let mut servers = Vec::new();
        for node in 1..=nodes {
            servers.push(server(node, &script).await?);
        }
        let routes = Arc::new(Routes(Mutex::default()));
        let config = ClientConfig {
            attempt: Duration::from_millis(300),
            ..ClientConfig::default()
        };
        let setup = Self {
            client: StorageClient::new(Arc::clone(&routes), config)?,
            script,
            routes,
            servers,
        };
        setup.routes.set(1, &setup.nodes());
        Ok(setup)
    }

    fn nodes(&self) -> Vec<(u32, SocketAddr)> {
        (1..)
            .zip(&self.servers)
            .map(|(node, server)| (node, server.local_addr()))
            .collect()
    }

    /// Returns once the server answers nobody any more.
    async fn stop(&mut self, index: usize) {
        let route = self.routes.snapshot().await.unwrap().chains[&CHAIN].clone();
        let mut request = read();
        request.at.version = route.version;
        drop(self.servers.remove(index));
        // Its open connections end a moment after the drop.
        let end = tokio::time::Instant::now() + BUDGET;
        let gone = route.serving().nth(index).expect("a member");
        while self.client.ask(gone, &request, BUDGET).await.is_ok() {
            assert!(tokio::time::Instant::now() < end, "still answers");
            tokio::task::yield_now().await;
        }
        self.fail([]);
    }

    /// The result while every attempt is refused. On a busy machine the last
    /// attempt may still wait for its answer when the time is over.
    async fn never_admitted(&self, write: WriteChunk) -> Option<StatusCode> {
        let budget = |turn| Duration::from_millis(100_u64 << turn);
        for turn in 0..4 {
            let refused = code(self.client.call(write.clone(), budget(turn)).await);
            if refused != Some(StatusCode::TimedOut) {
                return refused;
            }
        }
        Some(StatusCode::TimedOut)
    }

    fn fail(&self, codes: impl IntoIterator<Item = StatusCode>) {
        self.script.seen.lock().unwrap().clear();
        *self.script.failures.lock().unwrap() = codes.into_iter().collect();
    }

    fn write(&self, chain: ChainId) -> Result<WriteChunk> {
        Ok(WriteChunk {
            at: at(chain),
            chunk: ChunkId::new(b"k"),
            tag: self.client.lane()?.tag(),
            flags: 0,
            offset: 0,
            data: "x".into(),
        })
    }

    fn seen(&self) -> Vec<(u32, u32)> {
        let seen = self.script.seen.lock().unwrap();
        seen.iter().map(|entry| (entry.0, entry.1)).collect()
    }
}

fn at(chain: ChainId) -> ChainEpoch {
    ChainEpoch {
        chain,
        version: ChainVersion(0),
    }
}

fn read() -> ReadChunks {
    ReadChunks {
        at: at(CHAIN),
        ranges: vec![],
    }
}

fn code<T>(result: Result<T>) -> Option<StatusCode> {
    result.err().map(|error| error.code())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutations_keep_their_tag_and_follow_the_head() -> Result<()> {
    use StatusCode::{PreconditionFailed, TimedOut, Unavailable, VersionMismatch};
    let mut setup = Setup::new(3).await?;
    setup.fail([VersionMismatch, Unavailable, TimedOut]);
    let request = setup.write(CHAIN)?;
    let tag = request.tag.clone();
    assert_eq!(setup.client.call(request, BUDGET).await?.version.get(), 1);
    assert_eq!(setup.seen(), [(1, 1); 4]);
    let seen = setup.script.seen.lock().unwrap().clone();
    assert!(seen.iter().all(|entry| entry.2.as_ref() == Some(&tag)));

    // The head is gone. Another one takes over during the retries.
    let nodes = setup.nodes();
    setup.stop(0).await;
    let routes = Arc::clone(&setup.routes);
    let failover = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        routes.set(2, &nodes[1..]);
    };
    let (reply, ()) = tokio::join!(setup.client.call(setup.write(CHAIN)?, BUDGET), failover);
    assert_eq!(reply?.version.get(), 2);
    assert_eq!(setup.seen(), [(2, 2)]);

    // Only an outcome that is certain is reported as such.
    setup.fail([PreconditionFailed]);
    let refused = setup.client.call(setup.write(CHAIN)?, BUDGET).await;
    assert_eq!(code(refused), Some(PreconditionFailed));
    setup.fail([TimedOut, PreconditionFailed]);
    let unknown = setup.client.call(setup.write(CHAIN)?, BUDGET).await;
    assert_eq!(code(unknown), Some(TimedOut));
    setup.fail([StatusCode::NoSpace, StatusCode::NoSpace]);
    let full = setup.client.call(setup.write(CHAIN)?, BUDGET).await;
    assert_eq!(code(full), Some(StatusCode::NoSpace));
    setup.fail([VersionMismatch; 1000]);
    assert_eq!(
        setup.never_admitted(setup.write(CHAIN)?).await,
        Some(Unavailable)
    );
    setup.fail([]);
    let absent = setup.client.call(setup.write(ChainId(9))?, BUDGET).await;
    assert_eq!(code(absent), Some(StatusCode::NotFound));
    assert!(setup.seen().is_empty());
    Ok(())
}

/// Without a receipt, a repetition could apply twice or fail its own guard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutations_without_a_receipt_stop_once_their_outcome_is_unknown() -> Result<()> {
    let setup = Setup::new(1).await?;
    let mut write = setup.write(CHAIN)?;
    write.flags = FeatureFlags::SKIP_DEDUPLICATION.bits();
    for lost in [StatusCode::Unavailable, StatusCode::TimedOut] {
        setup.fail([lost]);
        let result = setup.client.call(write.clone(), BUDGET).await;
        assert_eq!(code(result), Some(StatusCode::TimedOut));
        assert_eq!(setup.script.seen.lock().unwrap().len(), 1);
    }
    // A refused chain version certainly had no effect.
    use StatusCode::{NotAdmitted, Unavailable, VersionMismatch};
    setup.fail([VersionMismatch, NotAdmitted, NotAdmitted]);
    setup.client.call(write.clone(), BUDGET).await?;
    assert_eq!(setup.script.seen.lock().unwrap().len(), 4);
    setup.fail([NotAdmitted; 1000]);
    assert_eq!(setup.never_admitted(write.clone()).await, Some(Unavailable));
    // A refusal says nothing about an earlier attempt.
    setup.fail([NotAdmitted, Unavailable, NotAdmitted]);
    let lost = setup.client.call(write, BUDGET).await;
    assert_eq!(code(lost), Some(StatusCode::TimedOut));
    assert_eq!(setup.script.seen.lock().unwrap().len(), 2);
    let with_receipt = setup.write(CHAIN)?;
    setup.fail([Unavailable]);
    setup
        .script
        .failures
        .lock()
        .unwrap()
        .extend([NotAdmitted; 1000]);
    let lost = setup
        .client
        .call(with_receipt, Duration::from_millis(100))
        .await;
    assert_eq!(code(lost), Some(StatusCode::TimedOut));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reads_use_all_replicas_and_avoid_those_that_fail() -> Result<()> {
    let setup = Setup::new(3).await?;
    for _ in 0..6 {
        setup.client.call(read(), BUDGET).await?;
    }
    let mut seen = setup.seen();
    seen.sort_unstable();
    assert_eq!(seen, [(1, 1), (1, 1), (2, 1), (2, 1), (3, 1), (3, 1)]);

    // Each of these moves on to another replica.
    use StatusCode::{ChecksumMismatch, Internal, NotFound, TimedOut, Unavailable};
    for failure in [Unavailable, TimedOut] {
        setup.fail([failure]);
        setup.client.call(read(), BUDGET).await?;
        let seen = setup.seen();
        assert_eq!(seen.len(), 2);
        assert_ne!(seen[0], seen[1]);
    }
    setup.fail([ChecksumMismatch, Internal, Internal]);
    let damaged = setup.client.call(read(), BUDGET).await;
    assert_eq!(code(damaged), Some(Internal));
    assert_eq!(setup.seen().len(), 3);
    setup.fail([NotFound]);
    assert_eq!(
        code(setup.client.call(read(), BUDGET).await),
        Some(NotFound)
    );
    Ok(())
}

#[tokio::test]
async fn lanes_are_exclusive_and_reused_with_increasing_sequences() -> Result<()> {
    let setup = Setup::new(1).await?;
    let (first, second) = (setup.client.lane()?, setup.client.lane()?);
    let (a, b, c) = (first.tag(), first.tag(), second.tag());
    assert_eq!(a.channel, b.channel);
    assert_ne!(a.channel, c.channel);
    assert!(a.sequence < b.sequence);
    drop(first);
    let again = setup.client.lane()?.tag();
    assert_eq!(again.channel, a.channel);
    assert!(again.sequence > b.sequence);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_to_one_replica_goes_nowhere_else() -> Result<()> {
    use StatusCode::{Unavailable, VersionMismatch};
    let mut setup = Setup::new(3).await?;
    let route = setup.routes.snapshot().await?.chains[&CHAIN].clone();
    let mut request = read();
    request.at.version = route.version;
    for member in route.serving() {
        setup.client.ask(member, &request, BUDGET).await?;
        assert_eq!(setup.seen(), [(member.node.get(), 1)]);
        for failure in [Unavailable, VersionMismatch] {
            setup.fail([failure]);
            let refused = setup.client.ask(member, &request, BUDGET).await;
            assert_eq!(code(refused), Some(failure));
            assert_eq!(setup.seen(), [(member.node.get(), 1)]);
        }
        setup.fail([]);
    }
    setup.stop(1).await;
    let gone = route.serving().nth(1).expect("three members");
    let refused = setup.client.ask(gone, &request, BUDGET).await;
    assert_eq!(code(refused), Some(Unavailable));
    assert!(setup.seen().is_empty());
    Ok(())
}
