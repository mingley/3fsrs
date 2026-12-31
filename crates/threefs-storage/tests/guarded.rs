//! Guards, seals and listings on a three-member chain with disk-backed
//! replicas, including a lost request or reply at every RPC of an update.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError, Uid,
};
use threefs_net::{Clock, SimNetwork, SimTransport, Transport};
use threefs_proto::MessagePacket;
use threefs_storage::{
    Chain, Content, Dispatcher, EntryState, Guard, ListPage, ListQuery, MAX_LIST_ROWS, Mutation,
    ReadRange, Replica, RequestId, Versioned,
};

const HEAD: NodeId = NodeId(1);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [HEAD, NodeId(2), TAIL];
const NEVER: usize = usize::MAX;

/// Loses either the request or the reply of one call, counted from zero.
struct Lossy {
    inner: SimTransport,
    calls: Arc<AtomicUsize>,
    lose: Arc<(AtomicUsize, AtomicUsize)>,
}

impl Clock for Lossy {
    fn now_micros(&self) -> u64 {
        self.inner.now_micros()
    }
}

impl Transport for Lossy {
    fn local_node(&self) -> NodeId {
        self.inner.local_node()
    }

    async fn call(&self, to: NodeId, msg: MessagePacket) -> Result<MessagePacket> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        let lost = || Err(ThreeFsError::new(StatusCode::TimedOut, "injected loss"));
        if n == self.lose.0.load(Ordering::SeqCst) {
            return lost();
        }
        let reply = self.inner.call(to, msg).await?;
        if n == self.lose.1.load(Ordering::SeqCst) {
            return lost();
        }
        Ok(reply)
    }
}

struct Cluster {
    root: PathBuf,
    net: SimNetwork,
    chain: Chain<Lossy>,
    calls: Arc<AtomicUsize>,
    lose: Arc<(AtomicUsize, AtomicUsize)>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in PEERS {
            let _ = self.net.crash(node);
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn request(client: u128, sequence: u64) -> RequestId {
    RequestId {
        client: ClientId(client),
        channel: ChannelId(1),
        sequence: ChannelSeqNum(sequence),
    }
}

impl Cluster {
    fn new(name: &str, regions: u32) -> Result<Self> {
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("guarded-{name}-{}", std::process::id()));
        fs::create_dir(&root)?;
        let net = SimNetwork::new(11, Default::default())?;
        for node in PEERS {
            let config = EngineConfig {
                max_chunk: 1 << 15,
                regions,
            };
            let engine = ChunkEngine::open_with_config(&root.join(node.get().to_string()), config)?;
            let replica = Replica::new(Arc::new(engine), ChainId(1), ChainVersion(1), node == TAIL);
            net.bind(node, move |msg| replica.handle(msg))?;
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let lose = Arc::new((AtomicUsize::new(NEVER), AtomicUsize::new(NEVER)));
        let transport = Lossy {
            inner: net.bind(NodeId(9), |_| Err(ThreeFsError::unimplemented("client")))?,
            calls: calls.clone(),
            lose: lose.clone(),
        };
        Ok(Self {
            root,
            chain: Chain::new(ChainId(1), ChainVersion(1), PEERS.to_vec(), transport)?,
            net,
            calls,
            lose,
        })
    }

    fn arm(&self, call: usize, reply: bool) {
        self.calls.store(0, Ordering::SeqCst);
        let slot = if reply { &self.lose.1 } else { &self.lose.0 };
        slot.store(call, Ordering::SeqCst);
    }

    fn disarm(&self) {
        self.lose.0.store(NEVER, Ordering::SeqCst);
        self.lose.1.store(NEVER, Ordering::SeqCst);
    }

    async fn update(
        &self,
        id: &ChunkId,
        request: RequestId,
        guard: Guard,
        op: Mutation,
    ) -> Result<ChunkVer> {
        self.chain
            .update_if(id, request, guard, op, FeatureFlags::DEFAULT)
            .await
    }

    async fn page(&self, at: NodeId, after: Option<ChunkId>, tombstones: bool) -> Result<ListPage> {
        let query = ListQuery {
            prefix: Bytes::new(),
            after,
            limit: MAX_LIST_ROWS,
            tombstones,
            reverse: false,
            peek: None,
        };
        self.chain.list(at, &query).await
    }
}

fn at(version: u32) -> Guard {
    Guard::Version(ChunkVer(version))
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> StatusCode {
    result.unwrap_err().code()
}

#[tokio::test]
async fn a_lost_message_at_any_rpc_never_breaks_a_guarded_update() -> Result<()> {
    let c = Cluster::new("cuts", 17)?;
    let mut key = 0_u16;
    // Inspect, two stages, publish and two commits.
    const CALLS: usize = 6;
    const PUBLISH: usize = 3;
    let old = Versioned {
        version: ChunkVer(1),
        content: Content::Data("old".into()),
    };
    for (op, content) in [
        (Mutation::Put("new".into()), Content::Data("new".into())),
        (
            Mutation::Seal("stub".into()),
            Content::Sealed("stub".into()),
        ),
        (Mutation::Remove, Content::Absent),
    ] {
        let new = Versioned {
            version: ChunkVer(2),
            content,
        };
        for call in 0..CALLS {
            for reply in [false, true] {
                // Who acts first after the failure: the original caller, or a
                // competitor that read the same version.
                for contended in [false, true] {
                    let case = format!("{op:?} call={call} reply={reply} contended={contended}");
                    key += 1;
                    let id = ChunkId::new(key.to_be_bytes());
                    c.update(
                        &id,
                        request(1, 1),
                        Guard::Absent,
                        Mutation::Put("old".into()),
                    )
                    .await?;
                    c.arm(call, reply);
                    let lost = c.update(&id, request(1, 2), at(1), op.clone()).await;
                    assert_eq!(code(lost), StatusCode::TimedOut, "{case}");
                    c.disarm();

                    let published = call > PUBLISH || (call == PUBLISH && reply);
                    let visible = if published { &new } else { &old };
                    let state = match &visible.content {
                        Content::Absent => EntryState::Removed,
                        Content::Data(data) => EntryState::Live(data.len() as u32),
                        Content::Sealed(descriptor) => EntryState::Sealed(descriptor.clone()),
                    };
                    for node in PEERS {
                        let seen = c.chain.read_versioned(node, &id).await?;
                        assert_eq!(&seen, visible, "{case}");
                        let before = ChunkId::new((key - 1).to_be_bytes());
                        let page = c.page(node, Some(before), true).await?;
                        assert_eq!(page.entries.len(), 1, "{case}");
                        assert_eq!(page.entries[0].version, visible.version, "{case}");
                        assert_eq!(page.entries[0].state, state, "{case}");
                    }

                    // An intent on the head wins, as the next writer finishes it.
                    let staged = call > 1 || (call == 1 && reply);
                    if contended {
                        let rival = c
                            .update(&id, request(2, 1), at(1), Mutation::Put("rival".into()))
                            .await;
                        if staged {
                            assert_eq!(code(rival), StatusCode::PreconditionFailed, "{case}");
                        } else {
                            assert_eq!(rival?, ChunkVer(2), "{case}");
                        }
                    }
                    for _ in 0..2 {
                        let retry = c.update(&id, request(1, 2), at(1), op.clone()).await;
                        if contended && !staged {
                            assert_eq!(code(retry), StatusCode::PreconditionFailed, "{case}");
                        } else {
                            assert_eq!(retry?, ChunkVer(2), "{case}");
                            for node in PEERS {
                                assert_eq!(c.chain.read_versioned(node, &id).await?, new);
                            }
                        }
                    }
                }
            }
        }
    }
    // One more call would not have been part of the update.
    let id = ChunkId::new(b"last".as_slice());
    c.arm(CALLS, false);
    c.update(&id, request(1, 1), at(0), Mutation::Seal("x".into()))
        .await?;
    c.disarm();
    assert_eq!(c.chain.verify().await?, usize::from(key) + 1);
    Ok(())
}

#[tokio::test]
async fn plain_operations_reject_a_sealed_key_and_versioned_reads_describe_it() -> Result<()> {
    let c = Cluster::new("sealed", 9)?;
    let ids: Vec<_> = [b"data", b"none", b"stub", b"tomb"]
        .into_iter()
        .map(|id| ChunkId::new(id.as_slice()))
        .collect();
    let any = Guard::Any;
    c.update(
        &ids[0],
        request(1, 1),
        any,
        Mutation::Put("0123456789".into()),
    )
    .await?;
    // Replacing a longer value drops its suffix.
    c.update(&ids[0], request(1, 2), any, Mutation::Put("01234".into()))
        .await?;
    c.update(&ids[2], request(1, 1), any, Mutation::Seal("stub".into()))
        .await?;
    c.update(&ids[3], request(1, 1), at(0), Mutation::Remove)
        .await?;
    let ranges: Vec<_> = ids
        .iter()
        .map(|id| ReadRange {
            id: id.clone(),
            offset: 3,
            len: 4,
        })
        .collect();
    let versioned = |version, content| Versioned {
        version: ChunkVer(version),
        content,
    };
    let stub = versioned(1, Content::Sealed("stub".into()));
    let expected = vec![
        versioned(2, Content::Data("34".into())),
        versioned(0, Content::Absent),
        stub.clone(),
        versioned(1, Content::Absent),
    ];
    let dispatcher = Dispatcher::new(&c.chain, 1, 1 << 20, 4, 4)?;
    for node in PEERS {
        assert_eq!(c.chain.read_versioned(node, &ids[2]).await?, stub);
        assert_eq!(
            dispatcher.read_versioned(Uid(1), node, &ids[2], 1).await?,
            stub
        );
        assert_eq!(c.chain.read_batch_versioned(node, &ranges).await?, expected);
        assert_eq!(
            dispatcher
                .read_batch_versioned(Uid(1), node, &ranges)
                .await?,
            expected
        );
        assert_eq!(
            code(c.chain.read(node, &ids[2]).await),
            StatusCode::InvalidArgument
        );
        assert_eq!(
            code(c.chain.read_batch(node, &ranges).await),
            StatusCode::InvalidArgument
        );
        assert_eq!(
            c.chain.read_batch(node, &ranges[..2]).await?,
            [Some("34".into()), None]
        );
    }
    for op in [
        Mutation::Write {
            offset: 0,
            data: "covers the descriptor".into(),
        },
        Mutation::Truncate(0),
        Mutation::Extend(9),
    ] {
        let result = c.update(&ids[2], request(1, 2), any, op).await;
        assert_eq!(code(result), StatusCode::InvalidArgument);
    }
    let put = Mutation::Put("back".into());
    let version = dispatcher
        .update_if(
            Uid(1),
            &ids[2],
            request(1, 2),
            at(1),
            put,
            FeatureFlags::DEFAULT,
        )
        .await?;
    assert_eq!(version, ChunkVer(2));
    assert_eq!(c.chain.read(HEAD, &ids[2]).await?.unwrap(), "back");
    assert_eq!(c.chain.verify().await?, 3);
    Ok(())
}

#[tokio::test]
async fn a_dirty_page_shows_committed_versions_only() -> Result<()> {
    let c = Cluster::new("dirty", 9)?;
    let key = |k: u8| ChunkId::new([k]);
    let put = |data: &'static str| Mutation::Put(data.into());
    for k in [1, 2] {
        c.update(&key(k), request(1, 1), Guard::Any, put("a"))
            .await?;
    }
    // Stop key two just before publication, then a new key three as well.
    // Finally stop key four just after its first publication.
    for (k, sequence, call, reply) in [(2, 2, 3, false), (3, 1, 3, false), (4, 1, 3, true)] {
        c.arm(call, reply);
        let lost = c
            .update(&key(k), request(1, sequence), Guard::Any, put("longer"))
            .await;
        assert_eq!(code(lost), StatusCode::TimedOut);
        c.disarm();
    }
    let row = |k, version, len| (key(k), ChunkVer(version), EntryState::Live(len));
    let rows = |page: ListPage| {
        assert!(page.next.is_none());
        page.entries
            .into_iter()
            .map(|e| (e.id, e.version, e.state))
            .collect::<Vec<_>>()
    };
    for node in PEERS {
        assert_eq!(
            rows(c.page(node, None, false).await?),
            [row(1, 1, 1), row(2, 1, 1), row(4, 1, 6)]
        );
    }
    // A clean page does not need the tail. A dirty one cannot do without it.
    c.net.partition(NodeId(9), TAIL);
    let mut query = ListQuery {
        prefix: Bytes::new(),
        after: None,
        limit: 1,
        tombstones: false,
        reverse: false,
        peek: None,
    };
    let page = c.chain.list(HEAD, &query).await?;
    assert_eq!(page.entries[0].id, key(1));
    query.after = page.next;
    assert_eq!(query.after, Some(key(1)));
    assert_eq!(code(c.chain.list(HEAD, &query).await), StatusCode::TimedOut);
    c.net.heal(NodeId(9), TAIL);
    for k in 2..=4 {
        c.chain.recover(&key(k)).await?;
    }
    for node in PEERS {
        assert_eq!(
            rows(c.page(node, None, false).await?),
            [row(1, 1, 1), row(2, 2, 6), row(3, 1, 6), row(4, 1, 6)]
        );
    }
    Ok(())
}

#[tokio::test]
async fn long_runs_of_tombstones_still_make_progress() -> Result<()> {
    const REMOVED: u16 = 600;
    let c = Cluster::new("tombstones", 33)?;
    let key = |n: u16| ChunkId::new([b"p".as_slice(), &n.to_be_bytes()].concat());
    for n in 0..REMOVED {
        c.update(&key(n), request(1, 1), at(0), Mutation::Remove)
            .await?;
    }
    let live = [
        ChunkId::new(b"o".as_slice()),
        key(REMOVED),
        ChunkId::new(b"q".as_slice()),
    ];
    for id in &live {
        c.update(id, request(1, 1), Guard::Absent, Mutation::Put("v".into()))
            .await?;
    }
    for (tombstones, limit, pages) in [
        (false, MAX_LIST_ROWS, vec![0, 0, 1]),
        (false, 1, vec![0, 0, 1]),
        (true, MAX_LIST_ROWS, vec![256, 256, 89]),
    ] {
        for node in [HEAD, TAIL] {
            let mut query = ListQuery {
                prefix: "p".into(),
                after: None,
                limit,
                tombstones,
                reverse: false,
                peek: None,
            };
            let mut sizes = Vec::new();
            let mut seen = Vec::new();
            loop {
                let page = c.chain.list(node, &query).await?;
                sizes.push(page.entries.len());
                seen.extend(page.entries.into_iter().map(|row| row.id));
                query.after = page.next;
                if query.after.is_none() {
                    break;
                }
            }
            assert_eq!(sizes, pages);
            if tombstones {
                assert_eq!(seen, (0..=REMOVED).map(key).collect::<Vec<_>>());
            } else {
                assert_eq!(seen, live[1..2]);
            }
        }
    }
    let query = |prefix: &'static str, after: Option<ChunkId>, limit| ListQuery {
        prefix: prefix.into(),
        after,
        limit,
        tombstones: false,
        reverse: false,
        peek: None,
    };
    for bad in [
        query("p", None, 0),
        query("p", None, MAX_LIST_ROWS + 1),
        query("p", Some(live[0].clone()), 1),
    ] {
        assert_eq!(
            code(c.chain.list(HEAD, &bad).await),
            StatusCode::InvalidArgument
        );
    }
    let outside = c.chain.list(NodeId(9), &query("p", None, 1)).await;
    assert_eq!(code(outside), StatusCode::InvalidArgument);
    let dispatcher = Dispatcher::new(&c.chain, 1, 1 << 20, 4, 4)?;
    let page = dispatcher
        .list(Uid(1), HEAD, &query("", None, MAX_LIST_ROWS))
        .await?;
    assert_eq!(page.entries[0].id, live[0]);
    Ok(())
}

#[tokio::test]
async fn a_reverse_page_of_one_finds_the_last_live_key_even_when_dirty() -> Result<()> {
    let c = Cluster::new("reverse", 17)?;
    let key = |name: &'static str| ChunkId::new(name.as_bytes());
    for name in ["a9", "b1", "b2", "b3", "b4", "b\u{7f}", "c0"] {
        c.update(
            &key(name),
            request(1, 1),
            Guard::Any,
            Mutation::Put("v".into()),
        )
        .await?;
    }
    for name in ["b3", "b\u{7f}"] {
        c.update(&key(name), request(1, 2), Guard::Any, Mutation::Remove)
            .await?;
    }
    let mut query = ListQuery {
        prefix: "b".into(),
        after: None,
        limit: 1,
        tombstones: false,
        reverse: true,
        peek: None,
    };
    let ids = |page: &ListPage| {
        page.entries
            .iter()
            .map(|e| e.id.clone())
            .collect::<Vec<_>>()
    };
    // Clean, then with a write in flight on a tombstone that sorts behind the
    // last live key, so that the tail has to skip that tombstone itself.
    for dirty in [false, true] {
        if dirty {
            c.arm(3, false);
            let lost = c
                .update(
                    &key("b\u{7f}"),
                    request(1, 3),
                    at(2),
                    Mutation::Put("x".into()),
                )
                .await;
            assert_eq!(code(lost), StatusCode::TimedOut);
            c.disarm();
        }
        for node in PEERS {
            query.after = None;
            let mut seen = Vec::new();
            loop {
                let page = c.chain.list(node, &query).await?;
                seen.extend(ids(&page));
                let Some(next) = page.next else { break };
                assert_eq!(Some(&next), seen.last());
                query.after = Some(next);
            }
            assert_eq!(seen, [key("b4"), key("b2"), key("b1")]);
            // Strictly before the cursor, which need not exist.
            query.after = Some(key("b3x"));
            let all = ListQuery {
                limit: 9,
                tombstones: true,
                ..query.clone()
            };
            let page = c.chain.list(node, &all).await?;
            assert_eq!(ids(&page), [key("b3"), key("b2"), key("b1")]);
            assert_eq!(page.entries[0].state, EntryState::Removed);
            assert!(page.next.is_none());
        }
    }
    query.after = Some(key("a9"));
    assert_eq!(
        code(c.chain.list(HEAD, &query).await),
        StatusCode::InvalidArgument
    );
    Ok(())
}
