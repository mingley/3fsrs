use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

use threefs_core::{NodeId, Result, RoutingInfoVersion, StatusCode, TargetId, ThreeFsError};
use threefs_mgmtd::{
    Authority, Command, MemoryStore, RoutingInfo, RoutingService, decode_snapshot,
};
use threefs_net::{Clock, SimNetwork, TcpServer, TcpTransport, Transport};
use threefs_proto::services::{GetRoutingInfo, MgmtdService, RpcRequest};
use threefs_proto::{MAX_PAYLOAD_LEN, MessagePacket};

const PRIMARY: NodeId = NodeId(1);
const FOLLOWER: NodeId = NodeId(2);
const CLIENT: NodeId = NodeId(3);
const REFRESH: RoutingInfoVersion = RoutingInfoVersion(0);

fn request(id: u64, known_version: RoutingInfoVersion) -> Result<MessagePacket> {
    GetRoutingInfo { known_version }.encode_request(id)
}

fn snapshot(id: u64, reply: &MessagePacket) -> Result<RoutingInfo> {
    let response = GetRoutingInfo::decode_response(id, reply)?;
    let info = decode_snapshot(&response.snapshot)?;
    assert_eq!(response.version, info.version);
    Ok(info)
}

#[test]
fn concurrent_requests_share_both_encodings_but_keep_distinct_headers() -> Result<()> {
    let net = SimNetwork::new(2, Default::default())?;
    let authority = Arc::new(Authority::new(MemoryStore::default(), net)?);
    let lease = authority.acquire(PRIMARY, 10_000)?;
    for id in 10..42 {
        authority.apply(lease, Command::Register(NodeId(id)))?;
    }

    let relay = RoutingService::new(authority.clone());
    let barrier = Barrier::new(8);
    let replies = std::thread::scope(|scope| {
        let workers: Vec<_> = (1..=8)
            .map(|id| {
                let barrier = &barrier;
                let relay = &relay;
                scope.spawn(move || {
                    barrier.wait();
                    let mut query = request(id, REFRESH)?;
                    query.header.trace_id = id * 3;
                    query.header.deadline_micros = 9000 + id;
                    let header = query.header;
                    let reply = relay.handle(query)?;
                    assert!(reply.header.is_response_to(&header));
                    Ok(reply)
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Result<Vec<_>>>()
    })?;

    let first = &replies[0];
    assert!(first.payload.is_compressed());
    for reply in &replies {
        assert!(std::ptr::eq(
            first.payload.as_bytes(),
            reply.payload.as_bytes()
        ));
        assert!(std::ptr::eq(
            first.encode_parts()?.1,
            reply.encode_parts()?.1
        ));
        let decoded = MessagePacket::decode(reply.encode()?)?;
        assert_eq!(
            snapshot(reply.header.request_id, &decoded)?,
            *authority.snapshot()
        );
    }
    let old = authority.snapshot().version;
    // A liveness update alone does not change the immutable routing table.
    assert_eq!(authority.heartbeat(lease, NodeId(10))?, old);
    let still_current = relay.handle(request(9, REFRESH)?)?;
    assert!(std::ptr::eq(
        first.encode_parts()?.1,
        still_current.encode_parts()?.1
    ));
    authority.apply(lease, Command::Register(NodeId(42)))?;
    let changed = relay.handle(request(9, old)?)?;
    assert!(!std::ptr::eq(
        first.payload.as_bytes(),
        changed.payload.as_bytes()
    ));
    assert_eq!(snapshot(9, &changed)?, *authority.snapshot());
    Ok(())
}

#[tokio::test]
async fn follower_denies_cached_answers_after_expiry_and_refreshes_after_failover() -> Result<()> {
    let net = SimNetwork::new(19, Default::default())?;
    let authority = Arc::new(Authority::new(MemoryStore::default(), net.clone())?);
    let lease = authority.acquire(PRIMARY, 1000)?;
    let version = authority.apply(lease, Command::Register(NodeId(10)))?;
    let client = net.bind(CLIENT, |_| Err(ThreeFsError::unimplemented("client")))?;
    for node in [PRIMARY, FOLLOWER] {
        let service = RoutingService::new(authority.clone());
        net.bind(node, move |packet| service.handle(packet))?;
        let reply = client.call(node, request(1, REFRESH)?).await?;
        assert_eq!(snapshot(1, &reply)?, *authority.snapshot());
    }
    let reply = client.call(FOLLOWER, request(2, version)?).await?;
    assert!(
        GetRoutingInfo::decode_response(2, &reply)?
            .snapshot
            .is_empty()
    );
    net.crash(PRIMARY)?;
    net.advance_to(1000)?;
    for known in [REFRESH, version] {
        let err = client.call(FOLLOWER, request(3, known)?).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
    }

    let lease = authority.acquire(FOLLOWER, 1000)?;
    authority.apply(lease, Command::Register(NodeId(11)))?;
    let reply = client.call(FOLLOWER, request(4, version)?).await?;
    let routing = snapshot(4, &reply)?;
    assert!(routing.version > version);
    assert!(routing.nodes.contains_key(&NodeId(11)));
    net.crash(FOLLOWER)?;
    Ok(())
}

#[tokio::test]
async fn typed_and_loopback_dispatch_reject_newer_hints_and_return_valid_snapshots() -> Result<()> {
    let net = SimNetwork::new(7, Default::default())?;
    let authority = Arc::new(Authority::new(MemoryStore::default(), net)?);
    let lease = authority.acquire(PRIMARY, 10_000)?;
    let service = RoutingService::new(authority.clone());
    let initial = service
        .get_routing_info(GetRoutingInfo {
            known_version: REFRESH,
        })
        .await?;
    assert_eq!(decode_snapshot(&initial.snapshot)?, *authority.snapshot());

    authority.apply(lease, Command::Register(NodeId(10)))?;
    let server = TcpServer::bind(([127, 0, 0, 1], 0).into(), move |packet| {
        let service = service.clone();
        async move { service.dispatch(&packet).await }
    })
    .await?;
    let client = TcpTransport::connect(CLIENT, PRIMARY, server.local_addr()).await?;
    let ahead = request(5, RoutingInfoVersion(u64::MAX))?;
    let err = client.call(PRIMARY, ahead).await.unwrap_err();
    assert_eq!(err.code(), StatusCode::VersionMismatch);
    let reply = client.call(PRIMARY, request(6, REFRESH)?).await?;
    assert_eq!(snapshot(6, &reply)?, *authority.snapshot());
    Ok(())
}

#[test]
fn reject_invalid_json_oversize_and_dangling_target_owners() -> Result<()> {
    assert!(decode_snapshot(b"{}").is_err());
    assert!(decode_snapshot(&vec![0; MAX_PAYLOAD_LEN + 1]).is_err());
    let mut graph = RoutingInfo::default();
    graph.apply(Command::Register(NodeId(10)))?;
    graph.apply(Command::AddTarget {
        id: TargetId(1),
        node: NodeId(10),
    })?;
    graph.nodes.clear();
    assert!(decode_snapshot(&serde_json::to_vec(&graph).unwrap()).is_err());
    Ok(())
}

#[test]
fn cold_fill_rechecks_the_lease_after_encoding() -> Result<()> {
    #[derive(Clone)]
    struct Ticking(Arc<AtomicU64>);

    impl Clock for Ticking {
        fn now_micros(&self) -> u64 {
            self.0.fetch_add(1, Ordering::Relaxed)
        }
    }

    let clock = Ticking(Arc::default());
    let authority = Arc::new(Authority::new(MemoryStore::default(), clock.clone())?);
    let lease = authority.acquire(PRIMARY, 1000)?;
    let relay = RoutingService::new(authority);
    // The first confirmation succeeds and the next clock read hits expiry.
    clock.0.store(lease.until_micros - 1, Ordering::Relaxed);
    let err = relay.handle(request(1, REFRESH)?).unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    Ok(())
}
