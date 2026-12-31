//! The same request ID and absolute deadline can be used on different peers.

use std::time::Duration;

use bytes::{Buf, BufMut, BytesMut};
use threefs_core::{NodeId, Result, StatusCode};
use threefs_net::{Clock, TcpMesh, TcpServer, Transport};
use threefs_proto::{MessagePacket, ServiceId};
use tokio::time::timeout;

const CLIENT: NodeId = NodeId(1);
const FIRST: NodeId = NodeId(2);
const SECOND: NodeId = NodeId(3);
const SLOW: u16 = 9;

fn request(deadline: u64) -> MessagePacket {
    let mut packet = MessagePacket::request(ServiceId::Storage, 1, 42, "ping");
    packet.header.deadline_micros = deadline;
    packet.header.trace_id = 123;
    packet
}

async fn peer(node: NodeId) -> Result<TcpServer> {
    TcpServer::bind(([127, 0, 0, 1], 0).into(), move |packet| async move {
        // Return the wire timestamp before the client restores the caller's
        // trace fields. This makes clock offsets observable without estimating RTT.
        let mut body = BytesMut::with_capacity(12);
        body.put_u32(node.get());
        body.put_u64(packet.header.trace_micros);
        Ok(packet.response(body.freeze()))
    })
    .await
}

#[tokio::test]
async fn rejects_empty_duplicate_and_unknown_members() -> Result<()> {
    let err = TcpMesh::connect(CLIENT, [])
        .await
        .err()
        .expect("accepted an empty mesh");
    assert_eq!(err.code(), StatusCode::InvalidArgument);
    let server = peer(FIRST).await?;
    let member = (FIRST, server.local_addr());
    let err = TcpMesh::connect(CLIENT, [member, member])
        .await
        .err()
        .expect("accepted two connections for one peer");
    assert_eq!(err.code(), StatusCode::InvalidArgument);

    let mesh = TcpMesh::connect(CLIENT, [member]).await?;
    let err = mesh.call(SECOND, request(0)).await.unwrap_err();
    assert_eq!(err.code(), StatusCode::Unavailable);
    assert_eq!(
        mesh.call(FIRST, request(0))
            .await?
            .payload
            .as_bytes()
            .get_u32(),
        FIRST.get()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staggered_connections_share_mesh_time_and_route_independent_replies() -> Result<()> {
    let first = peer(FIRST).await?;
    let second = peer(SECOND).await?;
    // The iterator yields the second address only after the first connection
    // completes. Separate their origins without relying on network delays.
    let peers = [(FIRST, first.local_addr()), (SECOND, second.local_addr())]
        .into_iter()
        .inspect(|(peer, _)| {
            if *peer == SECOND {
                std::thread::sleep(Duration::from_millis(15));
            }
        });
    let mesh = TcpMesh::connect(CLIENT, peers).await?;
    assert_eq!(mesh.local_node(), CLIENT);
    let other = mesh.clone();
    let before = mesh.now_micros();
    let packet = request(before + 5_000_000);
    let (a, b) = tokio::try_join!(
        mesh.call(FIRST, packet.clone()),
        other.call(SECOND, packet.clone()),
    )?;
    let after = mesh.now_micros();
    for (reply, node) in [(a, FIRST), (b, SECOND)] {
        assert!(reply.header.is_response_to(&packet.header));
        let mut body = reply.payload.as_bytes();
        assert_eq!(body.get_u32(), node.get());
        assert!((before..=after).contains(&body.get_u64()));
        assert!(body.is_empty());
    }
    let expired = request(after);
    for node in [SECOND, FIRST] {
        let err = mesh.call(node, expired.clone()).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::TimedOut);
    }
    Ok(())
}

#[tokio::test]
async fn one_peer_timing_out_does_not_close_another_connection() -> Result<()> {
    let stalled = TcpServer::bind(([127, 0, 0, 1], 0).into(), |_| std::future::pending()).await?;
    let live = peer(SECOND).await?;
    let mesh = TcpMesh::connect(
        CLIENT,
        [(FIRST, stalled.local_addr()), (SECOND, live.local_addr())],
    )
    .await?;
    let deadline = mesh.now_micros() + 20_000;
    let err = timeout(Duration::from_secs(5), mesh.call(FIRST, request(deadline)))
        .await
        .expect("mesh ignored the explicit deadline")
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::TimedOut);
    let packet = request(mesh.now_micros() + 5_000_000);
    let reply = mesh.call(SECOND, packet.clone()).await?;
    assert!(reply.header.is_response_to(&packet.header));
    assert_eq!(reply.payload.as_bytes().get_u32(), SECOND.get());
    Ok(())
}

#[tokio::test]
async fn private_pairs_do_not_accept_additional_clients() -> Result<()> {
    let pair =
        |client, peer| TcpServer::pair(client, peer, |p| async move { Ok(p.response("paired")) });
    let (first, a) = pair(CLIENT, FIRST).await?;
    let (second, b) = pair(CLIENT, SECOND).await?;
    let (other, _c) = pair(FIRST, SECOND).await?;
    for srv in [&a, &b] {
        assert!(
            tokio::net::TcpStream::connect(srv.local_addr())
                .await
                .is_err()
        );
    }
    assert!(TcpMesh::from_connections([]).is_err());
    assert!(TcpMesh::from_connections([first.clone(), first.clone()]).is_err());
    assert!(TcpMesh::from_connections([first.clone(), other]).is_err());
    let mesh = TcpMesh::from_connections([first, second])?;
    for peer in [FIRST, SECOND] {
        assert_eq!(
            mesh.call(peer, request(0)).await?.payload.as_bytes(),
            b"paired"
        );
    }
    Ok(())
}

#[tokio::test]
async fn several_private_connections_close_the_listener_and_share_a_peer() -> Result<()> {
    for count in [0, 33] {
        let result =
            TcpServer::pair_many(
                CLIENT,
                FIRST,
                count,
                |p| async move { Ok(p.response("unused")) },
            )
            .await;
        assert_eq!(
            result.err().expect("accepted a bad count").code(),
            StatusCode::InvalidArgument
        );
    }
    let (client, server) = TcpServer::pair_many(CLIENT, FIRST, 3, |p| async move {
        Ok(p.response(p.payload.clone()))
    })
    .await?;
    assert!(
        tokio::net::TcpStream::connect(server.local_addr())
            .await
            .is_err()
    );
    let mesh = TcpMesh::from_connections([client])?;
    let mut calls = tokio::task::JoinSet::new();
    for id in 0..48_u8 {
        let mesh = mesh.clone();
        calls.spawn(async move {
            let mut packet = request(0);
            packet.payload = vec![id; 300_000].into();
            let expected = packet.response(packet.payload.clone());
            assert_eq!(mesh.call(FIRST, packet).await?, expected);
            Ok::<_, threefs_core::ThreeFsError>(())
        });
    }
    while let Some(call) = calls.join_next().await {
        call.unwrap()?;
    }
    // Dropping the server closes all of its connections.
    drop(server);
    let closed = timeout(Duration::from_secs(5), async {
        while mesh.call(FIRST, request(0)).await.is_ok() {}
        mesh.call(FIRST, request(0)).await.unwrap_err()
    })
    .await
    .expect("a connection outlived its server");
    assert_eq!(closed.code(), StatusCode::Unavailable);
    Ok(())
}

#[tokio::test]
async fn reserved_requests_cannot_exhaust_the_slots_of_other_requests() -> Result<()> {
    let handler = |p: MessagePacket| async move {
        if p.header.method_id == SLOW {
            std::future::pending::<()>().await;
        }
        let mut body = BytesMut::new();
        body.put_u64(p.header.trace_micros);
        Ok(p.response(body.freeze()))
    };
    let slow = |p: &MessagePacket| p.header.method_id == SLOW;
    let (first, _a) = TcpServer::pair(CLIENT, FIRST, handler).await?;
    let (second, _b) = TcpServer::pair(CLIENT, SECOND, handler).await?;
    std::thread::sleep(Duration::from_millis(15));
    let (reserved, _c) = TcpServer::pair(CLIENT, FIRST, handler).await?;
    let (stranger, _d) = TcpServer::pair(CLIENT, NodeId(9), handler).await?;
    let (foreign, _e) = TcpServer::pair(SECOND, FIRST, handler).await?;
    let mesh = TcpMesh::from_connections([first, second])?;
    for wrong in [stranger, foreign] {
        assert!(mesh.clone().with_reserved(wrong, slow).is_err());
    }
    let mesh = mesh.with_reserved(reserved.clone(), slow)?;
    assert!(mesh.clone().with_reserved(reserved, slow).is_err());

    // More than the in-flight limit of one connection.
    let deadline = mesh.now_micros() + 400_000;
    let mut blocked = tokio::task::JoinSet::new();
    for _ in 0..200 {
        let mesh = mesh.clone();
        let mut packet = request(deadline);
        packet.header.method_id = SLOW;
        blocked.spawn(async move { mesh.call(FIRST, packet).await });
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    for peer in [FIRST, SECOND] {
        let before = mesh.now_micros();
        let reply = mesh.call(peer, request(deadline)).await?;
        let sent = reply.payload.as_bytes().get_u64();
        assert!((before..=mesh.now_micros()).contains(&sent));
    }
    assert!(mesh.now_micros() < deadline);
    assert_eq!(blocked.len(), 200);
    // The reserved connection uses the mesh's clock for its deadlines too.
    while let Some(call) = blocked.join_next().await {
        assert_eq!(call.unwrap().unwrap_err().code(), StatusCode::TimedOut);
    }
    assert!(mesh.now_micros() >= deadline);
    Ok(())
}
