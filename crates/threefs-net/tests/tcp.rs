//! Real sockets exercise the stream boundaries and independent completion of
//! RPCs. Raw peers let tests control exactly when malformed or late frames arrive.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{Clock, Role, Security, ServerLimits, TcpServer, TcpTransport, Transport};
use threefs_proto::{MAX_FRAME_LEN, MAX_PAYLOAD_LEN, MessagePacket, ServiceId};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::timeout;

const CLIENT: NodeId = NodeId(12);
const PEER: NodeId = NodeId(34);
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn loopback() -> SocketAddr {
    ([127, 0, 0, 1], 0).into()
}

// Deliberately reuse the same caller ID throughout.
fn request(payload: impl Into<Bytes>) -> MessagePacket {
    MessagePacket::request(ServiceId::Storage, 1, 42, payload.into())
}

async fn raw_peer() -> Result<(TcpTransport, TcpStream)> {
    let listener = TcpListener::bind(loopback()).await?;
    let addr = listener.local_addr()?;
    let connect = TcpTransport::connect(CLIENT, PEER, addr);
    tokio::try_join!(connect, accept_raw(&listener))
}

const HELLO: [u8; 8] = *b"3FHI\x01\x01\x00\x00";
const ANSWER: [u8; 8] = *b"3FOK\x01\x01\x00\x00";

/// Exchange greetings by hand.
async fn greet(mut socket: TcpStream, own: [u8; 8], other: [u8; 8]) -> Result<TcpStream> {
    socket.write_all(&own).await?;
    let mut hello = [0; 8];
    socket.read_exact(&mut hello).await?;
    assert_eq!(&hello[..4], &other[..4]);
    Ok(socket)
}

async fn accept_raw(listener: &TcpListener) -> Result<TcpStream> {
    greet(listener.accept().await?.0, ANSWER, HELLO).await
}

async fn read_packet(socket: &mut TcpStream) -> Result<MessagePacket> {
    let size = socket.read_u32().await?;
    assert!(size as usize <= MAX_FRAME_LEN - 4);
    let mut frame = vec![0; size as usize + 4];
    frame[..4].copy_from_slice(&size.to_be_bytes());
    socket.read_exact(&mut frame[4..]).await?;
    MessagePacket::decode(frame.into())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiplexed_calls_finish_ahead_of_a_blocked_handler() -> Result<()> {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let server = TcpServer::bind(loopback(), {
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |req| {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            async move {
                if req.payload.as_bytes() == b"slow" {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(req.response(req.payload.clone()))
            }
        }
    })
    .await?;
    let client = TcpTransport::connect(CLIENT, PEER, server.local_addr()).await?;
    let other = client.clone();
    let slow = tokio::spawn(async move { other.call(PEER, request("slow")).await });
    timeout(TEST_TIMEOUT, started.notified()).await.unwrap();

    let mut calls = JoinSet::new();
    // Exceed the admission window and check every reply's identity.
    for i in 0..256_u64 {
        let client = client.clone();
        calls.spawn(async move {
            let mut msg = request(i.to_be_bytes().to_vec());
            msg.header.trace_id = i;
            let expected = msg.response(msg.payload.clone());
            assert_eq!(client.call(PEER, msg).await?, expected);
            Ok::<_, ThreeFsError>(())
        });
    }
    timeout(TEST_TIMEOUT, async {
        while let Some(call) = calls.join_next().await {
            call.unwrap().unwrap();
        }
    })
    .await
    .expect("calls serialized behind a blocked handler");
    assert!(!slow.is_finished());
    release.notify_one();
    assert_eq!(slow.await.unwrap()?.payload.as_bytes(), b"slow");
    Ok(())
}

#[tokio::test]
async fn cancelled_call_cannot_complete_a_retry_with_a_stale_reply() -> Result<()> {
    let (client, mut socket) = raw_peer().await?;
    let other = client.clone();
    let old = tokio::spawn(async move { other.call(PEER, request("old")).await });
    let first = timeout(TEST_TIMEOUT, read_packet(&mut socket))
        .await
        .unwrap()?;
    old.abort();
    assert!(old.await.unwrap_err().is_cancelled());
    let wire = async {
        let second = read_packet(&mut socket).await?;
        assert_ne!(first.header.request_id, second.header.request_id);
        // The old response is well-formed and arrives before the fresh one.
        socket.write_all(&first.response("stale").encode()?).await?;
        socket
            .write_all(&second.response("fresh").encode()?)
            .await?;
        Ok::<_, ThreeFsError>(())
    };
    let (reply, ()) = timeout(TEST_TIMEOUT, async {
        tokio::try_join!(client.call(PEER, request("retry")), wire)
    })
    .await
    .unwrap()?;
    assert_eq!(reply.header.request_id, 42);
    assert_eq!(reply.payload.as_bytes(), b"fresh");
    Ok(())
}

#[tokio::test]
async fn timeout_or_local_encoding_error_only_fails_its_own_call() -> Result<()> {
    let server = TcpServer::bind(loopback(), |msg| async move {
        match msg.payload.as_bytes() {
            b"block" => std::future::pending().await,
            b"error" => Err(ThreeFsError::new(StatusCode::NotFound, "no chunk")),
            b"huge" => Ok(msg.response(vec![0; MAX_PAYLOAD_LEN + 1])),
            _ => Ok(msg.response(msg.payload.clone())),
        }
    })
    .await?;
    let client = TcpTransport::connect(CLIENT, PEER, server.local_addr()).await?;
    let mut msg = request("block");
    msg.header.deadline_micros = client.now_micros() + 20_000;
    let error = timeout(TEST_TIMEOUT, client.call(PEER, msg))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code(), StatusCode::TimedOut);
    let err = client.call(PEER, request("error")).await.unwrap_err();
    assert_eq!(err, ThreeFsError::new(StatusCode::NotFound, "no chunk"));
    let err = client.call(PEER, request("huge")).await.unwrap_err();
    assert_eq!(err.code(), StatusCode::InvalidArgument);
    let oversized = request(vec![0; MAX_PAYLOAD_LEN + 1]);
    assert_eq!(
        client.call(PEER, oversized).await.unwrap_err().code(),
        StatusCode::InvalidArgument
    );
    assert_eq!(
        client
            .call(CLIENT, request("wrong peer"))
            .await
            .unwrap_err()
            .code(),
        StatusCode::Unavailable
    );
    let echo = client.call(PEER, request(Bytes::new())).await?;
    assert!(echo.payload.as_bytes().is_empty());
    Ok(())
}

#[tokio::test]
async fn disconnect_releases_all_waiters_and_closes_admission() -> Result<()> {
    let (client, mut socket) = raw_peer().await?;
    let mut tasks = JoinSet::new();
    for _ in 0..4 {
        let client = client.clone();
        tasks.spawn(async move { client.call(PEER, request("waiting")).await });
    }
    for _ in 0..4 {
        timeout(TEST_TIMEOUT, read_packet(&mut socket))
            .await
            .unwrap()?;
    }
    drop(socket);
    timeout(TEST_TIMEOUT, async {
        while let Some(result) = tasks.join_next().await {
            assert_eq!(result.unwrap().unwrap_err().code(), StatusCode::Unavailable);
        }
        assert_eq!(
            client
                .call(PEER, request("closed"))
                .await
                .unwrap_err()
                .code(),
            StatusCode::Unavailable
        );
    })
    .await
    .unwrap();
    Ok(())
}

#[tokio::test]
async fn malformed_lengths_and_miscorrelated_messages_are_rejected() -> Result<()> {
    let (client, mut socket) = raw_peer().await?;
    let peer = async {
        let req = read_packet(&mut socket).await?;
        let mut wrong = req.response("wrong method");
        wrong.header.method_id += 1;
        socket.write_all(&wrong.encode()?).await?;
        read_packet(&mut socket).await?;
        socket.write_u32(u32::MAX).await?;
        Ok::<_, ThreeFsError>(())
    };
    let calls = async {
        for _ in 0..2 {
            let error = client.call(PEER, request("ping")).await.unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument);
        }
        Ok::<_, ThreeFsError>(())
    };
    timeout(TEST_TIMEOUT, async { tokio::try_join!(peer, calls) })
        .await
        .unwrap()?;
    Ok(())
}

#[tokio::test]
async fn server_handles_fragmented_and_coalesced_frames() -> Result<()> {
    let server = TcpServer::bind(loopback(), |msg| async move {
        Ok(msg.response(msg.payload.clone()))
    })
    .await?;
    let mut socket = greet(
        TcpStream::connect(server.local_addr()).await?,
        HELLO,
        ANSWER,
    )
    .await?;
    let a = request(vec![1; 256 * 1024]);
    let mut b = request("other");
    b.header.request_id += 1;
    let mut frames = a.encode()?.to_vec();
    frames.extend_from_slice(&b.encode()?);
    for part in [&frames[..2], &frames[2..9], &frames[9..]] {
        socket.write_all(part).await?;
        tokio::task::yield_now().await;
    }
    let mut replies = [
        timeout(TEST_TIMEOUT, read_packet(&mut socket))
            .await
            .unwrap()?,
        timeout(TEST_TIMEOUT, read_packet(&mut socket))
            .await
            .unwrap()?,
    ];
    replies.sort_by_key(|r| r.header.request_id);
    assert_eq!(
        replies,
        [a.response(a.payload.clone()), b.response(b.payload.clone())]
    );
    Ok(())
}

#[tokio::test]
async fn failed_requests_in_a_queued_batch_do_not_affect_their_neighbors() -> Result<()> {
    let (client, mut socket) = raw_peer().await?;
    // Nobody reads yet. These frames exceed the socket buffers, so the later
    // requests collect behind a partially written one.
    let mut calls = JoinSet::new();
    for id in 0..2_u8 {
        let client = client.clone();
        let mut msg = request(vec![id; MAX_PAYLOAD_LEN]);
        msg.header.trace_id = id.into();
        calls.spawn(async move { (id, client.call(PEER, msg).await) });
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut cancelled = None;
    for id in 2..8 {
        let client = client.clone();
        let mut msg = request(vec![id; 3]);
        msg.header.trace_id = id.into();
        match id {
            3 => msg.header.deadline_micros = client.now_micros() + 20_000,
            4 => msg.payload = vec![id; MAX_PAYLOAD_LEN + 1].into(),
            _ => {}
        }
        let task = calls.spawn(async move { (id, client.call(PEER, msg).await) });
        if id == 6 {
            cancelled = Some(task);
        }
    }
    // The deadline of request 3 elapses while it is queued.
    tokio::time::sleep(Duration::from_millis(40)).await;
    cancelled.unwrap().abort();
    timeout(TEST_TIMEOUT, async {
        let mut received = Vec::new();
        for _ in 0..5 {
            let msg = read_packet(&mut socket).await?;
            received.push(msg.header.trace_id);
            socket.write_all(&msg.response("ok").encode()?).await?;
        }
        assert_eq!(received, [0, 1, 2, 5, 7]);
        while let Some(call) = calls.join_next().await {
            let Ok((id, result)) = call else {
                assert!(call.unwrap_err().is_cancelled());
                continue;
            };
            match id {
                3 => assert_eq!(result.unwrap_err().code(), StatusCode::TimedOut),
                4 => assert_eq!(result.unwrap_err().code(), StatusCode::InvalidArgument),
                _ => assert_eq!(result?.payload.as_bytes(), b"ok"),
            }
        }
        Ok::<_, ThreeFsError>(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn blocked_responses_keep_the_server_receiving_and_are_not_cut_off() -> Result<()> {
    let reached = Arc::new(Notify::new());
    let server = TcpServer::bind(loopback(), {
        let reached = Arc::clone(&reached);
        move |msg| {
            let reached = Arc::clone(&reached);
            async move {
                if msg.payload.as_bytes() == b"notify" {
                    reached.notify_one();
                    return std::future::pending().await;
                }
                Ok(msg.response(vec![7; MAX_PAYLOAD_LEN]))
            }
        }
    })
    .await?;
    let mut socket = greet(
        TcpStream::connect(server.local_addr()).await?,
        HELLO,
        ANSWER,
    )
    .await?;
    // Two maximum responses exceed the socket buffers while nobody reads.
    for _ in 0..2 {
        socket.write_all(&request("large").encode()?).await?;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    socket.write_all(&request("notify").encode()?).await?;
    timeout(TEST_TIMEOUT, reached.notified())
        .await
        .expect("a blocked response stopped the server from receiving");
    // A malformed request closes the stream, but only at a frame boundary.
    socket.write_u32(u32::MAX).await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    timeout(TEST_TIMEOUT, async {
        for _ in 0..2 {
            let reply = read_packet(&mut socket).await?;
            assert!(reply.payload.as_bytes() == vec![7; MAX_PAYLOAD_LEN]);
        }
        assert_eq!(socket.read(&mut [0; 1]).await?, 0);
        Ok::<_, ThreeFsError>(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn bulk_calls_spread_and_survive_the_loss_of_another_connection() -> Result<()> {
    let listener = TcpListener::bind(loopback()).await?;
    let addr = listener.local_addr()?;
    let connect = TcpTransport::connect_many(CLIENT, PEER, addr, 2);
    // One after the other, as two at once may take them in any order.
    let accept = async { Ok((accept_raw(&listener).await?, accept_raw(&listener).await?)) };
    let (client, (mut first, mut second)) = tokio::try_join!(connect, accept)?;
    let start = |size: usize| {
        let client = client.clone();
        tokio::spawn(async move { client.call(PEER, request(vec![1; size])).await })
    };
    timeout(TEST_TIMEOUT, async {
        // Calls that do not overlap stay on one connection.
        for size in [MAX_PAYLOAD_LEN, 10] {
            let call = start(size);
            let msg = read_packet(&mut first).await?;
            first.write_all(&msg.response("ok").encode()?).await?;
            call.await.unwrap()?;
        }
        // Overlapping small ones do not need another.
        let small = [start(20), start(20)];
        for _ in &small {
            read_packet(&mut first).await?;
        }
        for call in small {
            call.abort();
            assert!(call.await.unwrap_err().is_cancelled());
        }
        // The cancelled calls no longer count, so bulk starts on the first.
        let bulk = start(MAX_PAYLOAD_LEN);
        let waiting = read_packet(&mut first).await?;
        let other = start(MAX_PAYLOAD_LEN);
        read_packet(&mut second).await?;
        drop(second);
        let error = other.await.unwrap().unwrap_err();
        assert_eq!(error.code(), StatusCode::Unavailable);

        // The lost connection has the least load but gets no more calls.
        let next = start(MAX_PAYLOAD_LEN);
        for msg in [waiting, read_packet(&mut first).await?] {
            first.write_all(&msg.response("ok").encode()?).await?;
        }
        for call in [bulk, next] {
            assert_eq!(call.await.unwrap()?.payload.as_bytes(), b"ok");
        }
        drop(first);
        for _ in 0..2 {
            let error = start(10).await.unwrap().unwrap_err();
            assert_eq!(error.code(), StatusCode::Unavailable);
        }
        Ok::<_, ThreeFsError>(())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn small_calls_move_on_before_they_wait_for_a_slot() -> Result<()> {
    let server = TcpServer::bind(loopback(), |msg| async move {
        if msg.payload.as_bytes() == b"block" {
            return std::future::pending().await;
        }
        Ok(msg.response(msg.payload.clone()))
    })
    .await?;
    let client = TcpTransport::connect_many(CLIENT, PEER, server.local_addr(), 2).await?;
    let mut blocked = JoinSet::new();
    for _ in 0..100 {
        let client = client.clone();
        blocked.spawn(async move { client.call(PEER, request("block")).await });
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    let reply = timeout(TEST_TIMEOUT, client.call(PEER, request("quick")))
        .await
        .expect("waited for a slot while another connection had some")?;
    assert_eq!(reply.payload.as_bytes(), b"quick");
    assert_eq!(blocked.len(), 100);
    Ok(())
}

#[tokio::test]
async fn servers_accept_as_many_connections_as_configured() -> Result<()> {
    let echo = |packet: MessagePacket| {
        std::future::ready(Ok(packet.response(packet.payload.bytes().clone())))
    };
    let limits = |connections, slots| ServerLimits { connections, slots };
    assert!(
        TcpServer::bind_with(loopback(), limits(8, 8), echo)
            .await
            .is_err()
    );

    let server = TcpServer::bind_with(loopback(), limits(100, 200), echo).await?;
    let mut clients = Vec::new();
    for _ in 0..100 {
        let client = TcpTransport::connect(CLIENT, PEER, server.local_addr()).await?;
        client.call(PEER, request("open")).await?;
        clients.push(client);
    }
    // All of them stay usable while the others are idle.
    for client in &clients {
        client.call(PEER, request("again")).await?;
    }

    let server = TcpServer::bind_with(loopback(), limits(1, 2), echo).await?;
    let first = TcpTransport::connect(CLIENT, PEER, server.local_addr()).await?;
    first.call(PEER, request("first")).await?;
    let waiting = async {
        let second = TcpTransport::connect(CLIENT, PEER, server.local_addr()).await?;
        second.call(PEER, request("second")).await
    };
    tokio::pin!(waiting);
    assert!(
        timeout(Duration::from_millis(50), &mut waiting)
            .await
            .is_err()
    );
    drop(first);
    timeout(TEST_TIMEOUT, waiting).await.expect("admitted")?;
    Ok(())
}

/// A server of one number and a client of another.
async fn neighbours(server: u8, client: u8) -> Result<(TcpTransport, TcpServer)> {
    let speaking = |number| Security::trusted_network().speaking(number);
    let server = TcpServer::bind_secure(
        loopback(),
        ServerLimits::default(),
        &speaking(server),
        |_, msg: MessagePacket| async move { Ok(msg.response(vec![msg.header.peer])) },
    )
    .await?;
    let (addr, role) = (server.local_addr(), Role::Storage);
    let client =
        TcpTransport::connect_secure(&speaking(client), CLIENT, PEER, true, role, addr, 1).await?;
    Ok((client, server))
}

#[tokio::test]
async fn messages_that_the_peer_cannot_understand_are_not_sent() -> Result<()> {
    for (server, client) in [(1, 1), (1, 2), (2, 1), (2, 2)] {
        let (client, _server) = neighbours(server, client).await?;
        let both = client.protocol();
        assert_eq!(both, if (server, both) == (2, 2) { 2 } else { 1 });
        // Handlers know for whom they answer.
        let reply = client.call(PEER, request("")).await?;
        assert_eq!(reply.payload.as_bytes(), [both]);
        let mut new = request("");
        new.header.needs = 2;
        let code = client.call(PEER, new).await.map_err(|error| error.code());
        assert_eq!(code.is_ok(), both == 2);
        assert!(code.is_ok() || code == Err(StatusCode::Unimplemented));
    }
    Ok(())
}

#[tokio::test]
async fn a_server_checks_the_needed_protocol_itself() -> Result<()> {
    let server = TcpServer::bind(loopback(), |_| async { panic!("must not be called") }).await?;
    let mut socket = greet(
        TcpStream::connect(server.local_addr()).await?,
        HELLO,
        ANSWER,
    )
    .await?;
    let mut new = request("");
    new.header.needs = 2;
    socket.write_all(&new.encode()?).await?;
    let error = read_packet(&mut socket).await?.into_result().unwrap_err();
    assert_eq!(error.code(), StatusCode::Unimplemented);
    Ok(())
}

#[tokio::test]
async fn strangers_and_unsupported_builds_are_told_so() -> Result<()> {
    let server = TcpServer::bind(loopback(), |msg| async move { Ok(msg.response("")) }).await?;
    // Too old. The server still says what it speaks, and then hangs up.
    let mut socket = TcpStream::connect(server.local_addr()).await?;
    socket.write_all(b"3FHI\0\0\0\0").await?;
    let mut all = Vec::new();
    timeout(TEST_TIMEOUT, socket.read_to_end(&mut all))
        .await
        .unwrap()?;
    assert_eq!(&all[..4], b"3FOK");
    assert_eq!(all.len(), 8);
    // A build without numbers starts with a frame.
    let mut socket = TcpStream::connect(server.local_addr()).await?;
    socket.write_all(&request("").encode()?).await?;
    let closed = timeout(TEST_TIMEOUT, socket.read(&mut [0; 1]))
        .await
        .unwrap();
    assert!(matches!(closed, Ok(0) | Err(_)));
    // A server that needs more than this build speaks.
    let listener = TcpListener::bind(loopback()).await?;
    let connect = TcpTransport::connect(CLIENT, PEER, listener.local_addr()?);
    let later = async {
        let mut socket = listener.accept().await?.0;
        socket.write_all(b"3FOK\xff\xfe\0\0").await?;
        Ok::<_, ThreeFsError>(socket)
    };
    let (refused, _socket) = tokio::join!(connect, later);
    let error = refused.err().expect("connected to an unsupported build");
    assert_eq!(error.code(), StatusCode::PermissionDenied);
    assert!(error.message().contains("at least 254"), "{error}");
    Ok(())
}
