//! Real sockets exercise the stream boundaries and independent completion of
//! RPCs. Raw peers let tests control exactly when malformed or late frames arrive.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{Clock, TcpServer, TcpTransport, Transport};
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
    let client = TcpTransport::connect(CLIENT, PEER, listener.local_addr()?).await?;
    Ok((client, listener.accept().await?.0))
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
    let mut socket = TcpStream::connect(server.local_addr()).await?;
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
