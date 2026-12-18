use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{Clock, PacketAction, SimConfig, SimEvent, SimEventKind, SimNetwork, Transport};
use threefs_proto::{MessagePacket, RawPayload, ServiceId};

const A: NodeId = NodeId(1);
const B: NodeId = NodeId(2);
const C: NodeId = NodeId(3);

fn ping(id: u64) -> MessagePacket {
    MessagePacket::request(ServiceId::Storage, 1, id, "ping")
}

fn echo(request: MessagePacket) -> Result<MessagePacket> {
    Ok(request.response(request.payload.clone()))
}

#[tokio::test]
async fn echo_runs_over_two_framed_hops_and_cancels_the_timer() -> Result<()> {
    let net = SimNetwork::new(0, SimConfig::default())?;
    let client = net.bind(A, echo)?;
    net.bind(B, echo)?;
    let mut msg = ping(45);
    msg.header.trace_id = 342;
    msg.header.deadline_micros = 201;
    msg.payload = RawPayload::compressed(vec![42; 32 * 1024])?;
    let reply = client.call(B, msg.clone()).await?;
    assert!(reply.header.is_response_to(&msg.header));
    assert!(reply.payload.is_compressed());
    assert_eq!(reply.payload.as_bytes(), msg.payload.as_bytes());
    assert_eq!(client.now_micros(), 200);
    assert!(!net.step());
    Ok(())
}

#[tokio::test]
async fn reply_loss_does_not_undo_mutations_or_break_other_links() -> Result<()> {
    let net = SimNetwork::new(0, SimConfig::default())?;
    let client = net.bind(A, echo)?;
    let mutations = Arc::new(AtomicUsize::new(0));
    let count = mutations.clone();
    net.bind(B, move |m| {
        count.fetch_add(1, Ordering::Relaxed);
        echo(m)
    })?;
    let other = net.bind(C, echo)?;

    net.partition(B, A);
    let lost = client.call(B, ping(1)).await.unwrap_err();
    assert_eq!(lost.code(), StatusCode::TimedOut);
    assert_eq!(net.now_micros(), 1_000_000);
    assert_eq!(mutations.load(Ordering::Relaxed), 1);
    other.call(B, ping(2)).await?;
    net.heal(B, A);

    let in_flight = client.start_call(B, ping(3))?;
    net.partition(A, B);
    assert_eq!(in_flight.await.unwrap_err().code(), StatusCode::TimedOut);
    assert_eq!(mutations.load(Ordering::Relaxed), 2);
    net.heal(A, B);
    client.call(B, ping(4)).await?;
    assert_eq!(mutations.load(Ordering::Relaxed), 3);
    Ok(())
}

#[tokio::test]
async fn crash_before_each_delivery_fences_the_old_incarnation() -> Result<()> {
    let net = SimNetwork::new(1, SimConfig::default())?;
    let old_client = net.bind(A, echo)?;
    let old_server = net.bind(B, echo)?;
    let stale_request = old_client.start_call(B, ping(7))?;
    net.crash(B)?;
    net.restart(B, |msg| {
        assert_ne!(msg.header.request_id, 7, "old packet survived restart");
        echo(msg)
    })?;
    assert_eq!(
        stale_request.await.unwrap_err().code(),
        StatusCode::TimedOut
    );
    assert_eq!(
        old_server.call(A, ping(8)).await.unwrap_err().code(),
        StatusCode::Unavailable
    );

    let stale_response = old_client.start_call(B, ping(9))?;
    assert!(net.step()); // server executed, reply pending
    net.crash(A)?;
    let client = net.restart(A, echo)?;
    // Reuse a caller ID even while the old reply is on the wire.
    let retry = MessagePacket::request(ServiceId::Storage, 1, 9, "retry");
    assert_eq!(client.call(B, retry).await?.payload.as_bytes(), b"retry");
    assert_eq!(
        stale_response.await.unwrap_err().code(),
        StatusCode::TimedOut
    );
    assert_eq!(
        old_client.call(B, ping(10)).await.unwrap_err().code(),
        StatusCode::Unavailable
    );
    assert!(!net.step());
    Ok(())
}

#[tokio::test]
async fn deadlines_are_exclusive_at_request_and_reply_delivery() -> Result<()> {
    let net = SimNetwork::new(2, SimConfig::default())?;
    let client = net.bind(A, echo)?;
    net.bind(B, |msg| {
        assert_eq!(msg.header.request_id, 2, "expired request reached handler");
        echo(msg)
    })?;
    for (id, deadline) in [(1, 100), (2, 300), (3, 299)] {
        let mut request = ping(id);
        request.header.deadline_micros = deadline;
        assert_eq!(
            client.call(B, request).await.unwrap_err().code(),
            StatusCode::TimedOut
        );
        assert!(!net.step(), "timeout left an orphaned event");
    }
    assert_eq!(net.now_micros(), 300);
    Ok(())
}

#[tokio::test]
async fn cancellation_removes_both_event_slots_without_advancing_time() -> Result<()> {
    let net = SimNetwork::new(3, SimConfig::default())?;
    let client = net.bind(A, echo)?;
    net.bind(B, echo)?;
    drop(client.start_call(B, ping(1))?);
    assert!(!net.step());
    let pending = client.start_call(B, ping(2))?;
    assert!(net.step());
    drop(pending);
    assert!(!net.step());
    let retry = client.call(B, ping(2)).await?;
    assert_eq!(retry.payload.as_bytes(), b"ping");
    assert_eq!(net.now_micros(), 300);
    Ok(())
}

#[tokio::test]
async fn validates_correlation_and_transports_service_errors_over_reverse_link() -> Result<()> {
    let net = SimNetwork::new(4, SimConfig::default())?;
    let client = net.bind(A, echo)?;
    net.bind(B, |_| {
        Err(ThreeFsError::new(StatusCode::NotFound, "missing"))
    })?;
    net.bind(C, |msg| {
        let mut reply = echo(msg)?;
        reply.header.request_id += 1;
        Ok(reply)
    })?;
    let error = client.call(B, ping(5)).await.unwrap_err();
    assert_eq!(error.code(), StatusCode::NotFound);
    assert_eq!(error.message(), "missing");
    net.partition(B, A);
    assert_eq!(
        client.call(B, ping(6)).await.unwrap_err().code(),
        StatusCode::TimedOut
    );
    assert_eq!(
        client.call(C, ping(7)).await.unwrap_err().code(),
        StatusCode::InvalidArgument
    );
    assert_eq!(
        client.call(C, echo(ping(8))?).await.unwrap_err().code(),
        StatusCode::InvalidArgument
    );
    Ok(())
}

#[tokio::test]
async fn ties_are_fifo_and_configured_reordering_can_overtake() -> Result<()> {
    for reorder_ppm in [0, 500_000] {
        let cfg = SimConfig {
            reorder_ppm,
            ..SimConfig::default()
        };
        let net = SimNetwork::new(5, cfg)?;
        let client = net.bind(A, echo)?;
        net.bind(B, echo)?;
        let batch = (0..32)
            .map(|i| client.start_call(B, ping(i)))
            .collect::<Result<Vec<_>>>()?;
        for (i, call) in batch.into_iter().enumerate() {
            assert_eq!(call.await?.header.request_id, i as u64);
        }
        let ids: Vec<_> = net
            .trace()
            .iter()
            .filter_map(|event| match event.kind {
                SimEventKind::Packet {
                    request_id,
                    response: false,
                    action: PacketAction::Delivered,
                    ..
                } => Some(request_id),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 32);
        assert_eq!(ids.is_sorted(), reorder_ppm == 0);
    }
    Ok(())
}

// A single seed determines workload faults, link timing, loss, and delivery
// order. Every returned success must still match its original caller.
async fn chaos(seed: u64) -> Result<Vec<SimEvent>> {
    let config = SimConfig {
        latency_micros: 10,
        jitter_micros: 25,
        reorder_ppm: 100_000,
        drop_ppm: 100_000,
        timeout_micros: 100,
        ..SimConfig::default()
    };
    let net = SimNetwork::new(seed, config)?;
    let client = net.bind(A, echo)?;
    net.bind(B, echo)?;
    net.bind(C, echo)?;
    let mut successes = 0;
    for batch in 0..32 {
        let mut requests = Vec::new();
        for i in 0..8 {
            let node = if net.draw() & 1 == 0 { B } else { C };
            let id = batch * 8 + i;
            requests.push((id, client.start_call(node, ping(id))?));
        }
        for _ in 0..net.draw() % 7 {
            assert!(net.step());
        }
        match net.draw() % 3 {
            0 => {
                net.crash(C)?;
                net.restart(C, echo)?;
            }
            1 => net.partition(A, B),
            _ => net.partition(B, A),
        }
        for (id, call) in requests {
            match call.await {
                Ok(reply) => {
                    assert!(reply.header.is_response_to(&ping(id).header));
                    successes += 1;
                }
                Err(err) => assert_eq!(err.code(), StatusCode::TimedOut),
            }
        }
        net.heal(A, B);
        net.heal(B, A);
        assert!(!net.step());
    }
    assert!((1..256).contains(&successes));
    let trace = net.trace();
    assert!(trace.windows(2).all(|w| w[0].at_micros <= w[1].at_micros));
    for kind in [
        PacketAction::Lost,
        PacketAction::Stale,
        PacketAction::Partitioned,
    ] {
        assert!(
            trace
                .iter()
                .any(|e| matches!(e.kind, SimEventKind::Packet { action, .. } if action == kind))
        );
    }
    Ok(trace)
}

#[tokio::test]
async fn seeded_fault_schedule_replays_exactly() -> Result<()> {
    for seed in [0, 119, u64::MAX] {
        let first = chaos(seed).await?;
        assert_eq!(first, chaos(seed).await?);
        assert_ne!(first, chaos(!seed).await?);
    }
    Ok(())
}

#[tokio::test]
async fn bounds_rates_history_and_extreme_clock_values() -> Result<()> {
    let invalid = SimConfig {
        drop_ppm: 1_000_001,
        ..SimConfig::default()
    };
    assert!(SimNetwork::new(0, invalid).is_err());
    let cfg = SimConfig {
        trace_capacity: 2,
        timeout_micros: u64::MAX,
        latency_micros: u64::MAX,
        jitter_micros: u64::MAX,
        reorder_ppm: 1_000_000,
        ..SimConfig::default()
    };
    let net = SimNetwork::new(0, cfg)?;
    let client = net.bind(A, echo)?;
    net.bind(B, echo)?;
    for _ in 0..2 {
        assert_eq!(
            client.call(B, ping(1)).await.unwrap_err().code(),
            StatusCode::TimedOut
        );
        assert_eq!(net.now_micros(), u64::MAX);
        assert_eq!(net.trace().len(), 2);
    }
    Ok(())
}

#[tokio::test]
async fn the_clock_advances_across_idle_intervals_without_skipping_events() -> Result<()> {
    let net = SimNetwork::new(0, SimConfig::default())?;
    let client = net.bind(A, echo)?;
    net.bind(B, echo)?;
    net.advance_to(5_000)?;
    let mut request = ping(1);
    request.header.deadline_micros = 5_250;
    let call = client.start_call(B, request)?;
    net.advance_to(5_199)?;
    assert_eq!(client.now_micros(), 5_199);
    net.partition(B, A);
    net.advance_to(5_250)?;
    net.heal(B, A);
    assert_eq!(call.await.unwrap_err().code(), StatusCode::TimedOut);
    assert!(net.advance_to(5_000).is_err());
    assert_eq!(client.now_micros(), 5_250);
    assert!(!net.step());
    Ok(())
}
