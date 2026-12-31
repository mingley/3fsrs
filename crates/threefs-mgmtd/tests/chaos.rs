//! Management clients reach two candidate processes through the simulated
//! network. Both candidates share a single serialized lease authority and its
//! virtual clock. Consensus and clock skew are outside this test model.

use std::sync::Arc;

use threefs_core::{
    ChainId, LocalTargetState, NodeId, PublicTargetState, Result, RoutingInfoVersion, StatusCode,
    TargetId, ThreeFsError,
};
use threefs_mgmtd::{
    Authority, Command, Lease, MemoryStore, RoutingInfo, RoutingService, decode_snapshot,
};
use threefs_net::{Clock, PacketAction, SimConfig, SimEvent, SimEventKind, SimNetwork, Transport};
use threefs_proto::services::{GetRoutingInfo, RpcRequest};
use threefs_proto::{MessagePacket, ServiceId};

const A: NodeId = NodeId(101);
const B: NodeId = NodeId(102);
const ADMIN: NodeId = NodeId(103);
const CHAIN: ChainId = ChainId(1);

// Test-only adapter. The candidate uses its own lease when the packet is
// delivered, never a fresh lease looked up from the authority.
const REGISTER: u16 = 101;
const HEARTBEAT: u16 = 102;
const ROTATE: u16 = 103;

fn request(serial: u64, operation: u16, node: NodeId) -> MessagePacket {
    MessagePacket::request(
        ServiceId::Mgmtd,
        operation,
        serial,
        node.get().to_be_bytes().to_vec(),
    )
}

fn candidate(
    authority: &Arc<Authority>,
    lease: Lease,
) -> impl Fn(MessagePacket) -> Result<MessagePacket> + Send + Sync + 'static {
    let authority = Arc::downgrade(authority);
    move |msg| {
        let db = authority.upgrade().expect("authority alive during RPC");
        let node = NodeId(u32::from_be_bytes(
            msg.payload.as_bytes().try_into().unwrap(),
        ));
        let version = match msg.header.method_id {
            REGISTER => db.apply(lease, Command::Register(node)),
            HEARTBEAT => db.heartbeat(lease, node),
            ROTATE => db.apply(lease, Command::Rotate(CHAIN)),
            _ => unreachable!("unexpected management test operation"),
        }?;
        Ok(msg.response(version.get().to_be_bytes().to_vec()))
    }
}

fn client_only(_: MessagePacket) -> Result<MessagePacket> {
    Err(ThreeFsError::unimplemented("client endpoint"))
}

#[tokio::test]
async fn lost_ack_crash_and_stale_writer_after_takeover() -> Result<()> {
    let network = SimNetwork::new(
        7,
        SimConfig {
            latency_micros: 10,
            timeout_micros: 40,
            ..SimConfig::default()
        },
    )?;
    let db = Arc::new(Authority::new(MemoryStore::default(), network.clone())?);
    let admin = network.bind(ADMIN, client_only)?;
    let first = db.acquire(A, 100)?;
    network.bind(A, candidate(&db, first))?;
    let before = db.snapshot();

    // Losing only the response leaves the operation committed.
    network.partition(A, ADMIN);
    let err = admin
        .call(A, request(1, REGISTER, NodeId(1)))
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::TimedOut);
    let registered = db.snapshot();
    assert!(registered.nodes[&NodeId(1)].online);
    assert_eq!(registered.version.get(), before.version.get() + 1);
    assert!(!before.nodes.contains_key(&NodeId(1)));

    // Losing only the request has the same client-visible failure.
    network.heal(A, ADMIN);
    network.partition(ADMIN, A);
    let err = admin
        .call(A, request(2, REGISTER, NodeId(2)))
        .await
        .unwrap_err();
    assert_eq!(err.code(), StatusCode::TimedOut);
    assert_eq!(db.snapshot(), registered);

    network.crash(A)?;
    network.advance_to(first.until_micros - 1)?;
    assert_eq!(
        db.acquire(B, 100).unwrap_err().code(),
        StatusCode::Unavailable
    );
    assert_eq!(db.primary(), Some(first));

    // The admin sends a mutation to a restarted candidate before expiry.
    // It arrives after B acquires the lease. Both managers are reachable.
    network.heal(ADMIN, A);
    network.restart(A, candidate(&db, first))?;
    let late = admin.start_call(A, request(3, REGISTER, NodeId(3)))?;
    network.advance_to(first.until_micros)?;
    assert_eq!(db.primary(), None);
    let second = db.acquire(B, 100)?;
    assert!(second.epoch > first.epoch);
    network.bind(B, candidate(&db, second))?;
    let live = admin.start_call(B, request(4, REGISTER, NodeId(4)))?;
    assert_eq!(late.await.unwrap_err().code(), StatusCode::VersionMismatch);
    let ack = live.await?;
    let after = db.snapshot();
    assert_eq!(ack.payload.as_bytes(), after.version.get().to_be_bytes());
    assert_eq!(after.version.get(), registered.version.get() + 1);
    assert!(after.nodes[&NodeId(1)].online && after.nodes[&NodeId(4)].online);
    assert!(!after.nodes.contains_key(&NodeId(3)));
    assert_eq!(
        db.renew(first, 100).unwrap_err().code(),
        StatusCode::VersionMismatch
    );
    assert_eq!(
        db.heartbeat(first, NodeId(1)).unwrap_err().code(),
        StatusCode::VersionMismatch
    );
    assert_eq!(
        db.expire_nodes(first, 1).unwrap_err().code(),
        StatusCode::VersionMismatch
    );

    // A later term held by the same node must still reject its original token.
    network.advance_to(second.until_micros)?;
    let third = db.acquire(A, 100)?;
    assert!(third.epoch > second.epoch);
    let stale = db.apply(first, Command::Register(NodeId(5))).unwrap_err();
    assert_eq!(stale.code(), StatusCode::VersionMismatch);
    assert_eq!(db.primary(), Some(third));
    network.advance_to(network.now_micros() + 1)?;
    let extended = db.renew(third, 100)?;
    assert_eq!(third.epoch, extended.epoch);
    assert!(extended.until_micros > third.until_micros);
    let stale = db.apply(third, Command::Register(NodeId(5))).unwrap_err();
    assert_eq!(stale.code(), StatusCode::VersionMismatch);
    assert_eq!(db.primary(), Some(extended));
    assert_eq!(db.snapshot(), after);
    Ok(())
}

// Infer a mutation's execution from delivery, independently of whether its
// response arrived. The last heartbeat time is the request delivery time.
fn delivered(trace: &[SimEvent], serial: u64) -> Option<u64> {
    trace.iter().rev().find_map(|e| match e.kind {
        SimEventKind::Packet {
            request_id,
            response: false,
            action: PacketAction::Delivered,
            ..
        } if request_id == serial => Some(e.at_micros),
        _ => None,
    })
}

const NODES: [NodeId; 4] = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
const TARGETS: [TargetId; 4] = [TargetId(11), TargetId(12), TargetId(13), TargetId(14)];

async fn run(seed: u64) -> Result<(Vec<Arc<RoutingInfo>>, Vec<SimEvent>)> {
    let network = SimNetwork::new(
        seed,
        SimConfig {
            latency_micros: 3,
            jitter_micros: 5,
            drop_ppm: 120_000,
            reorder_ppm: 200_000,
            timeout_micros: 32,
            ..SimConfig::default()
        },
    )?;
    let db = Arc::new(Authority::new(MemoryStore::default(), network.clone())?);
    let lease = db.acquire(A, 100_000)?;
    network.bind(A, candidate(&db, lease))?;
    let relay = RoutingService::new(db.clone());
    network.bind(B, move |msg| relay.handle(msg))?;
    let admin = network.bind(ADMIN, client_only)?;
    for (node, id) in NODES.into_iter().zip(TARGETS) {
        db.apply(lease, Command::Register(node))?;
        db.apply(lease, Command::AddTarget { id, node })?;
    }
    db.apply(
        lease,
        Command::SetChain {
            id: CHAIN,
            targets: TARGETS.to_vec(),
        },
    )?;
    let senders = [
        network.bind(NODES[2], client_only)?,
        network.bind(NODES[3], client_only)?,
    ];

    // Keep two serving targets up while the remaining replicas flap. Rotation
    // can then proceed before, during and after a repair.
    let mut last_seen = [Some(0); 4];
    let mut snapshots = vec![db.snapshot()];
    let mut rotations = 0;
    let mut rejoined = 0;
    let mut lost_acks = 0;
    let mut expired = 0;
    let mut observed = RoutingInfoVersion(0);
    for serial in 1..=384 {
        network.advance_to(network.now_micros() + 1 + network.draw() % 9)?;
        let before = snapshots.last().unwrap();
        let i = 2 + (network.draw() % 2) as usize;
        let mut expected = before.version.get();
        let mut chain_delta = 0;
        match network.draw() % 8 {
            op @ 0..=4 => {
                let (sender, operation) = if op < 3 {
                    (&senders[i - 2], HEARTBEAT)
                } else {
                    (&admin, ROTATE)
                };
                let result = sender.call(A, request(serial, operation, NODES[i])).await;
                let arrival = delivered(&network.trace(), serial);
                if let Some(at) = arrival {
                    if operation == HEARTBEAT {
                        if last_seen[i].replace(at).is_none() {
                            expected += 1;
                            rejoined += 1;
                        }
                    } else {
                        let mut order = before.chains[&CHAIN].targets.clone();
                        let serving = order
                            .iter()
                            .take_while(|id| {
                                before.targets[id].public == PublicTargetState::Serving
                            })
                            .count();
                        assert!(serving >= 2);
                        order[..serving].rotate_left(1);
                        assert_eq!(db.snapshot().chains[&CHAIN].targets, order);
                        expected += 1;
                        chain_delta += 1;
                        rotations += 1;
                    }
                }
                match result {
                    Ok(reply) => {
                        assert!(arrival.is_some());
                        assert_eq!(reply.payload.as_bytes(), expected.to_be_bytes());
                    }
                    Err(error) => {
                        assert_eq!(error.code(), StatusCode::TimedOut);
                        lost_acks += usize::from(arrival.is_some());
                    }
                }
            }
            5 => {
                let now = network.now_micros();
                for j in 0..2 {
                    assert_eq!(db.heartbeat(lease, NODES[j])?, before.version);
                    last_seen[j] = Some(now);
                }
                let mut missing = Vec::new();
                for (j, time) in last_seen.iter_mut().enumerate() {
                    if time.is_some_and(|t| now - t >= 80) {
                        *time = None;
                        missing.push(NODES[j]);
                        if before.targets[&TARGETS[j]].public != PublicTargetState::Offline {
                            chain_delta += 1;
                        }
                    }
                }
                let mut timed_out = db.expire_nodes(lease, 80)?;
                timed_out.sort();
                assert_eq!(timed_out, missing);
                expired += missing.len();
                expected += missing.len() as u64;
            }
            _ => {
                let id = TARGETS[i];
                let state = match before.targets[&id].public {
                    PublicTargetState::Offline if last_seen[i].is_some() => {
                        Some(LocalTargetState::Online)
                    }
                    PublicTargetState::Syncing => Some(LocalTargetState::UpToDate),
                    _ => None,
                };
                if let Some(state) = state {
                    db.apply(
                        lease,
                        Command::Report {
                            chain: CHAIN,
                            id,
                            state,
                            version: before.chains[&CHAIN].version,
                        },
                    )?;
                    expected += 1;
                    chain_delta += 1;
                }
            }
        }

        let after = db.snapshot();
        assert_eq!(db.primary(), Some(lease));
        assert_eq!(
            after.version,
            RoutingInfoVersion(expected),
            "seed={seed} step={serial}"
        );
        assert_eq!(
            after.chains[&CHAIN].version.get(),
            before.chains[&CHAIN].version.get() + chain_delta,
            "seed={seed} step={serial}"
        );
        if after.version == before.version {
            assert_eq!(&after, before);
        }
        if chain_delta != 0 {
            // A delayed report from the old view cannot undo new chain state.
            let stale = Command::Report {
                chain: CHAIN,
                id: TARGETS[0],
                state: LocalTargetState::Offline,
                version: before.chains[&CHAIN].version,
            };
            assert_eq!(
                db.apply(lease, stale).unwrap_err().code(),
                StatusCode::VersionMismatch
            );
            assert_eq!(db.snapshot(), after);
        }
        let mut members = after.chains[&CHAIN].targets.clone();
        members.sort();
        assert_eq!(members, TARGETS);
        for (j, node) in NODES.iter().enumerate() {
            assert_eq!(after.nodes[node].online, last_seen[j].is_some());
            if last_seen[j].is_none() {
                assert_eq!(
                    after.targets[&TARGETS[j]].public,
                    PublicTargetState::Offline
                );
            }
        }
        if serial % 16 == 0 {
            // Refresh through a real follower relay. A dropped refresh must
            // leave the client at its previous version until another succeeds.
            let request = GetRoutingInfo {
                cluster: 0,
                known_version: observed,
            }
            .encode_request(serial)?;
            match admin.call(B, request).await {
                Ok(reply) => {
                    let answer = GetRoutingInfo::decode_response(serial, &reply)?;
                    assert_eq!(answer.version, after.version);
                    if answer.version == observed {
                        assert!(answer.snapshot.is_empty());
                    } else {
                        assert!(answer.version > observed);
                        assert_eq!(decode_snapshot(&answer.snapshot)?, *after);
                        observed = answer.version;
                    }
                }
                Err(error) => assert_eq!(error.code(), StatusCode::TimedOut),
            }
        }
        snapshots.push(after);
    }
    network.crash(B)?;
    assert!(observed > snapshots[0].version);
    assert!(rotations > 0 && rejoined > 0 && lost_acks > 0 && expired > 0);
    Ok((snapshots, network.trace()))
}

#[tokio::test]
async fn seeded_admin_and_heartbeat_flaps_replay_exactly() -> Result<()> {
    for seed in [0, 0x3f5, u64::MAX] {
        let (history, trace) = run(seed).await?;
        let (replay, replay_trace) = run(seed).await?;
        assert!(
            trace == replay_trace,
            "different packet trace for seed={seed}"
        );
        for (i, (left, right)) in history.iter().zip(replay).enumerate() {
            assert_eq!(left, &right, "different snapshot for seed={seed} step={i}");
        }
    }
    Ok(())
}
