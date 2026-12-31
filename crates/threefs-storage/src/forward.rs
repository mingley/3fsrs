//! Each hop stages locally before contacting its successor. No local key
//! lock or session admission is held across the network wait. If the session
//! retires between these steps, recovery sees the durable prefix.

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::Transport;
use threefs_proto::{MessageHeader, MessagePacket};

use crate::wire::{Reply, Request};

#[derive(Clone)]
pub(crate) struct Successor<T> {
    pub peer: NodeId,
    pub tail: bool,
    pub transport: T,
}

fn ack(header: &MessageHeader, reply: MessagePacket) -> Result<()> {
    if !reply.header.is_response_to(header) || Reply::decode(&reply)? != Reply::Ack {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "invalid replication acknowledgement",
        ));
    }
    Ok(())
}

pub(crate) async fn handle<T: Transport, F, Fut>(
    next: Option<&Successor<T>>,
    packet: MessagePacket,
    local: F,
) -> Result<MessagePacket>
where
    F: Fn(MessagePacket) -> Fut,
    Fut: Future<Output = Result<MessagePacket>>,
{
    if !Request::is_forward(&packet) {
        return local(packet).await;
    }
    let next = next.ok_or_else(|| {
        ThreeFsError::new(StatusCode::VersionMismatch, "no successor for forwarding")
    })?;
    let (stage, mut onward, commit) = Request::forward_parts(&packet, next.tail)?;

    // The inbound deadline is meaningful only in the sender's clock domain.
    // Start a local budget *before* staging so local I/O consumes it too.
    if packet.header.deadline_micros != 0 {
        let budget = packet
            .header
            .deadline_micros
            .saturating_sub(packet.header.trace_micros);
        if budget == 0 {
            return Err(ThreeFsError::new(
                StatusCode::TimedOut,
                "forwarding deadline elapsed",
            ));
        }
        onward.header.deadline_micros = next
            .transport
            .now_micros()
            .checked_add(budget)
            .ok_or_else(|| {
                ThreeFsError::new(StatusCode::InvalidArgument, "forwarding deadline overflow")
            })?;
    }

    let mut restore = stage.clone();
    let staged = stage.header;
    ack(&staged, local(stage).await?)?;
    onward.header.trace_micros = next.transport.now_micros();
    if onward.header.is_expired(onward.header.trace_micros) {
        return Err(ThreeFsError::new(
            StatusCode::TimedOut,
            "deadline elapsed during stage",
        ));
    }
    let sent = onward.header;
    ack(&sent, next.transport.call(next.peer, onward).await?)?;
    let committed = commit.header;
    match local(commit).await {
        // The staged bytes rotted, but the successor has them and so do we.
        Err(error) if error.code() == StatusCode::ChecksumMismatch => {
            Request::stage_as_restore(&mut restore);
            let restored = restore.header;
            ack(&restored, local(restore).await?)?;
        }
        reply => ack(&committed, reply?)?,
    }
    Reply::Ack.packet(&packet)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Image;
    use std::future::ready;
    use threefs_core::{ChainId, ChainVersion, ChunkId, ChunkVer};
    use threefs_net::{Clock, SimConfig, SimNetwork};

    fn request() -> Result<MessagePacket> {
        Request::Forward(Image {
            version: ChunkVer(7),
            bytes: "payload".into(),
        })
        .packet(ChainId(1), ChainVersion(2), &ChunkId::new(b"k"), 3)
    }

    #[test]
    fn relay_shares_the_frame_and_publishes_only_on_the_last_hop() -> Result<()> {
        let msg = request()?;
        for last in [false, true] {
            let (stage, onward, commit) = Request::forward_parts(&msg, last)?;
            for frame in [&stage, &onward] {
                assert_eq!(frame.payload.bytes().as_ptr(), msg.payload.bytes().as_ptr());
                assert_eq!(frame.payload.bytes().len(), msg.payload.bytes().len());
            }
            assert!(matches!(Request::decode(&stage)?.3, Request::Stage(_)));
            match Request::decode(&onward)?.3 {
                Request::Forward(_) => assert!(!last),
                Request::Publish(_) => assert!(last),
                _ => panic!("unexpected successor method"),
            }
            assert_eq!(Request::decode(&commit)?.3, Request::Commit(ChunkVer(7)));
        }
        Ok(())
    }

    #[tokio::test]
    async fn stage_consumes_the_remaining_budget_in_the_successors_clock() -> Result<()> {
        let net = SimNetwork::new(82, SimConfig::default())?;
        net.advance_to(70_260)?;
        let next = Successor {
            peer: NodeId(2),
            tail: false,
            transport: net.bind(NodeId(1), |_| unreachable!())?,
        };
        net.bind(next.peer, |p| {
            assert_eq!(p.header.trace_micros, 70_340);
            assert_eq!(p.header.deadline_micros, 70_600);
            Reply::Ack.packet(&p)
        })?;
        let mut msg = request()?;
        msg.header.trace_micros = 1_000;
        let local = |p: MessagePacket| {
            if matches!(Request::decode(&p).unwrap().3, Request::Stage(_)) {
                net.advance_to(net.now_micros() + 40).unwrap();
            }
            ready(Reply::Ack.packet(&p))
        };
        // Stage ends exactly at the first budget limit, so no send is allowed.
        msg.header.deadline_micros = 1_040;
        let err = handle(Some(&next), msg.clone(), local).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::TimedOut);
        assert!(!net.step());
        msg.header.deadline_micros = 1_300;
        let reply = handle(Some(&next), msg.clone(), local).await?;
        assert!(reply.header.is_response_to(&msg.header));
        Ok(())
    }

    #[tokio::test]
    async fn malformed_ack_never_causes_a_local_commit() -> Result<()> {
        let net = SimNetwork::new(73, SimConfig::default())?;
        let next = Successor {
            peer: NodeId(2),
            tail: false,
            transport: net.bind(NodeId(1), |_| unreachable!())?,
        };
        net.bind(next.peer, |p| {
            Ok(p.response(bytes::Bytes::from_static(&[1, 0])))
        })?;
        let err = handle(Some(&next), request()?, |p| {
            assert!(matches!(Request::decode(&p).unwrap().3, Request::Stage(_)));
            ready(Reply::Ack.packet(&p))
        })
        .await
        .unwrap_err();
        assert_eq!(err.code(), StatusCode::InvalidArgument);
        Ok(())
    }
}

#[cfg(test)]
mod simulation;
