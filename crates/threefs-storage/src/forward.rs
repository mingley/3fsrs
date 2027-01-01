//! Each hop stages locally before its successor stages or publishes. No local
//! key lock or session admission is held across the network wait. If the
//! session retires between these steps, recovery sees the durable prefix.
//!
//! # Sending an image ahead
//!
//! Waiting for each hop in turn makes a write as slow as three transfers and
//! six syncs in a row. So unless the head is busy, it sends an image along the
//! chain (`Prepare`) while it still stages it. Every hop passes it on at once,
//! writes the data into a free slot and syncs it. Then a small `Confirm` goes down the
//! chain. It adds the log records in the same order as `Forward` would: a hop
//! stages, asks its successor, and commits once that one has answered.
//!
//! This changes when bytes travel, but no durable state that can arise:
//!
//! * **A prepared image is nothing yet.** It has no log record and no place in
//!   the index. Reads, scans, recovery and other writes of the key do not see
//!   it, and it is gone after a crash or in the next chain version. So it does
//!   not matter whether a `Prepare` is lost, repeated or late, or whether the
//!   head ever stages the image. A late one can at most displace the image of
//!   a newer attempt.
//! * **A `Confirm` is a `Forward` or `Publish` with a short name for the
//!   bytes.** The head sends it only once it has staged the image durably, and
//!   each hop only once it has staged it as well. The name is the attempt, a
//!   number that no two attempts share, not even across restarts of a head
//!   within one chain version. A version number would not do, because a head
//!   that failed to stage can later write other bytes under the same version.
//!   So a confirmed image is always the one that the sender has staged. A late
//!   or repeated `Confirm` acts like a late or repeated `Forward` of that
//!   image, or finds nothing.
//! * **Without the image, the old way is left.** A hop that does not hold the
//!   attempt, or that has any other state of the key than the version before,
//!   answers `NotFound` and changes nothing. The head then forwards the whole
//!   image. Hops that have staged it already recognize it by its bytes.
//!
//! # Patches
//!
//! A small change of a large image travels as a patch. The head first works out
//! the checksums of the result, so that no other hop has to read anything. All
//! the rest is as for complete images, with a patch in the place of the image.
//! It applies only to the version and checksum that it names, so what a hop
//! stages is the image that its predecessor has staged. A hop without this base
//! refuses and changes nothing. Its predecessor then reads back the image that it
//! has just staged and forwards that. The same goes for a successor of a build
//! without patches. So each pair of neighbours uses what both know.
//!
//! Hence what is staged at a successor is staged at its predecessor, and what
//! is published is staged everywhere before, as without preparing. Recovery
//! relies on both and needs no other rule.

use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::Transport;
use threefs_proto::{MessageHeader, MessagePacket};

use crate::wire::{Image, Patch, PatchStep, Reply, Request, Sums};

/// Send ahead while this node has fewer writes in progress as a head. It only
/// saves waiting. With more writes than this the processors and the shared
/// syncs are busy anyway, and the additional messages cost more than they save.
const MAX_AHEAD: usize = 4;

/// How many writes a node is forwarding as a head.
#[derive(Clone, Default)]
pub(crate) struct Load(Arc<AtomicUsize>);

struct Flight<'a>(&'a Load, usize);

impl Load {
    fn enter(&self) -> Flight<'_> {
        Flight(self, self.0.fetch_add(1, Ordering::Relaxed))
    }
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
pub(crate) struct Successor<T> {
    pub peer: NodeId,
    pub tail: bool,
    /// Only for a head that may send images ahead.
    pub early: Option<Load>,
    pub transport: T,
}

/// Unique within this process, and with a random start also among others.
fn next_attempt() -> u64 {
    static NEXT: LazyLock<AtomicU64> =
        LazyLock::new(|| AtomicU64::new(RandomState::new().hash_one(std::process::id())));
    NEXT.fetch_add(1, Ordering::Relaxed)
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

impl<T: Transport> Successor<T> {
    /// The inbound deadline is meaningful only in the sender's clock domain.
    /// Turn what is left of it into a local one. Do so *before* any local work
    /// so that this consumes it too.
    fn deadline(&self, inbound: &MessageHeader) -> Result<u64> {
        if inbound.deadline_micros == 0 {
            return Ok(0);
        }
        let budget = inbound.deadline_micros.saturating_sub(inbound.trace_micros);
        if budget == 0 {
            return Err(ThreeFsError::new(
                StatusCode::TimedOut,
                "forwarding deadline elapsed",
            ));
        }
        let deadline = self.transport.now_micros().checked_add(budget);
        deadline.ok_or_else(|| {
            ThreeFsError::new(StatusCode::InvalidArgument, "forwarding deadline overflow")
        })
    }

    async fn send(&self, packet: MessagePacket, deadline: u64) -> Result<()> {
        let (sent, reply) = self.call(packet, deadline).await?;
        ack(&sent, reply)
    }

    /// Returns the header as sent, with the reply.
    async fn call(
        &self,
        mut packet: MessagePacket,
        deadline: u64,
    ) -> Result<(MessageHeader, MessagePacket)> {
        packet.header.deadline_micros = deadline;
        packet.header.trace_micros = self.transport.now_micros();
        if packet.header.is_expired(packet.header.trace_micros) {
            return Err(ThreeFsError::new(
                StatusCode::TimedOut,
                "deadline elapsed before forwarding",
            ));
        }
        let sent = packet.header;
        Ok((sent, self.transport.call(self.peer, packet).await?))
    }

    /// Whether the successor took a patch. One of an older build cannot, and
    /// the transport knows so. It then gets the image, as if it lacked the base.
    async fn send_patch(&self, packet: MessagePacket, deadline: u64) -> Result<bool> {
        match self.call(packet, deadline).await {
            Err(error) if error.code() == StatusCode::Unimplemented => Ok(false),
            result => result.and_then(|(sent, reply)| took(&sent, reply)),
        }
    }
}

fn took(sent: &MessageHeader, reply: MessagePacket) -> Result<bool> {
    if reply.header.is_response_to(sent) && Reply::decode(&reply)? == Reply::Unpatched {
        return Ok(false);
    }
    ack(sent, reply).map(|()| true)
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
    let run = async |packet: MessagePacket| {
        let sent = packet.header;
        ack(&sent, local(packet).await?)
    };
    if !Request::is_forward(&packet) {
        return local(packet).await;
    }
    if Request::is_patch(&packet) {
        return patch(next, packet, local).await;
    }
    if Request::is_early(&packet) {
        let Some(next) = next else {
            return local(packet).await;
        };
        let deadline = next.deadline(&packet.header)?;
        if let Some(commit) = Request::confirmed_commit(&packet)? {
            run(packet.clone()).await?;
            next.send(packet.clone(), deadline).await?;
            run(commit).await?;
        } else {
            // If the successor misses out, it says so when asked to confirm.
            let onward = next.send(packet.clone(), deadline);
            tokio::join!(run(packet.clone()), onward).0?;
        }
        return Reply::Ack.packet(&packet);
    }
    let next = next.ok_or_else(|| {
        ThreeFsError::new(StatusCode::VersionMismatch, "no successor for forwarding")
    })?;
    let (stage, onward, commit) = Request::forward_parts(&packet, next.tail)?;
    let deadline = next.deadline(&packet.header)?;
    let mut restore = stage.clone();
    let flight = next.early.as_ref().map(Load::enter);
    let confirmed = if flight.as_ref().is_some_and(|f| f.1 < MAX_AHEAD) {
        let (ahead, confirm) = Request::early_packets(&stage, next_attempt())?;
        // A failure to stage ends the attempt without waiting for the others.
        let (_, arrived) = tokio::try_join!(run(stage), async {
            Ok(next.send(ahead, deadline).await.is_ok())
        })?;
        if arrived {
            match next.send(confirm, deadline).await {
                Err(error) if error.code() == StatusCode::NotFound => false,
                result => result.map(|()| true)?,
            }
        } else {
            false
        }
    } else {
        run(stage).await?;
        false
    };
    if !confirmed {
        next.send(onward, deadline).await?;
    }
    match run(commit).await {
        // The staged bytes rotted, but the successor has them and so do we.
        Err(error) if error.code() == StatusCode::ChecksumMismatch => {
            Request::stage_as_restore(&mut restore);
            run(restore).await?;
        }
        result => result?,
    }
    Reply::Ack.packet(&packet)
}

async fn patch<T: Transport, F, Fut>(
    next: Option<&Successor<T>>,
    packet: MessagePacket,
    local: F,
) -> Result<MessagePacket>
where
    F: Fn(MessagePacket) -> Fut,
    Fut: Future<Output = Result<MessagePacket>>,
{
    let (chain, epoch, id, Request::Patch(step, mut patch)) = Request::decode(&packet)? else {
        unreachable!("checked by the caller");
    };
    let deadline = next.map_or(Ok(0), |next| next.deadline(&packet.header))?;
    let request = |request: Request| request.packet(chain, epoch, &id, packet.header.request_id);
    let run = async |packet: MessagePacket| {
        let sent = packet.header;
        took(&sent, local(packet).await?)
    };
    if let PatchStep::Prepare { .. } = step {
        let onward = async {
            if let Some(next) = next {
                // If the successor misses out, it says so when asked to confirm.
                let _ = next.send_patch(packet.clone(), deadline).await;
            }
        };
        let taken = tokio::join!(run(packet.clone()), onward).0?;
        let reply = if taken { Reply::Ack } else { Reply::Unpatched };
        return reply.packet(&packet);
    }
    if patch.sums == Sums::default() {
        // This is the head.
        let resolve = request(Request::Patch(PatchStep::Resolve, patch.clone()))?;
        match Reply::decode(&local(resolve).await?)? {
            Reply::Resolved(sums) => patch.sums = sums,
            _ => return Reply::Unpatched.packet(&packet),
        }
    }
    let step = |step| request(Request::Patch(step, patch.clone()));
    let Some(next) = next else {
        let taken = run(step(PatchStep::Publish)?).await?;
        let reply = if taken { Reply::Ack } else { Reply::Unpatched };
        return reply.packet(&packet);
    };
    let stage = step(PatchStep::Stage)?;
    let flight = next.early.as_ref().map(Load::enter);
    let mut confirmed = false;
    if flight.as_ref().is_some_and(|f| f.1 < MAX_AHEAD) {
        let attempt = next_attempt();
        let ahead = step(PatchStep::Prepare { attempt })?;
        let (staged, arrived) = tokio::try_join!(run(stage), async {
            Ok(matches!(next.send_patch(ahead, deadline).await, Ok(true)))
        })?;
        if !staged {
            return Reply::Unpatched.packet(&packet);
        }
        if arrived {
            let version = patch.version;
            let confirm = request(Request::Confirm { attempt, version })?;
            confirmed = match next.send(confirm, deadline).await {
                Err(error) if error.code() == StatusCode::NotFound => false,
                result => result.map(|()| true)?,
            };
        }
    } else if !run(stage).await? {
        return Reply::Unpatched.packet(&packet);
    }
    if !confirmed {
        let onward = if next.tail {
            PatchStep::Publish
        } else {
            PatchStep::Forward
        };
        if !next.send_patch(step(onward)?, deadline).await? {
            let whole = staged(&local, request(Request::Inspect)?, &patch).await?;
            let whole = if next.tail {
                Request::Publish(whole)
            } else {
                Request::Forward(whole)
            };
            next.send(request(whole)?, deadline).await?;
        }
    }
    // The bytes came from here just now, so there is nothing to restore.
    if !run(request(Request::Commit(patch.version))?).await? {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "invalid local commit",
        ));
    }
    Reply::Ack.packet(&packet)
}

/// The complete image that a patch made here.
async fn staged<F, Fut>(local: &F, inspect: MessagePacket, patch: &Patch) -> Result<Image>
where
    F: Fn(MessagePacket) -> Fut,
    Fut: Future<Output = Result<MessagePacket>>,
{
    match Reply::decode(&local(inspect).await?)? {
        Reply::View(view) => view.pending.filter(|image| image.version == patch.version),
        _ => None,
    }
    .ok_or_else(|| {
        // Another message has finished this write, or a crash has undone it.
        ThreeFsError::new(
            StatusCode::Unavailable,
            "patched image is not staged any more",
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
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
            early: None,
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
            early: None,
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

#[cfg(test)]
mod chaos;
