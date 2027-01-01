use std::io;
use std::task::{Context, Poll};
use std::time::Duration;

use threefs_proto::{MAX_PAYLOAD_LEN, RawPayload, ServiceId};
use tokio::io::AsyncWriteExt;

use super::*;

fn packet(id: u64, len: usize) -> MessagePacket {
    let payload: Vec<_> = (0..len).map(|i| (i as u64 * 31 + id) as u8).collect();
    MessagePacket::request(ServiceId::Storage, 1, id, payload)
}

fn push<T>(frames: &mut FrameWriter<T>, packet: MessagePacket, owner: T) {
    let header = packet.encode_parts().unwrap().0;
    frames.push(header, packet, owner);
}

/// Accepts a limited number of bytes and blocks once before each write.
struct Trickle {
    bytes: Vec<u8>,
    step: usize,
    blocked: bool,
}

impl Trickle {
    fn new(step: usize) -> Self {
        Self {
            bytes: Vec::new(),
            step,
            blocked: false,
        }
    }
}

impl AsyncWrite for Trickle {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        slices: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.blocked = !self.blocked;
        if self.blocked {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let mut left = self.step;
        for slice in slices {
            let n = left.min(slice.len());
            self.bytes.extend_from_slice(&slice[..n]);
            left -= n;
        }
        Poll::Ready(Ok(self.step - left))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn short_writes_never_lose_or_repeat_bytes_across_frames() -> Result<()> {
    // More frames than one vectored write takes, some without a payload.
    let packets: Vec<_> = (0..40).map(|i| packet(i, i as usize % 4 * 50)).collect();
    // Some in pieces, one of them in more than one write takes.
    let in_pieces = |(i, mut packet): (usize, MessagePacket)| {
        let size = [1000, 7, if i == 9 { 1 } else { 20 }][i % 3];
        let bytes = packet.payload.bytes().clone();
        let pieces = bytes.chunks(size).map(|piece| bytes.slice_ref(piece));
        packet.payload = RawPayload::from_pieces(pieces.collect());
        packet
    };
    let mut packets = packets;
    packets[9] = packet(9, 150);
    let packets: Vec<_> = packets.into_iter().enumerate().map(in_pieces).collect();
    let mut expected = Vec::new();
    for packet in &packets {
        expected.extend_from_slice(&packet.encode()?);
    }
    for step in [1, 63, 64, 65, 200, 1000, usize::MAX] {
        let mut frames = FrameWriter::new();
        for packet in &packets {
            push(&mut frames, packet.clone(), ());
        }
        let mut out = Trickle::new(step);
        while !frames.is_empty() {
            frames.write(&mut out, |()| true).await?;
        }
        assert!(out.bytes == expected, "step {step}");
    }
    Ok(())
}

#[tokio::test]
async fn obsolete_frames_leave_a_blocked_queue_but_started_ones_finish() -> Result<()> {
    let mut frames = FrameWriter::new();
    for id in 0..4 {
        push(&mut frames, packet(id, 100), id);
    }
    // One write stops inside the first frame. Frames 0 and 2 are then
    // cancelled. Only the second one can still be left out.
    let mut out = Trickle::new(70);
    frames.write(&mut out, |_| true).await?;
    assert_eq!(out.bytes.len(), 70);
    while !frames.is_empty() {
        frames.write(&mut out, |id| id % 2 == 1).await?;
    }
    let mut expected = Vec::new();
    for id in [0, 1, 3] {
        expected.extend_from_slice(&packet(id, 100).encode()?);
    }
    assert!(out.bytes == expected);
    Ok(())
}

#[tokio::test]
async fn a_dead_stream_fails_even_after_its_callers_have_left() {
    let (mut stream, _peer) = tokio::io::duplex(16);
    let mut frames = FrameWriter::new();
    push(&mut frames, packet(1, 0), ());
    assert!(frames.write(&mut stream, |()| false).await.is_ok());
    assert_eq!(frames.written, 16);
    // Dropping a pending write must not restart the frame's time limit.
    for _ in 0..2 {
        let blocked = timeout_at(
            Instant::now() + Duration::from_millis(1),
            frames.write(&mut stream, |()| false),
        );
        assert!(blocked.await.is_err());
    }
    let limit = frames.stalled_at.unwrap();
    assert!(limit < Instant::now() + DEFAULT_TIMEOUT);
    frames.stalled_at = Some(limit - DEFAULT_TIMEOUT);
    let error = frames.write(&mut stream, |()| false).await.unwrap_err();
    assert_eq!(error.code(), StatusCode::TimedOut);
}

#[tokio::test]
async fn frames_of_all_size_classes_survive_any_split_and_retention() -> Result<()> {
    let limit = MAX_BUFFERED - HEADER_LEN;
    let sizes = [
        0,
        5,
        MAX_COPIED - HEADER_LEN,
        MAX_COPIED - HEADER_LEN + 1,
        4096,
        4096,
        40_000,
        65_536,
        limit,
        limit + 1,
        1,
        300_000,
        0,
        1 << 20,
        4096,
        65_536,
        65_536,
        2,
    ];
    let packets: Vec<_> = (0..).zip(sizes).map(|(i, len)| packet(i, len)).collect();
    for step in [977, 4096, 65_536, 1 << 21] {
        let (mut tx, mut rx) = tokio::io::duplex(step);
        let mut wire = Vec::new();
        for packet in &packets {
            wire.extend_from_slice(&packet.encode()?);
        }
        // Repeat, so that later rounds reuse the buffers of dropped packets.
        let rounds = 3;
        let send = tokio::spawn(async move {
            for _ in 0..rounds {
                tx.write_all(&wire).await?;
            }
            Ok::<_, io::Error>(())
        });
        let mut frames = FrameReader::new();
        for _ in 0..rounds {
            // While packets are retained, nothing may overwrite them.
            let mut received = Vec::new();
            for _ in &packets {
                received.push(frames.receive(&mut rx).await?);
            }
            assert!(received == packets, "step {step}");
        }
        send.await.unwrap()?;
        let error = frames.receive(&mut rx).await.unwrap_err();
        assert_eq!(error.code(), StatusCode::Unavailable);
        assert!(frames.buf.capacity() <= MAX_BUFFERED);
        assert!(frames.spare.len() <= MAX_SPARE_BUFFERS);
        for buf in &mut frames.spare {
            assert!(!buf.try_reclaim(MAX_BUFFERED + 1));
        }
        let large: usize = frames.large.iter().map(|(size, _)| size).sum();
        assert!((1..=MAX_SPARE_LARGE).contains(&large));
    }
    Ok(())
}

#[tokio::test]
async fn allocation_follows_received_bytes_and_not_the_advertised_length() -> Result<()> {
    let frame = packet(1, MAX_PAYLOAD_LEN).encode()?;
    let (mut tx, mut rx) = tokio::io::duplex(MAX_FRAME_LEN);
    let mut frames = FrameReader::new();
    let mut sent = 0;
    for end in [4, 100, 5000, 100_000, 1_000_000] {
        tx.write_all(&frame[sent..end]).await?;
        sent = end;
        // Dropping a pending receive retains the partial frame.
        for _ in 0..2 {
            tokio::select! {
                biased;
                _ = frames.receive(&mut rx) => panic!("incomplete frame"),
                () = tokio::task::yield_now() => {}
            }
        }
        assert_eq!(frames.buf.len(), end);
        assert!(
            frames.buf.capacity() <= 2 * MAX_BUFFERED + 8 * end,
            "{} bytes allocated for {end}",
            frames.buf.capacity()
        );
    }
    tx.write_all(&frame[sent..]).await?;
    assert!(frames.receive(&mut rx).await? == packet(1, MAX_PAYLOAD_LEN));
    // The packet owns the large allocation.
    assert_eq!(frames.buf.capacity(), 0);
    Ok(())
}

#[tokio::test]
async fn a_retained_small_packet_does_not_pin_its_neighbors() -> Result<()> {
    let (mut tx, mut rx) = tokio::io::duplex(MAX_WINDOW);
    let mut frames = FrameReader::new();
    for id in 0..2 {
        tx.write_all(&packet(id, 100).encode()?).await?;
    }
    let small = frames.receive(&mut rx).await?;
    let other = frames.receive(&mut rx).await?;
    assert!(frames.buf.try_reclaim(MIN_WINDOW));
    assert_eq!([small, other], [packet(0, 100), packet(1, 100)]);
    Ok(())
}

#[tokio::test]
async fn a_large_allocation_is_reused_only_after_its_packet_and_for_similar_sizes() -> Result<()> {
    let (mut tx, mut rx) = tokio::io::duplex(1 << 20);
    let mut frames = FrameReader::new();
    let mut receive = async |id, len| {
        tx.write_all(&packet(id, len).encode()?).await?;
        let received = frames.receive(&mut rx).await?;
        assert!(received == packet(id, len));
        Ok::<_, ThreeFsError>(received)
    };
    let address = |packet: &MessagePacket| packet.payload.as_bytes().as_ptr() as usize;
    let first = receive(1, 500_000).await?;
    let second = receive(2, 500_000).await?;
    assert_ne!(address(&first), address(&second));
    assert!(first == packet(1, 500_000));
    let expected = address(&first);
    drop(first);
    // Retaining this one would waste most of the free allocation.
    let small = receive(3, 80_000).await?;
    assert_ne!(address(&small), expected);
    let third = receive(4, 450_000).await?;
    assert_eq!(address(&third), expected);
    assert!(second == packet(2, 500_000));
    Ok(())
}

/// Accepts everything at once, like an encrypted stream, but passes it on only
/// when flushed, and blocks once before that.
#[derive(Default)]
struct Buffering {
    held: Vec<u8>,
    sent: usize,
    blocked: bool,
}

impl AsyncWrite for Buffering {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.held.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.blocked = !self.blocked;
        if self.blocked {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.sent = self.held.len();
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn bytes_that_the_stream_still_buffers_are_flushed() -> Result<()> {
    let mut frames = FrameWriter::new();
    let mut stream = Buffering::default();
    for id in 0..3 {
        push(&mut frames, packet(id, 100), ());
        while !frames.is_empty() {
            frames.write(&mut stream, |_| true).await?;
        }
        assert_eq!(stream.sent, (id as usize + 1) * (HEADER_LEN + 100));
    }
    Ok(())
}
