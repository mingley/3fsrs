//! Buffered frame IO for one direction of a stream. Both halves keep their
//! progress in `self`, so dropping a pending future never loses or repeats bytes.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::Poll;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_proto::{HEADER_LEN, MAX_FRAME_LEN, MessagePacket};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::time::{Instant, timeout_at};

use super::{DEFAULT_TIMEOUT, disconnected, expired};

/// Read-ahead adapts to the backlog of small frames within these bounds.
const MIN_WINDOW: usize = 4 * 1024;
const MAX_WINDOW: usize = 32 * 1024;
/// Copy a frame up to this size out of the window. A small packet can then
/// be retained without keeping the read-ahead of its neighbors alive.
const MAX_COPIED: usize = 1024;
/// Larger frames own their allocation. Smaller ones, including one with a
/// 64 KiB payload, are received in a reusable buffer.
const MAX_BUFFERED: usize = 68 * 1024;
/// At most half a MiB per connection. It avoids returning pages to the
/// operating system and faulting them in again for every frame.
const MAX_SPARE_BUFFERS: usize = 7;
/// The same for the allocations of larger frames, in total bytes. Only reuse
/// one for a frame that fills at least a quarter of it.
const MAX_SPARE_LARGE: usize = 2 * 1024 * 1024;
const MAX_WASTE: usize = 4;
/// What a TLS server answers to a plain frame. No valid length looks like it.
const TLS_ALERT: [u8; 2] = [21, 3];
/// Two slices per frame. This is far below every platform's vector limit.
const MAX_SLICES: usize = 64;

pub(super) struct FrameReader {
    buf: BytesMut,
    window: usize,
    /// Handles to earlier buffers, oldest first. They become writable again
    /// when the last packet borrowing from them is dropped.
    spare: VecDeque<BytesMut>,
    /// Larger allocations with their sizes, reused in the same way.
    large: VecDeque<(usize, BytesMut)>,
}

impl FrameReader {
    pub(super) fn new() -> Self {
        Self {
            buf: BytesMut::new(),
            window: MIN_WINDOW,
            spare: VecDeque::new(),
            large: VecDeque::new(),
        }
    }

    /// Ensure space for `additional` bytes after a partial frame, without
    /// exceeding the size limit of a reusable buffer.
    fn make_room(&mut self, additional: usize) {
        let len = self.buf.len();
        if self.buf.try_reclaim(additional) {
            return;
        }
        let mut next = self
            .spare
            .iter_mut()
            .rposition(|buf| buf.try_reclaim(len + additional))
            .and_then(|i| self.spare.remove(i))
            .unwrap_or_else(|| BytesMut::with_capacity(len + additional));
        next.extend_from_slice(&self.buf);
        let mut last = std::mem::replace(&mut self.buf, next);
        last.clear();
        if self.spare.len() == MAX_SPARE_BUFFERS {
            self.spare.pop_front();
        }
        self.spare.push_back(last);
    }

    /// Cancellation-safe receive. Partial frames and any coalesced bytes that
    /// belong to later packets stay buffered between calls.
    pub(super) async fn receive(
        &mut self,
        reader: &mut (impl AsyncRead + Unpin),
    ) -> Result<MessagePacket> {
        loop {
            let len = self.buf.len();
            let mut frame = 0;
            if len >= 4 {
                let body = (&self.buf[..]).get_u32() as usize;
                if self.buf.starts_with(&TLS_ALERT) {
                    return Err(ThreeFsError::new(
                        StatusCode::PermissionDenied,
                        "the peer only accepts connections with a certificate",
                    ));
                }
                if !(HEADER_LEN - 4..=MAX_FRAME_LEN - 4).contains(&body) {
                    return Err(ThreeFsError::new(
                        StatusCode::InvalidArgument,
                        "invalid TCP frame length",
                    ));
                }
                frame = body + 4;
                if len >= frame {
                    return MessagePacket::decode(self.take(frame));
                }
            }
            let missing = frame.saturating_sub(len);
            let read = if frame > MAX_BUFFERED {
                // Grow in proportion to the bytes that have arrived, at most
                // eightfold with the rounding by the vector. An advertised
                // payload length alone never causes a maximum-size allocation.
                // Stop at the end of this frame, so that the next one is
                // neither copied nor kept alive by this allocation.
                if self.buf.capacity() - len < missing && !self.reuse_large(frame) {
                    self.buf.reserve(missing.min(MAX_BUFFERED.max(3 * len)));
                }
                reader
                    .read_buf(&mut (&mut self.buf).limit(missing))
                    .await
                    .map_err(read_error)?
            } else {
                self.window = self.window.max(frame);
                if self.buf.capacity() - len < missing.max(self.window / 4) {
                    self.make_room(self.window - len);
                }
                let spare = self.buf.capacity() - len;
                let read = reader.read_buf(&mut self.buf).await.map_err(read_error)?;
                // A quiet connection returns to a small buffer.
                if read == spare {
                    self.window = self.window.max((self.window * 2).min(MAX_WINDOW));
                } else if len == 0 && read < self.window / 8 {
                    self.window = (self.window / 2).max(MIN_WINDOW);
                }
                read
            };
            if read == 0 {
                return Err(disconnected());
            }
        }
    }

    /// Move a partial frame to an earlier allocation that can hold all of it.
    fn reuse_large(&mut self, frame: usize) -> bool {
        let found = self.large.iter_mut().rposition(|(size, buf)| {
            (frame..=MAX_WASTE * frame).contains(size) && buf.try_reclaim(frame)
        });
        let Some((_, mut buf)) = found.and_then(|i| self.large.remove(i)) else {
            return false;
        };
        buf.extend_from_slice(&self.buf);
        self.buf = buf;
        true
    }

    fn retire_large(&mut self, size: usize, buf: BytesMut) {
        self.large.push_back((size, buf));
        while self.large.iter().map(|(size, _)| size).sum::<usize>() > MAX_SPARE_LARGE {
            self.large.pop_front();
        }
    }

    fn take(&mut self, frame: usize) -> Bytes {
        if frame <= MAX_COPIED {
            let bytes = Bytes::copy_from_slice(&self.buf[..frame]);
            self.buf.advance(frame);
            bytes
        } else if frame > MAX_BUFFERED {
            // Nothing follows in this buffer, see the read limit above. Never
            // recycle it for small frames.
            debug_assert_eq!(self.buf.len(), frame);
            let size = self.buf.capacity();
            let bytes = self.buf.split_to(frame).freeze();
            let rest = std::mem::take(&mut self.buf);
            self.retire_large(size, rest);
            bytes
        } else {
            self.buf.split_to(frame).freeze()
        }
    }
}

/// An encrypted stream reports the end as an error, unless the peer said
/// goodbye, which a killed process cannot do. Frames carry their length, so
/// this never hides a missing part of one.
fn read_error(error: io::Error) -> ThreeFsError {
    match error.kind() {
        io::ErrorKind::UnexpectedEof => disconnected(),
        _ => super::broken(error),
    }
}

struct Frame<T> {
    header: [u8; HEADER_LEN],
    packet: MessagePacket,
    owner: T,
}

/// Encoded frames in transmission order. Whatever has accumulated goes out in
/// one vectored write, but nothing ever waits for more frames to join a batch.
/// The owner of each frame is dropped once its last byte was accepted.
pub(super) struct FrameWriter<T> {
    frames: VecDeque<Frame<T>>,
    /// Bytes of the first frame already on the wire.
    written: usize,
    /// When the first frame has blocked the stream for too long.
    stalled_at: Option<Instant>,
    /// An encrypted stream may still buffer bytes that it accepted.
    unflushed: bool,
}

impl<T> FrameWriter<T> {
    pub(super) fn new() -> Self {
        Self {
            frames: VecDeque::new(),
            written: 0,
            stalled_at: None,
            unflushed: false,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.frames.len()
    }

    /// Whether every byte has reached the socket.
    pub(super) fn is_empty(&self) -> bool {
        self.frames.is_empty() && !self.unflushed
    }

    /// The caller encodes the header, and handles a packet that has none.
    pub(super) fn push(&mut self, header: [u8; HEADER_LEN], packet: MessagePacket, owner: T) {
        self.frames.push_back(Frame {
            header,
            packet,
            owner,
        });
    }

    /// Make some progress on a nonempty queue. Each frame has a bounded time
    /// to complete after it reaches the front. Errors are fatal to the stream.
    ///
    /// While the socket was blocked, the frames behind the first one can have
    /// become obsolete. `keep` decides that again right before a retry. The
    /// first frame was already offered to the socket and always stays, so a
    /// dead stream is detected even if every caller has given up.
    pub(super) async fn write(
        &mut self,
        writer: &mut (impl AsyncWrite + Unpin),
        mut keep: impl FnMut(&T) -> bool,
    ) -> Result<()> {
        let deadline = *self
            .stalled_at
            .get_or_insert_with(|| Instant::now() + DEFAULT_TIMEOUT);
        if self.frames.is_empty() {
            let flush = poll_fn(|cx| Pin::new(&mut *writer).poll_flush(cx));
            timeout_at(deadline, flush).await.map_err(|_| expired())??;
            self.unflushed = false;
            self.stalled_at = None;
            return Ok(());
        }
        let mut retry = false;
        let write = poll_fn(|cx| {
            if retry {
                let mut first = true;
                self.frames
                    .retain(|frame| std::mem::take(&mut first) || keep(&frame.owner));
            }
            retry = true;
            // Do not clear the entire array for a single frame.
            let mut one = [IoSlice::new(&[]); 2];
            let mut many;
            let slices = if self.frames.len() == 1 {
                &mut one[..]
            } else {
                many = [IoSlice::new(&[]); MAX_SLICES];
                &mut many[..]
            };
            let mut count = 0;
            let mut skip = self.written;
            for frame in self.frames.iter().take(MAX_SLICES / 2) {
                for part in [&frame.header[..], frame.packet.payload.wire_bytes()] {
                    let part = &part[skip.min(part.len())..];
                    skip = skip.saturating_sub(HEADER_LEN);
                    if !part.is_empty() {
                        slices[count] = IoSlice::new(part);
                        count += 1;
                    }
                }
                skip = 0;
            }
            Pin::new(&mut *writer).poll_write_vectored(cx, &slices[..count])
        });
        let written = timeout_at(deadline, write).await;
        match written.map_err(|_| expired())?.map_err(super::broken)? {
            0 => Err(disconnected()),
            written => {
                self.advance(written);
                if self.frames.is_empty() {
                    // Do not wait here, so that new frames can join the queue.
                    let flush = poll_fn(|cx| Poll::Ready(Pin::new(&mut *writer).poll_flush(cx)));
                    self.unflushed = match flush.await {
                        Poll::Ready(result) => result.map(|()| false).map_err(super::broken)?,
                        Poll::Pending => true,
                    };
                }
                Ok(())
            }
        }
    }

    fn advance(&mut self, bytes: usize) {
        self.written += bytes;
        while let Some(front) = self.frames.front() {
            let len = HEADER_LEN + front.packet.payload.wire_bytes().len();
            if self.written < len {
                break;
            }
            self.written -= len;
            self.frames.pop_front();
            self.stalled_at = None;
        }
    }
}

#[cfg(test)]
mod tests;
