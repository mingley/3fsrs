//! Rust-native RPC envelope and service contracts. Version 1 uses network byte
//! order. The 64-byte header is independent of Rust struct layout.
//!
//! | Offset | Bytes | Field |
//! |------:|------:|-------|
//! | 0 | 4 | Byte count after this field |
//! | 4 | 4 | Magic `3FRS` |
//! | 8 | 2 | Protocol major, minor (one byte each) |
//! | 10 | 2 | Flags (bit 0 response, bit 1 LZ4 block) |
//! | 12 | 8 | Service, method, status (0 success), needed [protocol number](protocol), each u16 |
//! | 20 | 8 | Request ID |
//! | 28 | 8 | Deadline in microseconds (0 absent) |
//! | 36 | 8 | Trace ID |
//! | 44 | 8 | Client timestamp in microseconds |
//! | 52 | 4 | Decoded payload length |
//! | 56 | 4 | CRC32C of the payload as transmitted |
//! | 60 | 4 | CRC32C of the preceding 60 bytes, including the payload CRC |
//!
//! A fixed header lets a sender change correlation fields while reusing a
//! snapshot's serialized bytes, compression and checksum. Both checksums detect
//! accidental corruption only. Authentication belongs to a secure transport.

pub mod protocol;
pub mod services;

use std::slice::from_ref;
use std::sync::{Arc, OnceLock};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{
    ImplementationState, Result, StatusCode, SubsystemInfo, ThreeFsError, crc32c, crc32c_combine,
    crc32c_extend,
};

const MAGIC: &[u8; 4] = b"3FRS";
pub const PROTOCOL_MAJOR_VERSION: u8 = 1;
pub const PROTOCOL_MINOR_VERSION: u8 = 0;
pub const HEADER_LEN: usize = 64;
/// Individual RPCs are bounded on **both** sides of compression. Larger data
/// transfers must be split or use a separate bulk transfer mechanism.
pub const MAX_PAYLOAD_LEN: usize = 8 * 1024 * 1024;
/// Total encoded length, including the four-byte length prefix.
pub const MAX_FRAME_LEN: usize = HEADER_LEN + MAX_PAYLOAD_LEN;
const MAX_DIAGNOSTIC_LEN: usize = 4096;
const RESPONSE: u16 = 1;
const LZ4: u16 = 2;

fn invalid(reason: &'static str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, reason)
}

/// Nothing was sent, so this is as harmless as calling an unknown method. The
/// caller can do what older builds did instead.
fn too_old(needs: u8, peer: u8) -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::Unimplemented,
        format!("the peer speaks protocol {peer}, but this needs {needs}"),
    )
}

/// Logical RPC service identifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)] // u16 in a frame, but this keeps packets small and cheap to move
pub enum ServiceId {
    Mgmtd = 1,
    Meta = 2,
    Storage = 3,
    EcWorker = 4,
    GcWorker = 5,
}

impl TryFrom<u16> for ServiceId {
    type Error = ThreeFsError;

    fn try_from(id: u16) -> Result<Self> {
        match id {
            1 => Ok(Self::Mgmtd),
            2 => Ok(Self::Meta),
            3 => Ok(Self::Storage),
            4 => Ok(Self::EcWorker),
            5 => Ok(Self::GcWorker),
            _ => Err(invalid("unknown RPC service")),
        }
    }
}

/// Application-visible fields. Version, compression flags, lengths and CRCs
/// are derived from the codec and immutable payload, never supplied by callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageHeader {
    pub service: ServiceId,
    pub method_id: u16,
    pub request_id: u64,
    pub is_response: bool,
    /// Only error responses carry a status. Their payload is a UTF-8 diagnostic.
    pub status: Option<StatusCode>,
    /// Absolute time on the agreed RPC clock. Zero disables deadline checking.
    pub deadline_micros: u64,
    /// Opaque caller-supplied trace context, echoed in responses.
    pub trace_id: u64,
    /// Optional client timestamp, on the same clock as the deadline.
    pub trace_micros: u64,
    /// The lowest [protocol number](protocol) with which a receiver can
    /// understand the message. The sender checks it against the peer's number.
    pub needs: u8,
    /// What the other side speaks, as far as this side knows. A server's
    /// transport sets it in requests, and replies go by it. Not transmitted.
    pub peer: u8,
}

impl MessageHeader {
    pub(crate) fn request(service: ServiceId, method_id: u16, request_id: u64) -> Self {
        Self {
            service,
            method_id,
            request_id,
            is_response: false,
            status: None,
            deadline_micros: 0,
            trace_id: 0,
            trace_micros: 0,
            needs: 1,
            peer: protocol::CURRENT,
        }
    }

    /// Fails if a peer with this protocol number cannot understand the message.
    pub fn check_peer(&self, number: u8) -> Result<()> {
        if self.needs > number {
            return Err(too_old(self.needs, number));
        }
        Ok(())
    }

    #[must_use]
    pub fn is_expired(&self, now_micros: u64) -> bool {
        self.deadline_micros != 0 && now_micros >= self.deadline_micros
    }

    #[must_use]
    pub fn is_response_to(&self, request: &Self) -> bool {
        self.is_response
            && !request.is_response
            && *self
                == Self {
                    is_response: true,
                    status: self.status,
                    needs: self.needs,
                    peer: self.peer,
                    ..*request
                }
    }

    fn validate(&self, decoded_len: usize) -> Result<()> {
        if decoded_len > MAX_PAYLOAD_LEN {
            return Err(invalid("RPC payload exceeds size limit"));
        }
        if self.status.is_some() && (!self.is_response || decoded_len > MAX_DIAGNOSTIC_LEN) {
            return Err(invalid("invalid RPC error envelope"));
        }
        Ok(())
    }
}

/// Immutable serialized content. Cloning shares the logical bytes and optional
/// compressed bytes. Neither a new request ID nor a new deadline requires
/// re-checksumming the body.
#[derive(Debug, Clone)]
pub struct RawPayload {
    plain: Plain,
    compressed: Option<Bytes>,
}

#[derive(Debug, Clone)]
enum Plain {
    Whole {
        bytes: Bytes,
        /// Of what goes over the wire.
        crc: u32,
    },
    Parts(Arc<Parts>),
}

/// Pieces that follow each other. Most payloads in this form are sent as they
/// are, or never leave the process. The rest is made when someone asks for it.
#[derive(Debug)]
struct Parts {
    /// None of them is empty.
    pieces: Vec<Bytes>,
    /// What [`RawPayload::know`] was told, by position.
    known: Vec<(usize, u32)>,
    len: usize,
    crc: OnceLock<u32>,
    whole: OnceLock<Bytes>,
}

impl<T: Into<Bytes>> From<T> for RawPayload {
    fn from(value: T) -> Self {
        let bytes = value.into();
        Self {
            plain: Plain::Whole {
                crc: crc32c(&bytes),
                bytes,
            },
            compressed: None,
        }
    }
}

impl PartialEq for RawPayload {
    fn eq(&self, other: &Self) -> bool {
        self.compressed == other.compressed && self.bytes() == other.bytes()
    }
}

impl Eq for RawPayload {}

impl RawPayload {
    /// The concatenation of these pieces, without copying them. Its checksum is
    /// not computed before [`Self::seal`].
    #[must_use]
    pub fn from_pieces(mut pieces: Vec<Bytes>) -> Self {
        pieces.retain(|piece| !piece.is_empty());
        Self {
            plain: Plain::Parts(Arc::new(Parts {
                len: pieces.iter().map(Bytes::len).sum(),
                pieces,
                known: Vec::new(),
                crc: OnceLock::new(),
                whole: OnceLock::new(),
            })),
            compressed: None,
        }
    }

    /// Compute the checksum now, if it is not known yet. It is then shared by
    /// all clones. Encoding a header does the same, maybe on a busier task.
    pub fn seal(&self) -> u32 {
        match &self.plain {
            Plain::Whole { crc, .. } => *crc,
            Plain::Parts(parts) => *parts.crc.get_or_init(|| {
                let pieces = parts.pieces.iter().enumerate();
                pieces.fold(0, |crc, (at, piece)| {
                    match parts.known.iter().find(|(known, _)| *known == at) {
                        Some((_, sum)) => crc32c_combine(crc, *sum, piece.len() as u64),
                        None => crc32c_extend(crc, piece),
                    }
                })
            }),
        }
    }

    /// The CRC32C of `data` is already known. This saves [`Self::seal`] from
    /// reading it, if this very memory is one of the pieces and nobody else has
    /// this payload yet. The receiver would notice a wrong value.
    pub fn know(&mut self, data: &Bytes, crc: u32) {
        if let Plain::Parts(parts) = &mut self.plain
            && let Some(parts) = Arc::get_mut(parts)
            && let Some(at) = parts
                .pieces
                .iter()
                .position(|piece| piece.as_ptr() == data.as_ptr() && piece.len() == data.len())
        {
            parts.known.push((at, crc));
        }
    }

    /// Prepare a reusable LZ4 block. Keep the original representation if the
    /// compressed block would not save any bytes.
    pub fn compressed(value: impl Into<Bytes>) -> Result<Self> {
        let plain = value.into();
        if plain.len() > MAX_PAYLOAD_LEN {
            return Err(invalid("RPC payload exceeds size limit"));
        }
        let compressed = lz4_flex::block::compress(&plain);
        if compressed.len() >= plain.len() {
            return Ok(Self::from(plain));
        }
        Ok(Self {
            plain: Plain::Whole {
                crc: crc32c(&compressed),
                bytes: plain,
            },
            compressed: Some(compressed.into()),
        })
    }

    #[must_use]
    pub fn is_compressed(&self) -> bool {
        self.compressed.is_some()
    }

    /// The logical bytes in one piece. This copies them the first time if they
    /// are not.
    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        match &self.plain {
            Plain::Whole { bytes, .. } => bytes,
            Plain::Parts(parts) => match &parts.pieces[..] {
                [one] => one,
                pieces => parts.whole.get_or_init(|| pieces.concat().into()),
            },
        }
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.bytes()
    }

    /// The logical bytes in the pieces in which they are at hand.
    #[must_use]
    pub fn pieces(&self) -> &[Bytes] {
        match &self.plain {
            Plain::Whole { bytes, .. } => from_ref(bytes),
            Plain::Parts(parts) => &parts.pieces,
        }
    }

    /// Number of logical bytes.
    #[must_use]
    #[allow(clippy::len_without_is_empty)] // nobody asks
    pub fn len(&self) -> usize {
        match &self.plain {
            Plain::Whole { bytes, .. } => bytes.len(),
            Plain::Parts(parts) => parts.len,
        }
    }

    /// The representation that follows the header in a frame.
    #[must_use]
    pub fn wire_bytes(&self) -> &[u8] {
        self.compressed.as_ref().unwrap_or_else(|| self.bytes())
    }

    /// The same without copying anything.
    #[must_use]
    pub fn wire_pieces(&self) -> &[Bytes] {
        match &self.compressed {
            Some(wire) => from_ref(wire),
            None => self.pieces(),
        }
    }

    #[must_use]
    pub fn wire_len(&self) -> usize {
        self.compressed.as_ref().map_or(self.len(), Bytes::len)
    }

    fn decode(wire: Bytes, compressed: bool, len: usize, wire_crc: u32) -> Result<Self> {
        if crc32c(&wire) != wire_crc {
            return Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                "RPC payload CRC32C mismatch",
            ));
        }
        if !compressed {
            if len != wire.len() {
                return Err(invalid("incorrect uncompressed RPC length"));
            }
            return Ok(Self {
                plain: Plain::Whole {
                    bytes: wire,
                    crc: wire_crc,
                },
                compressed: None,
            });
        }
        // Version 1 only sends beneficial compression. Reject impossible LZ4
        // ratios before allocating (a match-length byte adds at most 255).
        if len <= wire.len() || len > wire.len() * 255 {
            return Err(invalid("invalid RPC compression lengths"));
        }
        let mut plain = vec![0; len];
        let written = lz4_flex::block::decompress_into(&wire, &mut plain)
            .map_err(|_| invalid("malformed LZ4 payload"))?;
        if written != len {
            return Err(invalid("incorrect decompressed RPC length"));
        }
        Ok(Self {
            plain: Plain::Whole {
                bytes: plain.into(),
                crc: wire_crc,
            },
            compressed: Some(wire),
        })
    }
}

/// Reads a payload across its pieces. [`Buf::copy_to_bytes`] shares what lies
/// within one of them.
pub struct PieceReader {
    /// Not empty unless this is the end.
    front: Bytes,
    rest: std::vec::IntoIter<Bytes>,
    remaining: usize,
}

impl PieceReader {
    #[must_use]
    pub fn new(payload: &RawPayload) -> Self {
        let mut rest = payload.pieces().to_vec().into_iter();
        Self {
            front: rest.next().unwrap_or_default(),
            rest,
            remaining: payload.len(),
        }
    }

    fn settle(&mut self) {
        if self.front.is_empty() {
            self.front = self.rest.next().unwrap_or_default();
        }
    }
}

impl Buf for PieceReader {
    fn remaining(&self) -> usize {
        self.remaining
    }

    fn chunk(&self) -> &[u8] {
        &self.front
    }

    fn advance(&mut self, mut count: usize) {
        assert!(count <= self.remaining, "advanced past the end");
        self.remaining -= count;
        while count > 0 {
            let step = count.min(self.front.len());
            self.front.advance(step);
            self.settle();
            count -= step;
        }
    }

    fn copy_to_bytes(&mut self, len: usize) -> Bytes {
        if len <= self.front.len() {
            let bytes = self.front.split_to(len);
            self.remaining -= len;
            self.settle();
            return bytes;
        }
        let mut bytes = BytesMut::with_capacity(len);
        bytes.put(self.take(len));
        bytes.freeze()
    }
}

/// One complete RPC request or response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessagePacket {
    pub header: MessageHeader,
    pub payload: RawPayload,
}

impl MessagePacket {
    pub fn request(
        service: ServiceId,
        method_id: u16,
        request_id: u64,
        payload: impl Into<RawPayload>,
    ) -> Self {
        Self {
            header: MessageHeader::request(service, method_id, request_id),
            payload: payload.into(),
        }
    }

    /// Echo the correlation and timing fields from the original request.
    #[must_use]
    pub fn response(&self, payload: impl Into<RawPayload>) -> Self {
        Self {
            header: MessageHeader {
                is_response: true,
                status: None,
                needs: 1,
                ..self.header
            },
            payload: payload.into(),
        }
    }

    #[must_use]
    pub fn error_response(&self, error: &ThreeFsError) -> Self {
        let message = error.message();
        let cut = message.floor_char_boundary(MAX_DIAGNOSTIC_LEN);
        let mut response = self.response(Bytes::copy_from_slice(&message.as_bytes()[..cut]));
        response.header.status = Some(error.code());
        response
    }

    /// Turn an error reply back into a structured error after correlation.
    pub fn into_result(self) -> Result<Self> {
        match self.header.status {
            None => Ok(self),
            Some(code) => Err(ThreeFsError::new(code, self.diagnostic()?)),
        }
    }

    fn diagnostic(&self) -> Result<&str> {
        std::str::from_utf8(self.payload.as_bytes())
            .map_err(|_| invalid("non-UTF-8 RPC error message"))
    }

    /// Encode only the fixed-size header. The second slice can be passed
    /// directly to a vectored writer, even for cached compressed snapshots.
    pub fn encode_parts(&self) -> Result<([u8; HEADER_LEN], &[u8])> {
        Ok((self.encode_header()?, self.payload.wire_bytes()))
    }

    /// Only the header. The [pieces](RawPayload::wire_pieces) of the payload
    /// have to follow.
    pub fn encode_header(&self) -> Result<[u8; HEADER_LEN]> {
        let h = self.header;
        let len = self.payload.len();
        h.validate(len)?;
        if h.status.is_some() {
            self.diagnostic()?;
        }
        let mut header = [0; HEADER_LEN];
        let mut out = &mut header[..];
        out.put_u32((HEADER_LEN - 4 + self.payload.wire_len()) as u32);
        out.put_slice(MAGIC);
        out.put_u8(PROTOCOL_MAJOR_VERSION);
        out.put_u8(PROTOCOL_MINOR_VERSION);
        let mut flags = if h.is_response { RESPONSE } else { 0 };
        if self.payload.is_compressed() {
            flags |= LZ4;
        }
        out.put_u16(flags);
        out.put_u16(h.service as u16);
        out.put_u16(h.method_id);
        out.put_u16(h.status.map_or(0, u16::from));
        out.put_u16(h.needs.into());
        out.put_u64(h.request_id);
        out.put_u64(h.deadline_micros);
        out.put_u64(h.trace_id);
        out.put_u64(h.trace_micros);
        out.put_u32(len as u32);
        out.put_u32(self.payload.seal());
        let checksum = crc32c(&header[..HEADER_LEN - 4]);
        header[HEADER_LEN - 4..].copy_from_slice(&checksum.to_be_bytes());
        Ok(header)
    }

    /// Coalesce a packet for transports requiring a contiguous frame.
    pub fn encode(&self) -> Result<Bytes> {
        let header = self.encode_header()?;
        let mut frame = BytesMut::with_capacity(HEADER_LEN + self.payload.wire_len());
        frame.extend_from_slice(&header);
        for piece in self.payload.wire_pieces() {
            frame.extend_from_slice(piece);
        }
        Ok(frame.freeze())
    }

    /// Decode exactly one length-prefixed frame. The header is checked before
    /// decompression. An uncompressed payload borrows the frame's allocation.
    pub fn decode(frame: Bytes) -> Result<Self> {
        if !(HEADER_LEN..=MAX_FRAME_LEN).contains(&frame.len()) {
            return Err(invalid("RPC frame outside length limits"));
        }
        let mut input = &frame[..HEADER_LEN];
        if input.get_u32() as usize != frame.len() - 4
            || input.get_u32() != u32::from_be_bytes(*MAGIC)
        {
            return Err(invalid("invalid RPC length or magic"));
        }
        if input.get_u8() != PROTOCOL_MAJOR_VERSION || input.get_u8() != PROTOCOL_MINOR_VERSION {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "unsupported RPC protocol version",
            ));
        }
        let flags = input.get_u16();
        let service = ServiceId::try_from(input.get_u16())?;
        let method_id = input.get_u16();
        let status = match input.get_u16() {
            0 => None,
            // A later build may have more of them. The message stays.
            code => Some(StatusCode::try_from(code).unwrap_or(StatusCode::Internal)),
        };
        let needs = u8::try_from(input.get_u16()).unwrap_or(0);
        if flags & !(RESPONSE | LZ4) != 0 || needs == 0 {
            return Err(invalid("unsupported RPC flags or protocol number"));
        }
        let header = MessageHeader {
            service,
            method_id,
            is_response: flags & RESPONSE != 0,
            status,
            request_id: input.get_u64(),
            deadline_micros: input.get_u64(),
            trace_id: input.get_u64(),
            trace_micros: input.get_u64(),
            needs,
            peer: protocol::CURRENT,
        };
        let len = input.get_u32() as usize;
        let wire_crc = input.get_u32();
        if input.get_u32() != crc32c(&frame[..HEADER_LEN - 4]) {
            return Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                "RPC header CRC32C mismatch",
            ));
        }
        header.validate(len)?;
        let payload =
            RawPayload::decode(frame.slice(HEADER_LEN..), flags & LZ4 != 0, len, wire_crc)?;
        let packet = Self { header, payload };
        if status.is_some() {
            packet.diagnostic()?;
        }
        Ok(packet)
    }
}

/// Encode a one-off request with the default correlation ID (0).
pub fn encode_frame(service: ServiceId, method_id: u16, payload: &[u8]) -> Result<Vec<u8>> {
    if payload.len() > MAX_PAYLOAD_LEN {
        return Err(invalid("RPC payload exceeds size limit"));
    }
    Ok(
        MessagePacket::request(service, method_id, 0, Bytes::copy_from_slice(payload))
            .encode()?
            .into(),
    )
}

#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-proto",
        upstream_path: "src/common/serde, src/fbs/*",
        target_phase: "Phase 1",
        state: ImplementationState::Implemented,
    }
}
