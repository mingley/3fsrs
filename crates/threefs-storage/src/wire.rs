//! Private RPCs between trusted replicas. Version 1 uses network byte order.
//! A request starts with a schema byte, chain and epoch (u32 each), and an ID.
//! IDs have a u16 byte count. Zero is reserved for an absent scan cursor.
//! Images are a u32 version, a u32 length and the bytes. Decoding an image
//! shares its immutable frame allocation. The outer RPC supplies both CRCs.
//! Read replies carry a one-byte tag. Bit 1 marks a dirty replica, bit 0
//! indicates a committed version. Only a clean hit includes image bytes.
//! Scrub pages return sorted IDs, u32 versions and 32-byte SHA-256 hashes. A
//! hash of zeros stands for a damaged image.
//! The next ID is the first unreturned key and is inclusive on resume.

mod listing;
mod patch;
mod ranges;
mod survey;
pub use patch::{Outline, Patch, PatchStep, Sums};
pub use ranges::{BatchEncoder, ReadPart, SHARED_BYTES};
pub use survey::{Held, MAX_SURVEY, SURVEY_BYTES, Survey};

use std::collections::VecDeque;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use sha2::{Digest, Sha256};
use threefs_chunk::ChunkMeta;
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c,
};
use threefs_proto::{MessagePacket, PieceReader, RawPayload, ServiceId};

use crate::replica::Kind;
use crate::{ListPage, ListQuery};

pub const MAX_KEY: usize = 4096;
pub const MAX_IMAGE: usize = 1 << 20;
pub const MAX_PAGE: u16 = 256;
/// Servers relay these bodies to others without reading them again, so they all
/// keep this format. A change gets a method of its own, whose number in
/// `threefs_proto::protocol` goes into the header, see [`Request::packet`].
const SCHEMA: u8 = 1;
const SURVEY: u16 = 96;
const DIGEST: u16 = 97;
const RAISE: u16 = 98;
const FORGET: u16 = 99;
const INSPECT: u16 = 100;
const STAGE: u16 = 101;
const COMMIT: u16 = 102;
const INSTALL: u16 = 103;
const SCAN: u16 = 104;
const VERIFY: u16 = 105;
const READ: u16 = 106;
const PUBLISH: u16 = 107;
const SCRUB: u16 = 108;
const FORWARD: u16 = 109;
const INSPECT_WRITE: u16 = 110;
const READ_BATCH: u16 = 111;
const LIST: u16 = 112;
const ASSESS: u16 = 113;
const RESTORE: u16 = 114;
const PREPARE: u16 = 115;
const CONFIRM: u16 = 116;
const OUTLINE: u16 = 117;
/// Steps of a patch that only concern the replica itself.
const PATCH: u16 = 118;
/// Those that it passes on to its successor.
const RELAY_PATCH: u16 = 119;

/// What logs and metrics call the private replication methods.
#[must_use]
pub fn peer_method_name(method: u16) -> Option<&'static str> {
    Some(match method {
        SURVEY => "survey",
        DIGEST => "digest",
        RAISE => "raise",
        FORGET => "forget",
        INSPECT => "inspect",
        STAGE => "stage",
        COMMIT => "commit",
        INSTALL => "install",
        SCAN => "scan",
        VERIFY => "verify",
        READ => "read",
        PUBLISH => "publish",
        SCRUB => "scrub",
        FORWARD => "forward",
        INSPECT_WRITE => "inspect_write",
        READ_BATCH => "read_batch",
        LIST => "list",
        ASSESS => "assess",
        RESTORE => "restore",
        PREPARE => "prepare",
        CONFIRM => "confirm",
        OUTLINE => "outline",
        PATCH => "patch",
        RELAY_PATCH => "relay_patch",
        _ => return None,
    })
}

// Schema, count, the largest possible rows, and an inclusive cursor.
const MAX_MANIFEST: usize = 3 + MAX_PAGE as usize * (2 + MAX_KEY + 4 + 32) + 2 + MAX_KEY;
const _: () = assert!(MAX_MANIFEST <= threefs_proto::MAX_PAYLOAD_LEN);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// Resolve at the tail when the selected replica has a pending version.
    Read,
    ReadBatch(Vec<crate::ReadRange>),
    Inspect,
    /// A write starting at offset zero can omit fully covered bytes.
    InspectWrite(u32),
    /// Before a write of so many bytes at an offset. The reply is an outline if
    /// this can be done with a patch, and otherwise that of `InspectWrite`.
    Outline {
        offset: u32,
        len: u32,
    },
    Patch(PatchStep, Patch),
    Stage(Image),
    /// Acknowledge only after the successor and local commit both succeed.
    Forward(Image),
    Publish(Image),
    Commit(ChunkVer),
    Install(Image),
    Scan {
        start: Option<ChunkId>,
        limit: u16,
    },
    Scrub {
        start: Option<ChunkId>,
    },
    /// The keys after this one with their committed versions. Unlike a scrub it
    /// reads nothing but the index, and a busy key is as good as any other.
    Survey {
        after: Option<ChunkId>,
    },
    /// Read the committed images of these sorted keys from the disk, as far as
    /// one reply goes. Keys may change meanwhile, each answer is of its own time.
    Digest(Vec<ChunkId>),
    /// Commit a staged version whose stored bytes are damaged. The image holds
    /// the same bytes and has been published.
    Restore(Image),
    /// Write the bytes of an image, but do not stage it yet. No reader and no
    /// recovery can see them. The header carries the attempt in the place of a
    /// trace, so that all hops can share one body with the head's own stage.
    Prepare {
        attempt: u64,
        image: Image,
    },
    /// Stage what arrived as this attempt, or publish it at the tail.
    Confirm {
        attempt: u64,
        version: ChunkVer,
    },
    /// Raise the floor, or set it for a member that catches up. See `forget.rs`.
    Raise(ChunkVer),
    /// Every member has this floor. Drop these tombstones.
    Forget {
        floor: ChunkVer,
        chunks: Vec<(ChunkId, ChunkVer)>,
    },
    /// Inspect while bypassing the hot cache to check the persisted bytes.
    Verify,
    /// Inspect after a checksum mismatch, to find out what is damaged.
    Assess,
    List {
        query: ListQuery,
        /// Also report tombstones that the query does not select, so that the
        /// caller can compare versions.
        audit: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Image {
    pub version: ChunkVer,
    pub bytes: Bytes,
}

/// Identifies an image whose bytes are gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stamp {
    pub version: ChunkVer,
    pub len: u32,
    pub checksum: u32,
}

impl Stamp {
    pub fn of(meta: &ChunkMeta) -> Self {
        Self {
            version: meta.version,
            len: meta.len,
            checksum: meta.checksum,
        }
    }

    pub fn matches(&self, image: &Image) -> bool {
        (self.version, self.len as usize) == (image.version, image.bytes.len())
            && self.checksum == crc32c(&image.bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct View {
    pub committed: Option<Image>,
    pub pending: Option<Image>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    pub id: ChunkId,
    pub version: ChunkVer,
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub rows: VecDeque<Summary>,
    pub next: Option<ChunkId>,
}

impl Summary {
    /// Instead of a digest, if the replica cannot read its copy.
    pub const DAMAGED: [u8; 32] = [0; 32];
}

impl Manifest {
    fn check(&self) -> Result<()> {
        if self.rows.iter().any(|entry| entry.version.get() == 0) {
            return Err(invalid());
        }
        check_page(self.rows.iter().map(|entry| &entry.id), self.next.as_ref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// Clean hit or absent key.
    Visible(Option<Image>),
    /// The highest committed version here, if any. Never carries a value.
    Dirty(Option<ChunkVer>),
    Batch(Vec<ReadPart>),
    View(View),
    /// The committed image is damaged and only its version is known. An intent
    /// is intact and complete.
    Damaged {
        version: ChunkVer,
        pending: Option<Image>,
    },
    /// The intent is damaged, whether or not the committed image is.
    DamagedIntent {
        committed: Option<ChunkVer>,
        intent: Stamp,
    },
    /// A clean, non-empty value whose entire data region will be replaced.
    /// Its original header still declares the omitted length. Never durable.
    Covered(Image),
    Outline(Outline),
    /// What a patch leads to.
    Resolved(Sums),
    /// The patch does not fit what is here, and nothing changed.
    Unpatched,
    Manifest(Manifest),
    Survey(Survey),
    /// At least one, in the order of the keys.
    Digests(Vec<Held>),
    Ack,
    /// Sorted IDs, with the first unreturned ID as the inclusive cursor.
    Page {
        ids: Vec<ChunkId>,
        next: Option<ChunkId>,
    },
    Listing(ListPage),
    /// Some key of the requested page has a write in flight here. Carries the
    /// committed version of each key in the page that has one.
    Unsettled(Vec<(ChunkId, ChunkVer)>),
}

fn invalid() -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, "invalid storage RPC")
}

fn body(packet: &MessagePacket, response: bool) -> Result<Bytes> {
    check(packet, response)?;
    schema(packet.payload.bytes().clone())
}

fn schema<B: Buf>(mut input: B) -> Result<B> {
    if input.try_get_u8().map_err(|_| invalid())? != SCHEMA {
        return Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            "unsupported storage RPC version",
        ));
    }
    Ok(input)
}

fn check(packet: &MessagePacket, response: bool) -> Result<()> {
    let header = packet.header;
    if header.service != ServiceId::Storage
        || !(SURVEY..=RELAY_PATCH).contains(&header.method_id)
        || header.is_response != response
    {
        return Err(invalid());
    }
    if header.status.is_some() {
        // Enforce the same direction, size and UTF-8 checks for locally
        // constructed errors as for frames decoded by the transport.
        packet.encode_parts()?;
        packet.clone().into_result()?;
    }
    Ok(())
}

fn put_id(out: &mut BytesMut, id: Option<&ChunkId>) -> Result<()> {
    if let Some(key) = id {
        let bytes = key.as_bytes();
        if !(1..=MAX_KEY).contains(&bytes.len()) {
            return Err(invalid());
        }
        out.put_u16(bytes.len() as u16);
        out.extend_from_slice(bytes);
    } else {
        out.put_u16(0);
    }
    Ok(())
}

fn get_key_bytes(input: &mut Bytes) -> Result<Bytes> {
    let len = input.try_get_u16().map_err(|_| invalid())? as usize;
    if len > MAX_KEY || len > input.len() {
        return Err(invalid());
    }
    Ok(input.split_to(len))
}

fn get_id(input: &mut Bytes) -> Result<Option<ChunkId>> {
    let key = get_key_bytes(input)?;
    Ok((!key.is_empty()).then(|| ChunkId::new(key.as_ref())))
}

/// Everything before the image in a request that carries one. The caller
/// appends the version, length and bytes to build a body without a copy.
pub fn image_prefix(chain: ChainId, epoch: ChainVersion, id: &ChunkId) -> Result<BytesMut> {
    let mut out = BytesMut::with_capacity(11 + id.as_bytes().len());
    out.put_u8(SCHEMA);
    out.put_u32(chain.get());
    out.put_u32(epoch.get());
    put_id(&mut out, Some(id))?;
    Ok(out)
}

/// The header alone selects the role of an immutable image body. Clones
/// share both the allocation and the cached wire CRC.
pub fn forward_packet(body: RawPayload) -> MessagePacket {
    MessagePacket::request(ServiceId::Storage, FORWARD, 0, body)
}

/// The same body as a stage for predecessors and a publication for the tail.
pub fn stage_packets(body: RawPayload) -> (MessagePacket, MessagePacket) {
    let stage = MessagePacket::request(ServiceId::Storage, STAGE, 0, body);
    let mut publish = stage.clone();
    publish.header.method_id = PUBLISH;
    (stage, publish)
}

/// A clean read's reply body and the image inside that same allocation.
pub fn read_reply(image: &Image) -> Result<(RawPayload, Image)> {
    let mut out = BytesMut::with_capacity(10 + image.bytes.len());
    out.put_u8(SCHEMA);
    out.put_u8(1);
    image.write(&mut out)?;
    let body = out.freeze();
    let shared = Image {
        version: image.version,
        bytes: body.slice(10..),
    };
    Ok((body.into(), shared))
}

impl Image {
    /// Hash the entire persisted representation, including all retry receipts.
    /// ID and version are compared independently as fields of each row.
    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(&self.bytes).into()
    }

    /// A request body for replaying an image received from another replica.
    pub fn body(&self, chain: ChainId, epoch: ChainVersion, id: &ChunkId) -> Result<RawPayload> {
        let mut out = image_prefix(chain, epoch, id)?;
        out.reserve(8 + self.bytes.len());
        self.write(&mut out)?;
        Ok(out.freeze().into())
    }

    #[cfg(test)]
    pub fn packets(
        &self,
        chain: ChainId,
        epoch: ChainVersion,
        id: &ChunkId,
    ) -> Result<(MessagePacket, MessagePacket)> {
        Ok(stage_packets(self.body(chain, epoch, id)?))
    }

    fn write(&self, out: &mut BytesMut) -> Result<()> {
        if self.bytes.len() > MAX_IMAGE {
            return Err(invalid());
        }
        out.put_u32(self.version.get());
        out.put_u32(self.bytes.len() as u32);
        out.extend_from_slice(&self.bytes);
        Ok(())
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        let version = ChunkVer(input.try_get_u32().map_err(|_| invalid())?);
        let len = input.try_get_u32().map_err(|_| invalid())? as usize;
        if len > MAX_IMAGE || len > input.len() {
            return Err(invalid());
        }
        Ok(Self {
            version,
            bytes: input.split_to(len),
        })
    }
}

impl Request {
    /// Whether a replica with a successor answers only after that one has.
    pub fn is_forward(packet: &MessagePacket) -> bool {
        matches!(
            packet.header.method_id,
            FORWARD | PREPARE | CONFIRM | RELAY_PATCH
        )
    }

    pub fn is_patch(packet: &MessagePacket) -> bool {
        packet.header.method_id == RELAY_PATCH
    }

    /// A read-only query about one key, including its staged image.
    pub fn is_inspect(packet: &MessagePacket) -> bool {
        matches!(packet.header.method_id, INSPECT | ASSESS)
    }

    /// Whether the method is one of the replication methods.
    pub fn is_private(packet: &MessagePacket) -> bool {
        (SURVEY..=RELAY_PATCH).contains(&packet.header.method_id)
    }

    /// The chain and epoch in front of every request, without decoding it.
    pub fn address(packet: &MessagePacket) -> Result<(ChainId, ChainVersion)> {
        let mut input = body(packet, false)?;
        let mut word = || input.try_get_u32().map_err(|_| invalid());
        Ok((ChainId(word()?), ChainVersion(word()?)))
    }

    /// Send the image of a publication to a replica that is still catching up
    /// and may lack earlier versions. Both methods share one body and reply.
    /// A patch needs its base in any case, and is refused without. Older builds
    /// refused all patches then, with an error for the writer.
    pub fn publish_as_install(packet: &mut MessagePacket) {
        debug_assert!(matches!(packet.header.method_id, PUBLISH | PATCH));
        match packet.header.method_id {
            PUBLISH => packet.header.method_id = INSTALL,
            _ => packet.header.needs = 3,
        }
    }

    /// Turn a stage into the restoration of the same image.
    pub fn stage_as_restore(packet: &mut MessagePacket) {
        debug_assert_eq!(packet.header.method_id, STAGE);
        packet.header.method_id = RESTORE;
    }

    pub fn is_read(packet: &MessagePacket) -> bool {
        matches!(packet.header.method_id, READ | READ_BATCH)
    }

    /// Which writes this one can be made together with, if it is one that
    /// carries a new version or confirms it.
    pub fn joins(packet: &MessagePacket) -> Option<Kind> {
        match packet.header.method_id {
            STAGE | PUBLISH | PREPARE | RELAY_PATCH => Some(Kind::Data),
            PATCH => Patch::writes(packet.payload.bytes().get(9..)?).then_some(Kind::Data),
            CONFIRM => Some(Kind::Log),
            _ => None,
        }
    }

    pub fn is_commit(packet: &MessagePacket) -> bool {
        packet.header.method_id == COMMIT
    }

    /// The chunks that this request reads or writes. A scan of many has none.
    pub fn keys(packet: &MessagePacket) -> Vec<ChunkId> {
        match Self::decode(packet) {
            Ok((.., Self::Digest(keys))) => keys,
            Ok((.., Self::ReadBatch(ranges))) => ranges.into_iter().map(|r| r.id).collect(),
            Ok((
                ..,
                Self::Scan { .. }
                | Self::Scrub { .. }
                | Self::Survey { .. }
                | Self::List { .. }
                | Self::Raise(_)
                | Self::Forget { .. },
            )) => Vec::new(),
            Ok((_, _, id, _)) => vec![id],
            Err(_) => Vec::new(),
        }
    }

    /// Whether the replica has to write the bytes of an image.
    pub fn adds_data(packet: &MessagePacket) -> bool {
        matches!(
            packet.header.method_id,
            STAGE | PUBLISH | INSTALL | PREPARE | CONFIRM | PATCH | RELAY_PATCH
        )
    }

    /// Requests that a hot replica can answer from memory.
    pub fn may_skip_disk(packet: &MessagePacket) -> bool {
        matches!(
            packet.header.method_id,
            READ | READ_BATCH | INSPECT | INSPECT_WRITE | OUTLINE | COMMIT
        )
    }

    /// Reuse the validated body and its wire CRC through the entire hop.
    /// Neither staging locally nor changing the last hop to a publication
    /// requires allocating another copy of the image.
    pub fn forward_parts(
        packet: &MessagePacket,
        successor_is_tail: bool,
    ) -> Result<(MessagePacket, MessagePacket, MessagePacket)> {
        let (chain, epoch, id, Self::Forward(image)) = Self::decode(packet)? else {
            return Err(invalid());
        };
        let mut stage = packet.clone();
        stage.header.method_id = STAGE;
        let mut onward = packet.clone();
        if successor_is_tail {
            onward.header.method_id = PUBLISH;
        }
        let commit =
            Self::Commit(image.version).packet(chain, epoch, &id, packet.header.request_id)?;
        Ok((stage, onward, commit))
    }

    /// Whether this belongs to an image that is sent ahead.
    pub fn is_early(packet: &MessagePacket) -> bool {
        matches!(packet.header.method_id, PREPARE | CONFIRM)
    }

    /// The two messages that replace the forwarding of a stage. The first one
    /// shares its body.
    pub fn early_packets(
        stage: &MessagePacket,
        attempt: u64,
    ) -> Result<(MessagePacket, MessagePacket)> {
        let (chain, epoch, id, Self::Stage(image)) = Self::decode(stage)? else {
            return Err(invalid());
        };
        let mut ahead = stage.clone();
        ahead.header.method_id = PREPARE;
        ahead.header.trace_id = attempt;
        let version = image.version;
        let confirm = Self::Confirm { attempt, version };
        let confirm = confirm.packet(chain, epoch, &id, stage.header.request_id)?;
        Ok((ahead, confirm))
    }

    /// The local commit that ends a confirmation. `None` for other requests.
    pub fn confirmed_commit(packet: &MessagePacket) -> Result<Option<MessagePacket>> {
        if packet.header.method_id != CONFIRM {
            return Ok(None);
        }
        let (chain, epoch, id, Self::Confirm { version, .. }) = Self::decode(packet)? else {
            return Err(invalid());
        };
        Self::Commit(version)
            .packet(chain, epoch, &id, packet.header.request_id)
            .map(Some)
    }

    pub fn packet(
        &self,
        chain: ChainId,
        epoch: ChainVersion,
        id: &ChunkId,
        rpc_id: u64,
    ) -> Result<MessagePacket> {
        let capacity = match self {
            Self::ReadBatch(rows) => ranges::request_size(id, rows)?,
            Self::Patch(_, patch) => 11 + id.as_bytes().len() + patch.encoded_len(),
            Self::Stage(image)
            | Self::Forward(image)
            | Self::Publish(image)
            | Self::Restore(image)
            | Self::Prepare { image, .. }
            | Self::Install(image) => {
                if image.bytes.len() > MAX_IMAGE || id.as_bytes().len() > MAX_KEY {
                    return Err(invalid());
                }
                19 + id.as_bytes().len() + image.bytes.len()
            }
            _ => 32,
        };
        let mut out = BytesMut::with_capacity(capacity);
        out.put_u8(SCHEMA);
        out.put_u32(chain.get());
        out.put_u32(epoch.get());
        put_id(&mut out, Some(id))?;
        let mut trace = 0;
        let method = match self {
            Self::Read => READ,
            Self::ReadBatch(rows) => {
                ranges::write_ranges(&mut out, rows)?;
                READ_BATCH
            }
            Self::Inspect => INSPECT,
            Self::InspectWrite(len) if (1..=crate::MAX_VALUE).contains(&(*len as usize)) => {
                out.put_u32(*len);
                INSPECT_WRITE
            }
            Self::InspectWrite(_) => return Err(invalid()),
            Self::Outline { offset, len } => {
                out.put_u32(*offset);
                out.put_u32(*len);
                OUTLINE
            }
            Self::Patch(step, patch) => {
                patch.write(*step, &mut out)?;
                match step {
                    PatchStep::Forward => RELAY_PATCH,
                    PatchStep::Prepare { attempt } => {
                        trace = *attempt;
                        RELAY_PATCH
                    }
                    _ => PATCH,
                }
            }
            Self::Verify => VERIFY,
            Self::Assess => ASSESS,
            Self::List { query, audit } => {
                listing::write_query(&mut out, query, *audit)?;
                LIST
            }
            Self::Forward(image) => {
                image.write(&mut out)?;
                FORWARD
            }
            Self::Stage(image) => {
                image.write(&mut out)?;
                STAGE
            }
            Self::Install(image) => {
                image.write(&mut out)?;
                INSTALL
            }
            Self::Publish(image) => {
                image.write(&mut out)?;
                PUBLISH
            }
            Self::Restore(image) => {
                image.write(&mut out)?;
                RESTORE
            }
            Self::Prepare { attempt, image } => {
                image.write(&mut out)?;
                trace = *attempt;
                PREPARE
            }
            Self::Confirm { attempt, version } => {
                out.put_u64(*attempt);
                out.put_u32(version.get());
                CONFIRM
            }
            Self::Commit(version) => {
                out.put_u32(version.get());
                COMMIT
            }
            Self::Raise(floor) => {
                out.put_u32(floor.get());
                RAISE
            }
            Self::Forget { floor, chunks } => {
                if chunks.len() > usize::from(MAX_PAGE) {
                    return Err(invalid());
                }
                out.put_u32(floor.get());
                out.put_u16(chunks.len() as u16);
                for (id, version) in chunks {
                    put_id(&mut out, Some(id))?;
                    out.put_u32(version.get());
                }
                FORGET
            }
            Self::Scrub { start } => {
                put_id(&mut out, start.as_ref())?;
                SCRUB
            }
            Self::Survey { after } => {
                put_id(&mut out, after.as_ref())?;
                SURVEY
            }
            Self::Digest(keys) => {
                survey::write_keys(&mut out, keys)?;
                DIGEST
            }
            Self::Scan { start, limit } => {
                if !(1..=MAX_PAGE).contains(limit) {
                    return Err(invalid());
                }
                put_id(&mut out, start.as_ref())?;
                out.put_u16(*limit);
                SCAN
            }
        };
        let mut packet = MessagePacket::request(ServiceId::Storage, method, rpc_id, out.freeze());
        packet.header.trace_id = trace;
        match method {
            OUTLINE | PATCH | RELAY_PATCH => packet.header.needs = 2,
            SURVEY | DIGEST => packet.header.needs = 3,
            _ => {}
        }
        Ok(packet)
    }

    pub fn decode(packet: &MessagePacket) -> Result<(ChainId, ChainVersion, ChunkId, Self)> {
        let (chain, epoch, key, request) = Self::parse(packet)?;
        Ok((chain, epoch, ChunkId::new(key.as_ref()), request))
    }

    // Single-key response validation can check a request without copying its key.
    fn parse(packet: &MessagePacket) -> Result<(ChainId, ChainVersion, Bytes, Self)> {
        let mut input = body(packet, false)?;
        let chain = ChainId(input.try_get_u32().map_err(|_| invalid())?);
        let epoch = ChainVersion(input.try_get_u32().map_err(|_| invalid())?);
        let id = get_key_bytes(&mut input)?;
        if id.is_empty() {
            return Err(invalid());
        }
        let request = match packet.header.method_id {
            READ => Self::Read,
            READ_BATCH => Self::ReadBatch(ranges::read_ranges(&id, &mut input)?),
            INSPECT => Self::Inspect,
            INSPECT_WRITE => {
                let len = input.try_get_u32().map_err(|_| invalid())?;
                if !(1..=crate::MAX_VALUE).contains(&(len as usize)) {
                    return Err(invalid());
                }
                Self::InspectWrite(len)
            }
            OUTLINE => Self::Outline {
                offset: input.try_get_u32().map_err(|_| invalid())?,
                len: input.try_get_u32().map_err(|_| invalid())?,
            },
            method @ (PATCH | RELAY_PATCH) => {
                let (step, patch) = Patch::read(&mut input, packet.header.trace_id)?;
                let relayed = matches!(step, PatchStep::Forward | PatchStep::Prepare { .. });
                if relayed != (method == RELAY_PATCH) {
                    return Err(invalid());
                }
                Self::Patch(step, patch)
            }
            VERIFY => Self::Verify,
            ASSESS => Self::Assess,
            LIST => {
                let (query, audit) = listing::read_query(&mut input)?;
                Self::List { query, audit }
            }
            STAGE => Self::Stage(Image::read(&mut input)?),
            FORWARD => Self::Forward(Image::read(&mut input)?),
            PUBLISH => Self::Publish(Image::read(&mut input)?),
            INSTALL => Self::Install(Image::read(&mut input)?),
            RESTORE => Self::Restore(Image::read(&mut input)?),
            PREPARE => Self::Prepare {
                attempt: packet.header.trace_id,
                image: Image::read(&mut input)?,
            },
            CONFIRM => Self::Confirm {
                attempt: input.try_get_u64().map_err(|_| invalid())?,
                version: ChunkVer(input.try_get_u32().map_err(|_| invalid())?),
            },
            COMMIT => Self::Commit(ChunkVer(input.try_get_u32().map_err(|_| invalid())?)),
            RAISE => Self::Raise(ChunkVer(input.try_get_u32().map_err(|_| invalid())?)),
            FORGET => {
                let floor = ChunkVer(input.try_get_u32().map_err(|_| invalid())?);
                let n = input.try_get_u16().map_err(|_| invalid())?;
                if n > MAX_PAGE {
                    return Err(invalid());
                }
                let chunk = |_| {
                    let id = get_id(&mut input)?.ok_or_else(invalid)?;
                    let version = input.try_get_u32().map_err(|_| invalid())?;
                    Ok((id, ChunkVer(version)))
                };
                let chunks = (0..n).map(chunk).collect::<Result<_>>()?;
                Self::Forget { floor, chunks }
            }
            SCRUB => Self::Scrub {
                start: get_id(&mut input)?,
            },
            SURVEY => Self::Survey {
                after: get_id(&mut input)?,
            },
            DIGEST => Self::Digest(survey::read_keys(&mut input)?),
            SCAN => {
                let start = get_id(&mut input)?;
                let limit = input.try_get_u16().map_err(|_| invalid())?;
                if !(1..=MAX_PAGE).contains(&limit) {
                    return Err(invalid());
                }
                Self::Scan { start, limit }
            }
            _ => return Err(invalid()),
        };
        if !input.is_empty() {
            return Err(invalid());
        }
        Ok((chain, epoch, id, request))
    }
}

fn check_page<'a>(
    ids: impl ExactSizeIterator<Item = &'a ChunkId>,
    next: Option<&ChunkId>,
) -> Result<()> {
    if ids.len() > MAX_PAGE as usize {
        return Err(invalid());
    }
    let mut last = None;
    for id in ids {
        if last.is_some_and(|previous| previous >= id) {
            return Err(invalid());
        }
        last = Some(id);
    }
    if next.is_some_and(|key| last.is_none_or(|last| key <= last)) {
        return Err(invalid());
    }
    Ok(())
}

impl Reply {
    pub fn packet(&self, request: &MessagePacket) -> Result<MessagePacket> {
        let op = Request::parse(request)?.3;
        let capacity = match (self, &op) {
            (Self::Batch(parts), Request::ReadBatch(rows)) => {
                let mut encoder = BatchEncoder::new(rows)?;
                for part in parts {
                    encoder.push(part)?;
                }
                return Ok(request.response(encoder.finish()?));
            }
            (Self::Visible(None), Request::Read) => {
                return Ok(request.response(Bytes::from_static(&[SCHEMA, 0])));
            }
            (Self::Dirty(None), Request::Read) => {
                return Ok(request.response(Bytes::from_static(&[SCHEMA, 2])));
            }
            (Self::Visible(Some(image)), Request::Read) if image.bytes.len() <= MAX_IMAGE => {
                10 + image.bytes.len()
            }
            (Self::Dirty(Some(_)), Request::Read) => 6,
            _ => 32,
        };
        let mut out = BytesMut::with_capacity(capacity);
        out.put_u8(SCHEMA);
        match (self, op) {
            (Self::Visible(Some(image)), Request::Read) => {
                out.put_u8(1);
                image.write(&mut out)?;
            }
            (Self::Dirty(Some(version)), Request::Read) => {
                out.put_u8(3);
                out.put_u32(version.get());
            }
            (
                Self::Ack,
                Request::Stage(_)
                | Request::Forward(_)
                | Request::Publish(_)
                | Request::Commit(_)
                | Request::Restore(_)
                | Request::Prepare { .. }
                | Request::Confirm { .. }
                | Request::Raise(_)
                | Request::Forget { .. }
                | Request::Install(_),
            ) => {}
            (Self::Ack, Request::Patch(step, _)) if step != PatchStep::Resolve => out.put_u8(0),
            (Self::Unpatched, Request::Patch(..)) => out.put_u8(1),
            (Self::Resolved(sums), Request::Patch(PatchStep::Resolve, _)) => {
                out.put_u8(2);
                sums.write(&mut out)?;
            }
            (Self::Outline(outline), Request::Outline { .. }) => {
                out.put_u8(8);
                out.put_u32(outline.checksum);
                outline.prefix.write(&mut out)?;
            }
            (Self::Covered(prefix), Request::InspectWrite(_) | Request::Outline { .. }) => {
                out.put_u8(4);
                prefix.write(&mut out)?;
            }
            (Self::Damaged { version, pending }, Request::Assess) => {
                out.put_u8(5 + u8::from(pending.is_some()));
                out.put_u32(version.get());
                if let Some(image) = pending {
                    image.write(&mut out)?;
                }
            }
            (Self::DamagedIntent { committed, intent }, Request::Assess) => {
                out.put_u8(7);
                out.put_u32(committed.map_or(0, ChunkVer::get));
                out.put_u32(intent.version.get());
                out.put_u32(intent.len);
                out.put_u32(intent.checksum);
            }
            (
                Self::View(view),
                Request::Inspect
                | Request::InspectWrite(_)
                | Request::Outline { .. }
                | Request::Verify
                | Request::Assess,
            ) => {
                let mask =
                    u8::from(view.committed.is_some()) | (u8::from(view.pending.is_some()) << 1);
                out.put_u8(mask);
                for image in view.committed.iter().chain(&view.pending) {
                    image.write(&mut out)?;
                }
            }
            (Self::Manifest(page), Request::Scrub { start }) => {
                page.check()?;
                if let Some(start) = start
                    && page.rows.front().map(|entry| &entry.id) != Some(&start)
                {
                    return Err(invalid());
                }
                out.put_u16(page.rows.len() as u16);
                for entry in &page.rows {
                    put_id(&mut out, Some(&entry.id))?;
                    out.put_u32(entry.version.get());
                    out.extend_from_slice(&entry.digest);
                }
                put_id(&mut out, page.next.as_ref())?;
            }
            (Self::Survey(page), Request::Survey { after }) => {
                if !page.follows(after.as_ref()) {
                    return Err(invalid());
                }
                page.write(&mut out)?;
            }
            (Self::Digests(held), Request::Digest(keys)) => {
                if held.len() > keys.len() {
                    return Err(invalid());
                }
                survey::write_held(&mut out, held)?;
            }
            (Self::Page { ids, next }, Request::Scan { start, limit }) => {
                check_page(ids.iter(), next.as_ref())?;
                if ids.len() > limit as usize
                    || ids
                        .first()
                        .zip(start.as_ref())
                        .is_some_and(|(first, from)| first < from)
                {
                    return Err(invalid());
                }
                out.put_u16(ids.len() as u16);
                for id in ids {
                    put_id(&mut out, Some(id))?;
                }
                put_id(&mut out, next.as_ref())?;
            }
            (Self::Listing(page), Request::List { query, audit }) => {
                query.check(page, audit)?;
                listing::write_page(&mut out, page)?;
            }
            (Self::Unsettled(floors), Request::List { .. }) => {
                listing::write_floors(&mut out, floors)?;
            }
            _ => return Err(invalid()),
        }
        Ok(request.response(out.freeze()))
    }

    /// The transport checks correlation against the outstanding request.
    pub fn decode(packet: &MessagePacket) -> Result<Self> {
        if packet.header.method_id == READ_BATCH {
            // Its data may be elsewhere.
            check(packet, true)?;
            let mut input = schema(PieceReader::new(&packet.payload))?;
            let parts = ranges::decode_reply(&mut input)?;
            return match input.has_remaining() {
                true => Err(invalid()),
                false => Ok(Self::Batch(parts)),
            };
        }
        let mut input = body(packet, true)?;
        let reply = match packet.header.method_id {
            LIST => listing::decode_reply(&mut input)?,
            READ => match input.try_get_u8().map_err(|_| invalid())? {
                0 => Self::Visible(None),
                1 => Self::Visible(Some(Image::read(&mut input)?)),
                2 => Self::Dirty(None),
                3 => Self::Dirty(Some(ChunkVer(input.try_get_u32().map_err(|_| invalid())?))),
                _ => return Err(invalid()),
            },
            STAGE | FORWARD | PUBLISH | INSTALL | COMMIT | RESTORE | PREPARE | CONFIRM | RAISE
            | FORGET => Self::Ack,
            PATCH | RELAY_PATCH => match input.try_get_u8().map_err(|_| invalid())? {
                0 => Self::Ack,
                1 => Self::Unpatched,
                2 if packet.header.method_id == PATCH => Self::Resolved(Sums::read(&mut input)?),
                _ => return Err(invalid()),
            },
            INSPECT | INSPECT_WRITE | OUTLINE | VERIFY | ASSESS => {
                let mask = input.try_get_u8().map_err(|_| invalid())?;
                match mask {
                    0..=3 => Self::View(View {
                        committed: (mask & 1 != 0)
                            .then(|| Image::read(&mut input))
                            .transpose()?,
                        pending: (mask & 2 != 0)
                            .then(|| Image::read(&mut input))
                            .transpose()?,
                    }),
                    4 if matches!(packet.header.method_id, INSPECT_WRITE | OUTLINE) => {
                        Self::Covered(Image::read(&mut input)?)
                    }
                    8 if packet.header.method_id == OUTLINE => Self::Outline(Outline {
                        checksum: input.try_get_u32().map_err(|_| invalid())?,
                        prefix: Image::read(&mut input)?,
                    }),
                    5 | 6 if packet.header.method_id == ASSESS => Self::Damaged {
                        version: ChunkVer(input.try_get_u32().map_err(|_| invalid())?),
                        pending: (mask == 6).then(|| Image::read(&mut input)).transpose()?,
                    },
                    7 if packet.header.method_id == ASSESS => {
                        let mut word = || input.try_get_u32().map_err(|_| invalid());
                        Self::DamagedIntent {
                            committed: Some(ChunkVer(word()?)).filter(|v| v.get() != 0),
                            intent: Stamp {
                                version: ChunkVer(word()?),
                                len: word()?,
                                checksum: word()?,
                            },
                        }
                    }
                    _ => return Err(invalid()),
                }
            }
            SCRUB => {
                let n = input.try_get_u16().map_err(|_| invalid())?;
                if n > MAX_PAGE {
                    return Err(invalid());
                }
                let mut rows = VecDeque::with_capacity(n as usize);
                for _ in 0..n {
                    let id = get_id(&mut input)?.ok_or_else(invalid)?;
                    let version = ChunkVer(input.try_get_u32().map_err(|_| invalid())?);
                    let mut digest = [0; 32];
                    input
                        .try_copy_to_slice(&mut digest)
                        .map_err(|_| invalid())?;
                    rows.push_back(Summary {
                        id,
                        version,
                        digest,
                    });
                }
                let page = Manifest {
                    rows,
                    next: get_id(&mut input)?,
                };
                page.check()?;
                Self::Manifest(page)
            }
            SURVEY => Self::Survey(Survey::read(&mut input)?),
            DIGEST => Self::Digests(survey::read_held(&mut input)?),
            SCAN => {
                let n = input.try_get_u16().map_err(|_| invalid())?;
                if n > MAX_PAGE {
                    return Err(invalid());
                }
                let ids = (0..n)
                    .map(|_| get_id(&mut input)?.ok_or_else(invalid))
                    .collect::<Result<Vec<_>>>()?;
                let next = get_id(&mut input)?;
                check_page(ids.iter(), next.as_ref())?;
                Self::Page { ids, next }
            }
            _ => return Err(invalid()),
        };
        if !input.is_empty() {
            return Err(invalid());
        }
        Ok(reply)
    }
}

#[cfg(test)]
#[path = "../../threefs-proto/tests/recorded/mod.rs"]
mod recorded;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn packet(req: Request) -> Result<MessagePacket> {
        req.packet(ChainId(3), ChainVersion(4), &ChunkId::new([0, 0xff]), 42)
    }

    fn malformed(original: &MessagePacket) {
        let data = original.payload.bytes();
        let mut bad = original.clone();
        let mut reject = |bytes: Bytes| {
            bad.payload = bytes.into();
            if bad.header.is_response {
                assert!(Reply::decode(&bad).is_err());
            } else {
                assert!(Request::decode(&bad).is_err());
            }
        };
        for end in 0..data.len() {
            reject(data.slice(..end));
        }
        let mut changed = data.to_vec();
        changed[0] += 1;
        reject(changed.into());
        let mut extra = data.to_vec();
        extra.push(0);
        reject(extra.into());
    }

    #[test]
    fn every_method_roundtrips_and_rejects_partial_or_extended_bodies() -> Result<()> {
        let image = Image {
            version: ChunkVer(1),
            bytes: Bytes::from_static(b"new"),
        };
        let view = Reply::View(View {
            committed: Some(image.clone()),
            pending: Some(Image {
                version: ChunkVer(2),
                bytes: Bytes::new(),
            }),
        });
        let sums = Sums {
            checksum: 5,
            blocks: vec![(0, 6), (3, 7)],
        };
        let patch = |step| {
            let patch = Patch {
                base: ChunkVer(8),
                base_checksum: 3,
                version: ChunkVer(9),
                len: 100_000,
                sums: sums.clone(),
                changes: vec![(4, "ab".into()), (30_000, "cde".into())],
            };
            Request::Patch(step, patch)
        };
        let key = ChunkId::new([0, 0xff]);
        let scan = Request::Scan {
            start: Some(key.clone()),
            limit: MAX_PAGE,
        };
        let page = Reply::Page {
            ids: vec![key.clone()],
            next: Some(ChunkId::new([1])),
        };
        let list = Request::List {
            query: ListQuery {
                prefix: Bytes::from_static(&[0]),
                after: Some(ChunkId::new([0])),
                limit: 3,
                tombstones: true,
                reverse: false,
                peek: Some(5),
            },
            audit: false,
        };
        let row = |n, state| crate::ListEntry {
            id: ChunkId::new([0, n]),
            version: ChunkVer(7),
            unverified: match state {
                crate::EntryState::Live(_) => Bytes::from_static(b"start"),
                _ => Bytes::new(),
            },
            state,
        };
        let rows = ListPage {
            entries: vec![
                row(1, crate::EntryState::Live(9)),
                row(2, crate::EntryState::Removed),
                row(3, crate::EntryState::Sealed(image.bytes.clone())),
            ],
            next: Some(ChunkId::new([0, 3])),
        };
        // Add cases at the end, as the recorded messages count them.
        let (mut messages, mut methods) = (BTreeMap::new(), BTreeSet::new());
        for (req, rsp) in [
            (Request::Read, Reply::Visible(Some(image.clone()))),
            (Request::Read, Reply::Visible(None)),
            (Request::Read, Reply::Dirty(None)),
            (Request::Read, Reply::Dirty(Some(ChunkVer(1)))),
            (
                Request::ReadBatch(
                    (0..7)
                        .map(|i| crate::ReadRange {
                            id: ChunkId::new([i, 0xff]),
                            offset: 0,
                            len: 5,
                        })
                        .collect(),
                ),
                Reply::Batch(vec![
                    ReadPart::Dirty(None),
                    ReadPart::Dirty(Some(ChunkVer(42))),
                    ReadPart::Clean {
                        version: None,
                        data: None,
                    },
                    ReadPart::Clean {
                        version: Some(ChunkVer(2)),
                        data: None,
                    },
                    ReadPart::Clean {
                        version: Some(ChunkVer(8)),
                        data: Some(Bytes::new()),
                    },
                    ReadPart::Clean {
                        version: Some(ChunkVer(3)),
                        data: Some(image.bytes.clone()),
                    },
                    ReadPart::Sealed {
                        version: ChunkVer(3),
                        descriptor: image.bytes.clone(),
                    },
                ]),
            ),
            (Request::Inspect, view.clone()),
            (Request::InspectWrite(4), view.clone()),
            (Request::InspectWrite(4), Reply::Covered(image.clone())),
            (Request::Outline { offset: 9, len: 0 }, view.clone()),
            (
                Request::Outline { offset: 0, len: 5 },
                Reply::Covered(image.clone()),
            ),
            (
                Request::Outline { offset: 0, len: 5 },
                Reply::Outline(Outline {
                    prefix: image.clone(),
                    checksum: 77,
                }),
            ),
            (patch(PatchStep::Resolve), Reply::Resolved(sums.clone())),
            (patch(PatchStep::Resolve), Reply::Unpatched),
            (patch(PatchStep::Stage), Reply::Ack),
            (patch(PatchStep::Publish), Reply::Unpatched),
            (patch(PatchStep::Forward), Reply::Ack),
            (patch(PatchStep::Prepare { attempt: 9 }), Reply::Unpatched),
            (Request::Verify, view.clone()),
            (
                Request::Assess,
                Reply::DamagedIntent {
                    committed: Some(ChunkVer(4)),
                    intent: Stamp {
                        version: ChunkVer(5),
                        len: 6,
                        checksum: 7,
                    },
                },
            ),
            (Request::Assess, view),
            (
                Request::Assess,
                Reply::Damaged {
                    version: ChunkVer(7),
                    pending: None,
                },
            ),
            (
                Request::Assess,
                Reply::Damaged {
                    version: ChunkVer(7),
                    pending: Some(image.clone()),
                },
            ),
            (Request::Stage(image.clone()), Reply::Ack),
            (Request::Forward(image.clone()), Reply::Ack),
            (Request::Publish(image.clone()), Reply::Ack),
            (Request::Commit(image.version), Reply::Ack),
            (
                Request::Scrub {
                    start: Some(key.clone()),
                },
                Reply::Manifest(Manifest {
                    rows: VecDeque::from([Summary {
                        id: key.clone(),
                        version: image.version,
                        digest: image.digest(),
                    }]),
                    next: Some(ChunkId::new([3])),
                }),
            ),
            (Request::Restore(image.clone()), Reply::Ack),
            (
                Request::Prepare {
                    attempt: u64::MAX,
                    image: image.clone(),
                },
                Reply::Ack,
            ),
            (
                Request::Confirm {
                    attempt: 1 << 63,
                    version: image.version,
                },
                Reply::Ack,
            ),
            (Request::Install(image), Reply::Ack),
            (scan, page),
            (list.clone(), Reply::Listing(rows)),
            (list, Reply::Unsettled(vec![(key.clone(), ChunkVer(3))])),
            (Request::Raise(ChunkVer(5)), Reply::Ack),
            (
                Request::Forget {
                    floor: ChunkVer(5),
                    chunks: vec![(key.clone(), ChunkVer(4))],
                },
                Reply::Ack,
            ),
            (
                Request::Survey {
                    after: Some(key.clone()),
                },
                Reply::Survey(Survey {
                    rows: vec![(ChunkId::new([1]), ChunkVer(3))],
                    next: Some(ChunkId::new([2])),
                }),
            ),
            (
                Request::Digest(vec![key.clone(), ChunkId::new([1]), ChunkId::new([2])]),
                Reply::Digests(vec![Some((ChunkVer(3), [7; 32])), None]),
            ),
        ] {
            let msg = MessagePacket::decode(packet(req.clone())?.encode()?)?;
            assert_eq!(
                Request::decode(&msg)?,
                (ChainId(3), ChainVersion(4), key.clone(), req)
            );
            let answer = MessagePacket::decode(rsp.packet(&msg)?.encode()?)?;
            assert!(answer.header.is_response_to(&msg.header));
            assert_eq!(Reply::decode(&answer)?, rsp);
            assert!(Request::decode(&answer).is_err());
            assert!(Reply::decode(&msg).is_err());
            malformed(&msg);
            malformed(&answer);
            let (number, method) = (msg.header.needs, msg.header.method_id);
            methods.insert(method);
            let name = peer_method_name(method).unwrap();
            for (kind, packet) in [("request", msg), ("response", answer)] {
                let name = format!("{number} {name} {method} {kind} {}", messages.len() / 2);
                messages.insert(name, packet.payload.as_bytes().to_vec());
            }
        }
        assert!(methods.into_iter().eq(SURVEY..=RELAY_PATCH));
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/messages.txt");
        recorded::check(path, &messages);
        Ok(())
    }

    #[test]
    fn covered_reply_tag_cannot_cross_into_reads_or_recovery() -> Result<()> {
        for invalid in [0, crate::MAX_VALUE as u32 + 1, u32::MAX] {
            assert!(packet(Request::InspectWrite(invalid)).is_err());
        }
        let reply = Reply::Covered(Image {
            version: ChunkVer(2),
            bytes: "prefix".into(),
        });
        let mut frame = reply.packet(&packet(Request::InspectWrite(42))?)?;
        for req in [Request::Inspect, Request::Verify, Request::Read] {
            let msg = packet(req)?;
            assert!(reply.packet(&msg).is_err());
            frame.header.method_id = msg.header.method_id;
            assert!(Reply::decode(&frame).is_err());
        }
        Ok(())
    }

    #[test]
    fn forward_packets_share_one_body_and_preserve_role() -> Result<()> {
        let image = Image {
            version: ChunkVer(7),
            bytes: vec![7; MAX_IMAGE].into(),
        };
        let (stage, publish) =
            image.packets(ChainId(3), ChainVersion(4), &ChunkId::new([0, 0xff]))?;
        assert_eq!(
            stage.payload.bytes().as_ptr(),
            publish.payload.bytes().as_ptr()
        );
        assert_ne!(stage.header.method_id, publish.header.method_id);
        assert_eq!(Request::decode(&stage)?.3, Request::Stage(image.clone()));
        assert_eq!(Request::decode(&publish)?.3, Request::Publish(image));
        Ok(())
    }

    #[test]
    fn dirty_reads_are_metadata_only_and_strictly_tagged() -> Result<()> {
        let read = packet(Request::Read)?;
        let dirty = Reply::Dirty(Some(ChunkVer(0x01020304)));
        assert_eq!(
            dirty.packet(&read)?.payload.as_bytes(),
            &[SCHEMA, 3, 1, 2, 3, 4]
        );
        assert_eq!(
            Reply::Dirty(None).packet(&read)?.payload.as_bytes(),
            &[SCHEMA, 2]
        );
        for tag in 4..=u8::MAX {
            assert!(Reply::decode(&read.response(vec![SCHEMA, tag])).is_err());
        }
        assert!(dirty.packet(&packet(Request::Inspect)?).is_err());
        assert!(Reply::Ack.packet(&read).is_err());
        let oversized = Image {
            version: ChunkVer(9),
            bytes: Bytes::from(vec![0; MAX_IMAGE + 1]),
        };
        assert!(Reply::Visible(Some(oversized)).packet(&read).is_err());
        Ok(())
    }

    #[test]
    fn route_bounds_and_shared_image() -> Result<()> {
        for size in [0, MAX_KEY + 1] {
            let id = ChunkId::new(vec![0; size]);
            assert!(
                Request::Inspect
                    .packet(ChainId(3), ChainVersion(4), &id, 1)
                    .is_err()
            );
        }
        let mut image = Image {
            version: ChunkVer(1),
            bytes: Bytes::from(vec![42; MAX_IMAGE + 1]),
        };
        assert!(packet(Request::Stage(image.clone())).is_err());
        image.bytes.truncate(MAX_IMAGE);
        let mut req = packet(Request::Install(image))?;
        let Request::Install(received) = Request::decode(&req)?.3 else {
            panic!()
        };
        assert_eq!(
            received.bytes.as_ptr(),
            req.payload.as_bytes()[21..].as_ptr()
        );
        let mut forged = req.payload.as_bytes().to_vec();
        forged[17..21].fill(0xff);
        req.payload = forged.into();
        assert!(Request::decode(&req).is_err());

        let mut inspect = packet(Request::Inspect)?;
        assert!(Reply::Ack.packet(&inspect).is_err());
        assert!(Reply::decode(&inspect.response(vec![SCHEMA, 4])).is_err());
        let error = ThreeFsError::new(StatusCode::VersionMismatch, "wrong chain");
        assert_eq!(
            Reply::decode(&inspect.error_response(&error)).unwrap_err(),
            error
        );
        inspect.header.service = ServiceId::Meta;
        assert!(Request::decode(&inspect).is_err());
        inspect.header.service = ServiceId::Storage;
        inspect.header.method_id = 12;
        assert!(Request::decode(&inspect).is_err());
        Ok(())
    }

    #[test]
    fn manifests_bound_keys_rows_and_resume_cursors() -> Result<()> {
        let key = |n: u16| {
            let mut id = vec![0; MAX_KEY];
            id[..2].copy_from_slice(&n.to_be_bytes());
            ChunkId::new(id)
        };
        let entry = |n| Summary {
            id: key(n),
            version: ChunkVer(1),
            digest: [0xff; 32],
        };
        let mut page = Manifest {
            rows: (0..MAX_PAGE).map(entry).collect(),
            next: Some(key(MAX_PAGE)),
        };
        let req = packet(Request::Scrub { start: None })?;
        let body = Reply::Manifest(page.clone()).packet(&req)?;
        assert_eq!(body.payload.bytes().len(), MAX_MANIFEST);
        assert_eq!(Reply::decode(&body)?, Reply::Manifest(page.clone()));

        let resume = packet(Request::Scrub {
            start: Some(key(1)),
        })?;
        assert!(Reply::Manifest(page.clone()).packet(&resume).is_err());
        page.rows.push_back(entry(MAX_PAGE));
        page.next = None;
        assert!(Reply::Manifest(page).packet(&req).is_err());
        assert!(Reply::decode(&req.response(vec![SCHEMA, 1, 1])).is_err());

        let row = Summary {
            id: ChunkId::new([7]),
            version: ChunkVer(1),
            digest: [0; 32],
        };
        let bad = |rows, next| {
            Reply::Manifest(Manifest { rows, next })
                .packet(&req)
                .is_err()
        };
        assert!(bad(VecDeque::new(), Some(row.id.clone())));
        assert!(bad(VecDeque::from([row.clone()]), Some(row.id.clone())));
        assert!(bad(VecDeque::from([row.clone(), row.clone()]), None));
        assert!(bad(
            VecDeque::from([Summary {
                version: ChunkVer(0),
                ..row
            }]),
            None
        ));
        Ok(())
    }

    #[test]
    fn repair_pages_are_bounded_and_make_progress() -> Result<()> {
        let scan = |limit| packet(Request::Scan { start: None, limit });
        assert!(scan(0).is_err());
        assert!(scan(MAX_PAGE + 1).is_err());
        let req = scan(2)?;
        let key = ChunkId::new([7]);
        for ids in [vec![], vec![key.clone()], vec![key.clone(), key.clone()]] {
            assert!(
                Reply::Page {
                    ids,
                    next: Some(key.clone())
                }
                .packet(&req)
                .is_err()
            );
        }
        let too_many = req.response(vec![SCHEMA, 1, 1]);
        assert!(Reply::decode(&too_many).is_err());
        let duplicate = req.response(vec![SCHEMA, 0, 2, 0, 1, 7, 0, 1, 7, 0, 0]);
        assert!(Reply::decode(&duplicate).is_err());
        let page = Reply::Page {
            ids: vec![key],
            next: None,
        };
        assert_eq!(Reply::decode(&page.packet(&req)?)?, page);
        Ok(())
    }
}
