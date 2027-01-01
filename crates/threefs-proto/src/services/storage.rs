//! Storage messages. Clients use [`StorageService`]. Storage servers also call
//! [`StoragePeerService`] on each other. Methods 98 to 119 belong to the
//! private replication RPCs of the storage crate, which carry raw images.

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, Result,
    ThreeFsError,
};

use super::RpcRequest;
use super::wire::{Body, Reader, Writer};
use crate::{MessagePacket, ServiceId, invalid};

// A tag byte, then the fields of that variant.
macro_rules! choice {
    ($(#[$doc:meta])* $name:ident {
        $($(#[$note:meta])* $variant:ident $(($($field:ident: $ty:ty),+))?
            = $tag:literal $(since $since:literal)?),+ $(,)?
    }) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub enum $name { $($(#[$note])* $variant $(($($ty),+))?),+ }

        impl Body for $name {
            fn write(&self, out: &mut Writer) -> Result<()> {
                match self {
                    $(Self::$variant $(($($field),+))? => {
                        $(out.need($since);)?
                        <u8 as Body>::write(&$tag, out)?;
                        $($($field.write(out)?;)+)?
                    })+
                }
                Ok(())
            }

            fn read(input: &mut Reader) -> Result<Self> {
                Ok(match u8::read(input)? {
                    $($tag => Self::$variant $(($(<$ty as Body>::read(input)?),+))?,)+
                    _ => return Err(invalid("unknown RPC variant")),
                })
            }

            #[cfg(test)]
            fn sample(seed: &mut crate::services::golden::Seed) -> Self {
                let known = [$((1_u8 $(.max($since))?, $tag)),+];
                match seed.choose(&known) {
                    $($tag => Self::$variant $(($(<$ty as Body>::sample(seed)),+))?,)+
                    _ => unreachable!(),
                }
            }
        }
    };
}

message! {
    /// The routing decision a client acts on. A server at any other version
    /// of the chain refuses the request before changing anything.
    ChainEpoch { chain: ChainId, version: ChainVersion }
}
message! {
    /// Identifies one mutation across retries, servers and chain versions.
    /// Sequences increase within a client channel. Resend the same tag with
    /// the same operation until the outcome is known.
    UpdateTag { client: ClientId, channel: ChannelId, sequence: ChannelSeqNum }
}

message! { QueryChunk { chain: ChainId, chunk: ChunkId } }
message! {
    /// A replica may have staged a newer update than its committed version.
    ChunkMetadata {
        chain_version: ChainVersion,
        committed: ChunkVer,
        updated: ChunkVer,
        size: u32,
        crc32c: u32,
    }
}
message! {
    /// Creates the chunk if absent. Keeps bytes outside the written range and
    /// fills a gap with zeros. `flags` holds storage feature bits.
    WriteChunk {
        at: ChainEpoch,
        chunk: ChunkId,
        tag: UpdateTag,
        flags: u32,
        offset: u32,
        data: Bytes,
    }
}
message! {
    /// Sets the exact length of an existing chunk.
    TruncateChunk { at: ChainEpoch, chunk: ChunkId, tag: UpdateTag, flags: u32, len: u32 }
}
message! {
    /// Grows an existing chunk to at least this length.
    ExtendChunk { at: ChainEpoch, chunk: ChunkId, tag: UpdateTag, flags: u32, len: u32 }
}
message! { RemoveChunk { at: ChainEpoch, chunk: ChunkId, tag: UpdateTag, flags: u32 } }
message! {
    /// The version this mutation produced, also when a retry found it applied.
    ChunkUpdated { version: ChunkVer }
}
message! { ChunkRange { chunk: ChunkId, offset: u32, len: u32 } }
message! {
    /// Each chunk is read at one version. There is no snapshot across chunks.
    ReadChunks { at: ChainEpoch, ranges: Vec<ChunkRange> }
}
message! {
    /// One value per range in request order. Absent for a missing or removed
    /// chunk, short or empty at the end of a chunk.
    ChunksRead { values: Vec<Option<Bytes>> }
}

choice! {
    /// What the chunk must be for an update to apply.
    ChunkGuard {
        Any = 0,
        /// Never written, or removed.
        Absent = 1,
        /// Exactly this version, also that of a removed chunk. Zero means
        /// never written.
        Version(version: ChunkVer) = 2,
    }
}
choice! {
    ChunkChange {
        /// Replaces the whole chunk.
        Put(data: Bytes) = 0,
        /// Stores an opaque descriptor in place of data. Only versioned reads
        /// and listings return it.
        Seal(descriptor: Bytes) = 1,
        Remove = 2,
        /// As [`WriteChunk`] does.
        Write(offset: u32, data: Bytes) = 3,
        /// Sets the exact length of an existing chunk.
        Truncate(len: u32) = 4,
        /// Sets the exact length. Creates the chunk if absent, filled with
        /// zeros.
        Resize(len: u32) = 5,
    }
}
message! {
    /// Fails with `PreconditionFailed`, and changes nothing, if the guard does
    /// not hold. The guard is part of what the tag identifies.
    ReplaceChunk {
        at: ChainEpoch,
        chunk: ChunkId,
        tag: UpdateTag,
        flags: u32,
        guard: ChunkGuard,
        change: ChunkChange,
    }
}
message! {
    /// Like [`ReadChunks`], for any kind of content. `flags` holds bits defined
    /// on this type. Servers refuse a request with any other bit.
    ReadVersions { at: ChainEpoch, flags: u32, ranges: Vec<ChunkRange> }
}
impl ReadVersions {
    /// Repair, conversion, verification or collection, not use of the data by
    /// a client. [`ListAccesses`] does not count it.
    pub const BACKGROUND: u32 = 1;
}
choice! {
    ChunkContent {
        Absent = 0,
        Data(data: Bytes) = 1,
        /// The whole descriptor. The requested range does not apply to it.
        Sealed(descriptor: Bytes) = 2,
    }
}
message! { ChunkVersion { version: ChunkVer, content: ChunkContent } }
message! {
    /// One entry per range in request order.
    VersionsRead { values: Vec<ChunkVersion> }
}
message! {
    /// Chunks with this prefix that follow `after`, in ascending order, or
    /// those before it in descending order if `reverse`. Each row is current
    /// when read. A listing is not a snapshot. With `peek`, each row has that
    /// many bytes from the start of its value, at most 8 KiB, and the server
    /// does not read or verify large values as a whole.
    ListChunks {
        at: ChainEpoch,
        prefix: Bytes,
        after: Option<ChunkId>,
        limit: u16,
        tombstones: bool,
        reverse: bool,
        peek: Option<u32>,
    }
}
choice! {
    ChunkSummary {
        Removed = 0,
        Data(len: u32) = 1,
        Sealed(descriptor: Bytes) = 2,
        /// The copy at this replica is unreadable. Others may be intact.
        Damaged = 3,
    }
}
message! {
    /// `unverified` is empty unless the request has a `peek`. The version is
    /// reliable even then.
    ChunkRow { chunk: ChunkId, version: ChunkVer, summary: ChunkSummary, unverified: Bytes }
}
message! {
    /// Can be short or empty before the end. Continue after `next` if present.
    ChunksListed { rows: Vec<ChunkRow>, next: Option<ChunkId> }
}
message! {
    /// When clients last read these chunks from this one replica through
    /// [`ReadVersions`]. Other reads are not counted. At most 256 chunks.
    ListAccesses { at: ChainEpoch, chunks: Vec<ChunkId> }
}
message! {
    /// The replica did not serve the chunk to a client after `last`, in
    /// microseconds since the Unix epoch on its own clock. With a `count` of
    /// zero it remembers no read, and `last` is as far back as it can tell.
    /// Memory is bounded and does not survive a restart.
    ChunkAccess { last: u64, count: u32 }
}
message! {
    /// One entry per chunk in request order.
    AccessesListed { accesses: Vec<ChunkAccess> }
}

message! { QuerySpace { at: ChainEpoch } }
message! {
    /// Room of this one replica in bytes. `free` is what new chunks can still
    /// take, as far as both the target and its disk have space. `capacity` adds
    /// what is occupied. A chunk with its header takes a multiple of 4 KiB, and
    /// above 64 KiB up to 1/16 more than its size, so less data fits than `free`
    /// says. For chunks of a few bytes that is far less.
    ChainSpace { capacity: u64, free: u64 }
}

service!(StorageService, STORAGE, Storage {
    /// Local state of one replica. A diagnostic, not a linearizable read.
    query_chunk = 12: QueryChunk -> ChunkMetadata,
    /// Mutations are accepted by the head of the chain only.
    write_chunk = 20: WriteChunk -> ChunkUpdated,
    truncate_chunk = 21: TruncateChunk -> ChunkUpdated,
    extend_chunk = 22: ExtendChunk -> ChunkUpdated,
    remove_chunk = 23: RemoveChunk -> ChunkUpdated,
    /// Served by every serving replica of the chain.
    read_chunks = 24: ReadChunks -> ChunksRead,
    /// Accepted by the head of the chain only.
    replace_chunk = 25: ReplaceChunk -> ChunkUpdated,
    /// Served by every serving replica of the chain, as is `list_chunks`.
    read_versions = 26: ReadVersions -> VersionsRead,
    list_chunks = 27: ListChunks -> ChunksListed,
    /// Answered by every replica for itself. Ask all of them.
    list_accesses = 28: ListAccesses -> AccessesListed,
    query_space = 29: QuerySpace -> ChainSpace,
});

message! { QueryEpoch { at: ChainEpoch } }
message! {
    /// The replica has drained all work of earlier versions and recorded this
    /// one. It never serves an earlier version again, even after a restart.
    /// No chunk of the replica, with its header, can exceed `max_chunk` bytes.
    /// It may have forgotten removals of chunks up to version `floor`.
    EpochAdopted { version: ChainVersion, max_chunk: u32, floor: ChunkVer, room: Room }
}
message! {
    /// Space that a replica has left at the moment, in bytes. A chunk takes its
    /// size rounded up to a slot. `free[n]` is for chunks that need the nth size
    /// of slots, from the smallest one. It counts only what they can really use,
    /// so it falls with their size. Writes that need more space than they free
    /// should leave `reserve`.
    Room { free: Vec<u64>, reserve: u64 }
}
message! {
    /// Every committed chunk of the predecessor is durable at the receiver,
    /// and so is every later write of this chain version.
    FinishSync { at: ChainEpoch }
}
message! { SyncFinished {} }

service!(StoragePeerService, STORAGE_PEER, Storage {
    query_epoch = 120: QueryEpoch -> EpochAdopted,
    finish_sync = 121: FinishSync -> SyncFinished,
});
