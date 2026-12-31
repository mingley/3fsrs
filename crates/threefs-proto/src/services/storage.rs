//! Storage messages. Clients use [`StorageService`]. Storage servers also call
//! [`StoragePeerService`] on each other. Methods 100 to 119 belong to the
//! private replication RPCs of the storage crate, which carry raw images.

use bytes::{Bytes, BytesMut};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, Result,
    ThreeFsError,
};

use super::RpcRequest;
use super::wire::Body;
use crate::{MessagePacket, ServiceId};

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

service!(StorageService, Storage {
    /// Local state of one replica. A diagnostic, not a linearizable read.
    query_chunk = 12: QueryChunk -> ChunkMetadata,
    /// Mutations are accepted by the head of the chain only.
    write_chunk = 20: WriteChunk -> ChunkUpdated,
    truncate_chunk = 21: TruncateChunk -> ChunkUpdated,
    extend_chunk = 22: ExtendChunk -> ChunkUpdated,
    remove_chunk = 23: RemoveChunk -> ChunkUpdated,
    /// Served by every serving replica of the chain.
    read_chunks = 24: ReadChunks -> ChunksRead,
});

message! { QueryEpoch { at: ChainEpoch } }
message! {
    /// The replica has drained all work of earlier versions and recorded this
    /// one. It never serves an earlier version again, even after a restart.
    EpochAdopted { version: ChainVersion }
}
message! {
    /// Every committed chunk of the predecessor is durable at the receiver,
    /// and so is every later write of this chain version.
    FinishSync { at: ChainEpoch }
}
message! { SyncFinished {} }

service!(StoragePeerService, Storage {
    query_epoch = 120: QueryEpoch -> EpochAdopted,
    finish_sync = 121: FinishSync -> SyncFinished,
});
