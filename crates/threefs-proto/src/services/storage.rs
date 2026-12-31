//! Storage messages.

use bytes::{Bytes, BytesMut};
use threefs_core::{ChainId, ChainVersion, ChunkId, ChunkVer, Result, ThreeFsError};

use super::RpcRequest;
use super::wire::Body;
use crate::{MessagePacket, ServiceId};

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
service!(StorageService, Storage {
    query_chunk = 12: QueryChunk -> ChunkMetadata,
});
