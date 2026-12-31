//! Metadata messages.

use bytes::{Bytes, BytesMut};
use threefs_core::{InodeId, Result, ThreeFsError};

use super::RpcRequest;
use super::wire::Body;
use crate::{MessagePacket, ServiceId};

message! { Stat { inode: InodeId } }
message! { InodeStat { size: u64, mode: u32, version: u64 } }
service!(MetaService, Meta {
    stat = 2: Stat -> InodeStat,
});
