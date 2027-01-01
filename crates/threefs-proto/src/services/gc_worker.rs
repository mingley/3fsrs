//! Garbage-collection worker messages.

use threefs_core::{NodeId, Result, ThreeFsError};

use super::RpcRequest;
use super::wire::{Body, Reader, Writer};
use crate::{MessagePacket, ServiceId};

message! { GetDiskStatus { node: NodeId, disk_index: u32 } }
message! { DiskStatus { capacity_bytes: u64, free_bytes: u64, local_head_chains: u32 } }
service!(GcWorkerService, GC_WORKER, GcWorker {
    get_disk_status = 3: GetDiskStatus -> DiskStatus,
});
