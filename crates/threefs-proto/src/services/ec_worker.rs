//! Erasure-coding worker messages.

use bytes::Bytes;
use threefs_core::{Result, ThreeFsError};

use super::RpcRequest;
use super::wire::{Body, Reader, Writer};
use crate::{MessagePacket, ServiceId};

message! { EcEcho { message: Bytes } }
message! { EcEchoResponse { message: Bytes } }
service!(EcWorkerService, EC_WORKER, EcWorker {
    echo = 1: EcEcho -> EcEchoResponse,
});
