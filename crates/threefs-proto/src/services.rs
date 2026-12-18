//! Typed, read-only RPCs for the five service families. These are contracts,
//! independent of both the transport runtime and the eventual daemon state.
//!
//! Each successful body starts with its method's schema version (one byte).
//! Fields follow in declaration order, big endian, with no alignment padding.
//! Opaque bytes use a u32 length, nonempty chunk IDs a u16 length. A change to
//! a body requires a new schema version. Errors use the envelope status and
//! diagnostic format instead of a success body.

use bytes::{Bytes, BytesMut};
use threefs_core::{
    ChainId, ChainVersion, ChunkId, ChunkVer, InodeId, NodeId, Result, RoutingInfoVersion,
    ThreeFsError,
};

use crate::{MessagePacket, ServiceId, invalid};

mod wire;
use wire::Body;

/// A request fixes the response type and both envelope routing fields.
pub trait RpcRequest: Body {
    type Response: Body;
    const SERVICE: ServiceId;
    const METHOD_ID: u16;
    const VERSION: u8 = 1;

    fn encode_request(&self, request_id: u64) -> Result<MessagePacket> {
        Ok(MessagePacket::request(
            Self::SERVICE,
            Self::METHOD_ID,
            request_id,
            wire::encode(Self::VERSION, self)?,
        ))
    }

    fn decode_request(packet: &MessagePacket) -> Result<Self> {
        check_route::<Self>(packet, false)?;
        wire::decode(Self::VERSION, packet.payload.bytes())
    }

    fn encode_response(
        request: &MessagePacket,
        result: Result<Self::Response>,
    ) -> Result<MessagePacket> {
        check_route::<Self>(request, false)?;
        match result {
            Ok(response) => Ok(request.response(wire::encode(Self::VERSION, &response)?)),
            Err(error) => Ok(request.error_response(&error)),
        }
    }

    fn decode_response(request_id: u64, packet: &MessagePacket) -> Result<Self::Response> {
        check_route::<Self>(packet, true)?;
        if packet.header.request_id != request_id {
            return Err(invalid("unexpected RPC response ID"));
        }
        if packet.header.status.is_some() {
            packet.clone().into_result()?;
        }
        wire::decode(Self::VERSION, packet.payload.bytes())
    }
}

fn check_route<R: RpcRequest>(packet: &MessagePacket, response: bool) -> Result<()> {
    let h = &packet.header;
    h.validate(packet.payload.as_bytes().len())?;
    if h.service != R::SERVICE || h.method_id != R::METHOD_ID {
        return Err(ThreeFsError::unimplemented("RPC route"));
    }
    if h.is_response != response {
        return Err(invalid("invalid RPC direction"));
    }
    Ok(())
}

// Keep the Rust types and the field order on the wire in one place.
macro_rules! message {
    ($(#[$doc:meta])* $name:ident { $($field:ident: $ty:ty),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $name { $(pub $field: $ty),+ }

        impl Body for $name {
            fn write(&self, out: &mut BytesMut) -> Result<()> {
                $(self.$field.write(out)?;)+
                Ok(())
            }

            fn read(input: &mut Bytes) -> Result<Self> {
                Ok(Self { $($field: Body::read(input)?),+ })
            }
        }
    };
}

// Each Phase 1 service exposes one read-only query. Check the route and
// decode the entire request before invoking the service implementation.
macro_rules! service {
    ($name:ident, $id:ident, $method:ident = $number:literal, $req:ident -> $rsp:ident) => {
        impl RpcRequest for $req {
            type Response = $rsp;
            const SERVICE: ServiceId = ServiceId::$id;
            const METHOD_ID: u16 = $number;
        }

        pub trait $name: Sync {
            fn $method(&self, request: $req) -> impl Future<Output = Result<$rsp>> + Send;

            fn dispatch(
                &self,
                packet: &MessagePacket,
            ) -> impl Future<Output = Result<MessagePacket>> + Send {
                async move {
                    let request = $req::decode_request(packet)?;
                    $req::encode_response(packet, self.$method(request).await)
                }
            }
        }
    };
}

message! { GetRoutingInfo { known_version: RoutingInfoVersion } }
message! {
    /// An empty snapshot indicates that the caller already has this version.
    RoutingInfo { version: RoutingInfoVersion, snapshot: Bytes }
}
service!(MgmtdService, Mgmtd, get_routing_info = 5, GetRoutingInfo -> RoutingInfo);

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
service!(StorageService, Storage, query_chunk = 12, QueryChunk -> ChunkMetadata);

message! { Stat { inode: InodeId } }
message! { InodeStat { size: u64, mode: u32, version: u64 } }
service!(MetaService, Meta, stat = 2, Stat -> InodeStat);

message! { EcEcho { message: Bytes } }
message! { EcEchoResponse { message: Bytes } }
service!(EcWorkerService, EcWorker, echo = 1, EcEcho -> EcEchoResponse);

message! { GetDiskStatus { node: NodeId, disk_index: u32 } }
message! { DiskStatus { capacity_bytes: u64, free_bytes: u64, local_head_chains: u32 } }
service!(GcWorkerService, GcWorker, get_disk_status = 3, GetDiskStatus -> DiskStatus);

#[cfg(test)]
mod tests;
