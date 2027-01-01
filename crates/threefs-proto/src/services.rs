//! Typed RPCs for the five service families. These are contracts, independent
//! of both the transport runtime and the eventual daemon state. Each family
//! owns one submodule. Add its messages and methods there.
//!
//! Each successful body starts with its method's schema version (one byte).
//! Fields follow in declaration order, big endian, with no alignment padding.
//! Opaque bytes use a u32 length, nonempty chunk IDs a u16 length. A change to
//! a body requires a new schema version. Errors use the envelope status and
//! diagnostic format instead of a success body.

use threefs_core::{Result, ThreeFsError};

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
    ($(#[$doc:meta])* $name:ident { $($field:ident: $ty:ty),* $(,)? }) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $name { $(pub $field: $ty),* }

        impl Body for $name {
            #[allow(unused_variables)] // for a message without fields
            fn write(&self, out: &mut BytesMut) -> Result<()> {
                $(self.$field.write(out)?;)*
                Ok(())
            }

            #[allow(unused_variables)]
            fn read(input: &mut Bytes) -> Result<Self> {
                Ok(Self { $($field: Body::read(input)?),* })
            }
        }
    };
}

// Check the route and decode the entire request before invoking the service
// implementation. An unknown method is an explicit unimplemented error.
macro_rules! service {
    ($name:ident, $names:ident, $id:ident {
        $($(#[$doc:meta])* $method:ident = $number:literal: $req:ident -> $rsp:ident),+ $(,)?
    }) => {
        $(impl RpcRequest for $req {
            type Response = $rsp;
            const SERVICE: ServiceId = ServiceId::$id;
            const METHOD_ID: u16 = $number;
        })+

        #[allow(dead_code)] // for a service in a test
        pub(in crate::services) const $names: &[(u16, &str)] = &[$(($number, stringify!($method))),+];

        pub trait $name: Sync {
            $($(#[$doc])*
            fn $method(&self, request: $req) -> impl Future<Output = Result<$rsp>> + Send;)+

            fn dispatch(
                &self,
                packet: &MessagePacket,
            ) -> impl Future<Output = Result<MessagePacket>> + Send {
                async move {
                    // Two methods with the same number fail to compile.
                    #[deny(unreachable_patterns)]
                    match packet.header.method_id {
                        $($number => {
                            let request = $req::decode_request(packet)?;
                            $req::encode_response(packet, self.$method(request).await)
                        })+
                        _ => Err(ThreeFsError::unimplemented("RPC route")),
                    }
                }
            }
        }
    };
}

mod ec_worker;
mod gc_worker;
mod meta;
mod mgmtd;
mod storage;

pub use ec_worker::*;
pub use gc_worker::*;
pub use meta::*;
pub use mgmtd::*;
pub use storage::*;

/// What logs and metrics call a method. None if no contract here describes it,
/// which includes the private replication methods of the storage crate.
#[must_use]
pub fn method_name(service: ServiceId, method: u16) -> Option<&'static str> {
    let families: &[&[(u16, &str)]] = match service {
        ServiceId::Mgmtd => &[mgmtd::MGMTD],
        ServiceId::Meta => &[meta::META, meta::replica::META_REPLICA],
        ServiceId::Storage => &[storage::STORAGE, storage::STORAGE_PEER],
        ServiceId::EcWorker => &[ec_worker::EC_WORKER],
        ServiceId::GcWorker => &[gc_worker::GC_WORKER],
    };
    let mut all = families.iter().copied().flatten();
    all.find(|(number, _)| *number == method)
        .map(|(_, name)| *name)
}

#[cfg(test)]
mod tests;
