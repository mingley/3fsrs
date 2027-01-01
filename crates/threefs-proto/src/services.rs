//! Typed RPCs for the five service families. These are contracts, independent
//! of both the transport runtime and the eventual daemon state. Each family
//! owns one submodule. Add its messages and methods there.
//!
//! Each successful body starts with the [protocol number](crate::protocol) whose
//! format it has (one byte). Fields follow in declaration order, big endian, with
//! no alignment padding. Opaque bytes use a u32 length, nonempty chunk IDs a u16
//! length. Errors use the envelope status and diagnostic format instead of a
//! success body.
//!
//! # Changing a message
//!
//! Never change, move or remove a field. Raise [`protocol::CURRENT`] and add a
//! field at the end of any message, or of a struct inside one:
//!
//! ```text
//! message! { Claim { disk: String, complete: bool = Hint 2, only_if: u64 = Must 3 } }
//! ```
//!
//! The number says since when the field exists. Older messages are read with its
//! default value, which therefore has to mean what they meant. `Hint` and `Must`
//! say what a sender does if the peer is too old, see `wire::Added`. New
//! variants and methods have a number as well: `Variant = 7 since 3` and
//! `method = 12 since 3: Request -> Response`.

use threefs_core::{Result, ThreeFsError};

use crate::{MessageHeader, MessagePacket, ServiceId, invalid, protocol};

mod wire;
use wire::Body;

/// A request fixes the response type and both envelope routing fields.
pub trait RpcRequest: Body {
    type Response: Body;
    const SERVICE: ServiceId;
    const METHOD_ID: u16;
    /// The protocol number that added this method.
    const SINCE: u8 = 1;

    /// For a peer whose protocol number is not known. If it turns out to be
    /// too old for what this message says, the transport refuses to send it.
    fn encode_request(&self, request_id: u64) -> Result<MessagePacket> {
        self.encode_request_for(protocol::CURRENT, request_id)
    }

    /// For a peer with this protocol number. Fails if the peer would
    /// misunderstand the message, and leaves out hints that it does not know.
    fn encode_request_for(&self, peer: u8, request_id: u64) -> Result<MessagePacket> {
        let body = wire::encode(peer, Self::SINCE, self)?;
        let header = MessageHeader {
            needs: body[0],
            ..MessageHeader::request(Self::SERVICE, Self::METHOD_ID, request_id)
        };
        let payload = body.into();
        Ok(MessagePacket { header, payload })
    }

    fn decode_request(packet: &MessagePacket) -> Result<Self> {
        check_route::<Self>(packet, false)?;
        wire::decode(packet.payload.bytes())
    }

    fn encode_response(
        request: &MessagePacket,
        result: Result<Self::Response>,
    ) -> Result<MessagePacket> {
        check_route::<Self>(request, false)?;
        match result {
            Ok(response) => {
                let body = wire::encode(request.header.peer, Self::SINCE, &response)?;
                let header = MessageHeader {
                    is_response: true,
                    status: None,
                    needs: body[0],
                    ..request.header
                };
                let payload = body.into();
                Ok(MessagePacket { header, payload })
            }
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
        wire::decode(packet.payload.bytes())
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
    ($(#[$doc:meta])* $name:ident {
        $($field:ident: $ty:ty $(= $kind:ident $since:literal)?),* $(,)?
    }) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $name { $(pub $field: $ty),* }

        impl Body for $name {
            #[allow(unused_variables)] // for a message without fields
            fn write(&self, out: &mut Writer) -> Result<()> {
                $(message!(@write self.$field, out $(, $kind $since)?);)*
                Ok(())
            }

            #[allow(unused_variables)]
            fn read(input: &mut Reader) -> Result<Self> {
                Ok(Self { $($field: message!(@read input $(, $since)?)),* })
            }

            #[cfg(test)]
            #[allow(unused_variables)]
            fn sample(seed: &mut crate::services::golden::Seed) -> Self {
                Self { $($field: message!(@sample seed $(, $since)?)),* }
            }
        }
    };
    (@write $value:expr, $out:ident) => { $value.write($out)? };
    (@write $value:expr, $out:ident, $kind:ident $since:literal) => {
        $out.added($since, crate::services::wire::Added::$kind, &$value)?
    };
    (@read $input:ident) => { Body::read($input)? };
    (@read $input:ident, $since:literal) => { $input.added($since)? };
    (@sample $seed:ident) => { Body::sample($seed) };
    (@sample $seed:ident, $since:literal) => { $seed.added($since) };
}

// Check the route and decode the entire request before invoking the service
// implementation. An unknown method is an explicit unimplemented error.
macro_rules! service {
    ($name:ident, $names:ident, $id:ident {
        $($(#[$doc:meta])* $method:ident = $number:literal $(since $since:literal)?:
            $req:ident -> $rsp:ident),+ $(,)?
    }) => {
        $(impl RpcRequest for $req {
            type Response = $rsp;
            const SERVICE: ServiceId = ServiceId::$id;
            const METHOD_ID: u16 = $number;
            $(const SINCE: u8 = $since;)?
        })+

        #[allow(dead_code)] // for a service in a test
        pub(in crate::services) const $names: &[crate::services::Method] = &[$(crate::services::Method {
            number: $number,
            name: stringify!($method),
            #[cfg(test)]
            record: crate::services::golden::record::<$req>,
        }),+];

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
#[cfg(test)]
mod golden;
mod meta;
mod mgmtd;
mod storage;

pub use ec_worker::*;
pub use gc_worker::*;
pub use meta::*;
pub use mgmtd::*;
pub use storage::*;

pub(in crate::services) struct Method {
    number: u16,
    name: &'static str,
    #[cfg(test)]
    record: fn(&str, &mut golden::Messages),
}

const fn methods(service: ServiceId) -> &'static [&'static [Method]] {
    match service {
        ServiceId::Mgmtd => &[mgmtd::MGMTD],
        ServiceId::Meta => &[meta::META, meta::replica::META_REPLICA],
        ServiceId::Storage => &[storage::STORAGE, storage::STORAGE_PEER],
        ServiceId::EcWorker => &[ec_worker::EC_WORKER],
        ServiceId::GcWorker => &[gc_worker::GC_WORKER],
    }
}

/// What logs and metrics call a method. None if no contract here describes it,
/// which includes the private replication methods of the storage crate.
#[must_use]
pub fn method_name(service: ServiceId, method: u16) -> Option<&'static str> {
    let mut all = methods(service).iter().copied().flatten();
    all.find(|known| known.number == method)
        .map(|known| known.name)
}

#[cfg(test)]
mod tests;
