//! Management messages.

use bytes::{Bytes, BytesMut};
use threefs_core::{Result, RoutingInfoVersion, ThreeFsError};

use super::RpcRequest;
use super::wire::Body;
use crate::{MessagePacket, ServiceId};

message! { GetRoutingInfo { known_version: RoutingInfoVersion } }
message! {
    /// An empty snapshot indicates that the caller already has this version.
    RoutingInfo { version: RoutingInfoVersion, snapshot: Bytes }
}
service!(MgmtdService, Mgmtd {
    get_routing_info = 5: GetRoutingInfo -> RoutingInfo,
});
