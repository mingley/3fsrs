//! Copies of the metadata log on other servers.

use bytes::Bytes;
use threefs_core::{NodeId, Result, ThreeFsError};

use super::super::RpcRequest;
use super::super::wire::{Body, Reader, Writer};
use crate::{MessagePacket, ServiceId};

message! {
    /// Append to the log of a replica that ends exactly at `previous`, written
    /// in `previous_epoch`. `batches` is empty to ask where the log ends.
    ShipLog {
        group: u64,
        epoch: u64,
        from: NodeId,
        previous: u64,
        previous_epoch: u64,
        batches: Vec<LogBatch>,
    }
}
message! {
    /// Opaque commit records with consecutive positions from `first` on.
    LogBatch { epoch: u64, first: u64, records: u32, body: Bytes }
}
message! {
    /// Accepting a message from a primary also grants it a lease. The
    /// `incarnation` changes when the replica restarts.
    LogState {
        accepted: bool,
        epoch: u64,
        incarnation: u64,
        last: u64,
        last_epoch: u64,
    }
}
message! { RenewLease { group: u64, epoch: u64, from: NodeId } }
message! {
    /// One part of a snapshot file that replaces everything the replica has.
    /// Parts arrive in order, and offset zero starts again.
    InstallSnapshot {
        group: u64,
        epoch: u64,
        from: NodeId,
        position: u64,
        offset: u64,
        data: Bytes,
        done: bool,
    }
}
message! {
    /// Ask where a log ends, without any claim to be primary.
    ProbeLog { group: u64 }
}

message! {
    /// Ask the primary how far its log is confirmed, so that a backup can
    /// answer a read.
    ReadIndex { group: u64 }
}
message! {
    /// Every commit that was reported to a client before the request arrived
    /// is at `position` or before it. `epoch` wrote that position.
    ConfirmedIndex { position: u64, epoch: u64 }
}

service!(MetaReplicaService, META_REPLICA, Meta {
    ship_log = 101: ShipLog -> LogState,
    renew_lease = 102: RenewLease -> LogState,
    install_snapshot = 103: InstallSnapshot -> LogState,
    probe_log = 104: ProbeLog -> LogState,
    read_index = 105: ReadIndex -> ConfirmedIndex,
});
