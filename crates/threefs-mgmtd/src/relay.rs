//! A relay can share serialization work, but never grants itself a lease.
//! Every request first confirms a snapshot against the shared authority.
//! The immutable RPC body is reusable across peers, IDs and deadlines.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use bytes::{BufMut, Bytes, BytesMut};
use serde::Serialize;
use threefs_core::{Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_proto::services::{
    GetRoutingChanges, GetRoutingInfo, RoutingChanges, RoutingInfo as Reply, RpcRequest,
};
use threefs_proto::{MAX_PAYLOAD_LEN, MessagePacket, RawPayload};

use crate::changes::{Changes, checksum};
use crate::{Authority, RoutingInfo};

/// Decode a nonempty snapshot from a GetRoutingInfo reply. A client must
/// also check the enclosing version before replacing its local routing table.
pub fn decode_snapshot(bytes: &[u8]) -> Result<RoutingInfo> {
    if bytes.len() > MAX_PAYLOAD_LEN {
        return Err(ThreeFsError::new(
            StatusCode::InvalidArgument,
            "oversized routing snapshot",
        ));
    }
    let snapshot: RoutingInfo = serde_json::from_slice(bytes).map_err(|_| {
        ThreeFsError::new(StatusCode::InvalidArgument, "invalid routing snapshot JSON")
    })?;
    snapshot.validate()?;
    Ok(snapshot)
}

pub(crate) fn decode_changes(bytes: &[u8]) -> Result<Changes> {
    serde_json::from_slice(bytes)
        .map_err(|_| ThreeFsError::new(StatusCode::InvalidArgument, "invalid routing changes"))
}

fn encode<R>(
    request: &MessagePacket,
    table: &impl Serialize,
    reply: impl FnOnce(Bytes) -> R::Response,
) -> Result<RawPayload>
where
    R: RpcRequest,
{
    // Bound JSON production even before the typed codec checks its envelope.
    let mut json = BytesMut::new();
    serde_json::to_writer((&mut json).limit(MAX_PAYLOAD_LEN).writer(), table).map_err(|e| {
        ThreeFsError::new(
            StatusCode::Internal,
            format!("routing serialization failed: {e}"),
        )
    })?;
    let response = R::encode_response(request, Ok(reply(json.freeze())))?;
    // Store the full typed body, including schema and version. The request's
    // header is never cached, and uncompressed bytes remain available too.
    RawPayload::compressed(response.payload.bytes().clone())
}

struct Entry {
    version: RoutingInfoVersion,
    payload: OnceLock<Result<RawPayload>>,
    checksum: OnceLock<u32>,
    /// The whole table in the form that comes with a checksum.
    whole: OnceLock<Result<RawPayload>>,
    /// Changes since earlier versions, or None if the whole table is better.
    changes: Mutex<BTreeMap<RoutingInfoVersion, Arc<Since>>>,
}

struct Since {
    /// Checksum of the version that the changes start from.
    checksum: u32,
    payload: Result<Option<RawPayload>>,
}

#[derive(Default)]
struct Cache {
    current: Mutex<Option<Arc<Entry>>>,
}

fn superseded() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::Unavailable,
        "routing snapshot superseded during refresh",
    )
}

impl Cache {
    // Install the cell before starting any expensive work. Concurrent requests
    // share one fill, and finishing an old fill cannot publish it over a new one.
    fn entry(&self, version: RoutingInfoVersion) -> Result<Arc<Entry>> {
        let mut current = self.current.lock().expect("routing cache poisoned");
        if let Some(entry) = current.as_ref() {
            if entry.version > version {
                return Err(superseded());
            }
            if entry.version == version {
                return Ok(Arc::clone(entry));
            }
        }
        let entry = Arc::new(Entry {
            version,
            payload: OnceLock::new(),
            checksum: OnceLock::new(),
            whole: OnceLock::new(),
            changes: Mutex::default(),
        });
        *current = Some(Arc::clone(&entry));
        Ok(entry)
    }
}

/// Where confirmed routing comes from. An implementation must fail unless it
/// can currently rule out a newer committed snapshot elsewhere.
pub trait RoutingSource: Send + Sync {
    fn confirmed_snapshot(&self) -> Result<Arc<RoutingInfo>>;

    /// A table that was current before, if this source still has it.
    fn earlier(&self, _version: RoutingInfoVersion) -> Option<Arc<RoutingInfo>> {
        None
    }
}

impl RoutingSource for Authority {
    fn confirmed_snapshot(&self) -> Result<Arc<RoutingInfo>> {
        Self::confirmed_snapshot(self)
    }
}

/// A primary or follower endpoint for a single shared authority. Cloning
/// shares its cache. Distinct relays can maintain independent caches.
#[derive(Clone)]
pub struct RoutingService {
    authority: Arc<dyn RoutingSource>,
    cache: Arc<Cache>,
}

impl RoutingService {
    #[must_use]
    pub fn new(authority: Arc<impl RoutingSource + 'static>) -> Self {
        Self {
            authority,
            cache: Arc::default(),
        }
    }

    /// Synchronous handler for both the simulator and TCP. The transport
    /// turns service failures into correlated RPC error replies.
    pub fn handle(&self, packet: MessagePacket) -> Result<MessagePacket> {
        if packet.header.method_id == GetRoutingChanges::METHOD_ID {
            return self.changes(&packet, GetRoutingChanges::decode_request(&packet)?);
        }
        self.whole(&packet, GetRoutingInfo::decode_request(&packet)?)
    }

    fn current(&self, known: RoutingInfoVersion) -> Result<Arc<RoutingInfo>> {
        let snapshot = self.authority.confirmed_snapshot()?;
        if known > snapshot.version {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "caller has newer routing information",
            ));
        }
        Ok(snapshot)
    }

    /// Cold callers may have waited for serialization. Reconfirm after that
    /// wait, including on a follower that already had a valid lease view.
    fn respond(
        &self,
        packet: &MessagePacket,
        version: RoutingInfoVersion,
        payload: RawPayload,
    ) -> Result<MessagePacket> {
        if self.authority.confirmed_snapshot()?.version != version {
            return Err(superseded());
        }
        Ok(packet.response(payload))
    }

    fn whole(&self, packet: &MessagePacket, query: GetRoutingInfo) -> Result<MessagePacket> {
        let snapshot = self.current(query.known_version)?;
        let version = snapshot.version;
        let reply = |snapshot| Reply { version, snapshot };
        if query.known_version == version && version.get() != 0 {
            return GetRoutingInfo::encode_response(packet, Ok(reply(Bytes::new())));
        }
        let entry = self.cache.entry(version)?;
        if let Some(payload) = entry.payload.get() {
            return Ok(packet.response(payload.clone()?));
        }
        let encode = || encode::<GetRoutingInfo>(packet, &*snapshot, reply);
        let payload = entry.payload.get_or_init(encode).clone()?;
        self.respond(packet, version, payload)
    }

    fn changes(&self, packet: &MessagePacket, query: GetRoutingChanges) -> Result<MessagePacket> {
        let snapshot = self.current(query.known_version)?;
        let version = snapshot.version;
        let entry = self.cache.entry(version)?;
        let checksum = *entry.checksum.get_or_init(|| checksum(&snapshot));
        let reply = |base, snapshot| RoutingChanges {
            version,
            checksum,
            base,
            snapshot,
        };
        // With another checksum, the table came from managers that no longer
        // exist. Without one, the caller only asks for something newer.
        let same = query.checksum == 0 || query.checksum == checksum;
        if query.known_version == version && version.get() != 0 && same {
            let reply = reply(version, Bytes::new());
            return GetRoutingChanges::encode_response(packet, Ok(reply));
        }
        let changes = self.since(&entry, &snapshot, &query, |changes| {
            encode::<GetRoutingChanges>(packet, changes, |json| reply(query.known_version, json))
        })?;
        if let Some(payload) = changes {
            return self.respond(packet, version, payload);
        }
        let encode = || {
            let reply = |json| reply(RoutingInfoVersion(0), json);
            encode::<GetRoutingChanges>(packet, &*snapshot, reply)
        };
        let payload = entry.whole.get_or_init(encode).clone()?;
        self.respond(packet, version, payload)
    }

    /// What changed since the caller's table, if that is known and small.
    fn since(
        &self,
        entry: &Entry,
        snapshot: &RoutingInfo,
        query: &GetRoutingChanges,
        encode: impl FnOnce(&Changes) -> Result<RawPayload>,
    ) -> Result<Option<RawPayload>> {
        let base = query.known_version;
        if query.checksum == 0 || base >= entry.version {
            return Ok(None);
        }
        // Callers with the same version wait here for the first of them.
        let mut changes = entry.changes.lock().expect("routing cache poisoned");
        let since = match changes.get(&base) {
            Some(since) => Arc::clone(since),
            None => {
                let Some(old) = self.authority.earlier(base) else {
                    return Ok(None);
                };
                let difference = Changes::between(&old, snapshot);
                let size = snapshot.nodes.len() + snapshot.targets.len() + snapshot.chains.len();
                let payload = match difference.len() > size / 2 {
                    true => Ok(None),
                    false => encode(&difference).map(Some),
                };
                let since = Arc::new(Since {
                    checksum: checksum(&old),
                    payload,
                });
                changes.insert(base, Arc::clone(&since));
                since
            }
        };
        drop(changes);
        match since.checksum == query.checksum {
            true => since.payload.clone(),
            false => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_fill_cannot_roll_back_the_published_cache_entry() -> Result<()> {
        let cache = Cache::default();
        let slow = cache.entry(RoutingInfoVersion(3))?;
        let current = cache.entry(RoutingInfoVersion(4))?;
        slow.payload.set(Ok(RawPayload::from("obsolete"))).unwrap();
        assert!(cache.entry(RoutingInfoVersion(3)).is_err());
        assert!(Arc::ptr_eq(&cache.entry(RoutingInfoVersion(4))?, &current));
        assert!(current.payload.get().is_none());
        Ok(())
    }
}
