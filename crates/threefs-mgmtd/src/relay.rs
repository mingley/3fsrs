//! A relay can share serialization work, but never grants itself a lease.
//! Every request first confirms a snapshot against the shared authority.
//! The immutable RPC body is reusable across peers, IDs and deadlines.

use std::sync::{Arc, Mutex, OnceLock};

use bytes::{BufMut, Bytes, BytesMut};
use threefs_core::{Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_proto::services::{GetRoutingInfo, RoutingInfo as Reply, RpcRequest};
use threefs_proto::{MAX_PAYLOAD_LEN, MessagePacket, RawPayload};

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

fn encode(snapshot: &RoutingInfo, request: &MessagePacket) -> Result<RawPayload> {
    // Bound JSON production even before the typed codec checks its envelope.
    let mut json = BytesMut::new();
    serde_json::to_writer((&mut json).limit(MAX_PAYLOAD_LEN).writer(), snapshot).map_err(|e| {
        ThreeFsError::new(
            StatusCode::Internal,
            format!("routing serialization failed: {e}"),
        )
    })?;
    let response = GetRoutingInfo::encode_response(
        request,
        Ok(Reply {
            version: snapshot.version,
            snapshot: json.freeze(),
        }),
    )?;
    // Store the full typed body, including schema and version. The request's
    // header is never cached, and uncompressed bytes remain available too.
    RawPayload::compressed(response.payload.bytes().clone())
}

struct Entry {
    version: RoutingInfoVersion,
    payload: OnceLock<Result<RawPayload>>,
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
        });
        *current = Some(Arc::clone(&entry));
        Ok(entry)
    }
}

/// Where confirmed routing comes from. An implementation must fail unless it
/// can currently rule out a newer committed snapshot elsewhere.
pub trait RoutingSource: Send + Sync {
    fn confirmed_snapshot(&self) -> Result<Arc<RoutingInfo>>;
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
        self.answer(&packet, GetRoutingInfo::decode_request(&packet)?)
    }

    /// The typed form, for callers without a request packet.
    pub fn query(&self, query: GetRoutingInfo) -> Result<Reply> {
        let packet = query.encode_request(0)?;
        GetRoutingInfo::decode_response(0, &self.answer(&packet, query)?)
    }

    fn answer(&self, packet: &MessagePacket, query: GetRoutingInfo) -> Result<MessagePacket> {
        let snapshot = self.authority.confirmed_snapshot()?;
        let version = snapshot.version;
        if query.known_version > version {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "caller has newer routing information",
            ));
        }
        if query.known_version == version && version.get() != 0 {
            return GetRoutingInfo::encode_response(
                packet,
                Ok(Reply {
                    version,
                    snapshot: Bytes::new(),
                }),
            );
        }

        let entry = self.cache.entry(version)?;
        if let Some(payload) = entry.payload.get() {
            return Ok(packet.response(payload.clone()?));
        }
        let payload = entry
            .payload
            .get_or_init(|| encode(&snapshot, packet))
            .clone()?;
        // Cold callers may have waited for serialization. Reconfirm after
        // that wait, including on a follower that already had a valid lease view.
        if self.authority.confirmed_snapshot()?.version != version {
            return Err(superseded());
        }
        Ok(packet.response(payload))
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
