//! Messages between managers and their binary encoding. The log file stores
//! entries in the same form. Integers are big endian.

use std::collections::{BTreeMap, BTreeSet};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};

const FORMAT: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub addr: String,
    /// Only voters count toward a majority or can lead.
    pub voter: bool,
}

/// The managers. A removed ID can never return, because its replacement
/// would have forgotten votes and entries that others still rely on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Membership {
    pub members: BTreeMap<NodeId, Member>,
    pub retired: BTreeSet<NodeId>,
}

impl Membership {
    pub fn is_voter(&self, id: NodeId) -> bool {
        self.members.get(&id).is_some_and(|member| member.voter)
    }

    pub fn voters(&self) -> impl Iterator<Item = NodeId> {
        self.members
            .iter()
            .filter(|(_, member)| member.voter)
            .map(|(&id, _)| id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Payload {
    /// Starts a term. Its commit shows that all earlier entries are committed.
    Noop,
    Data(Bytes),
    Config(Membership),
}

impl Payload {
    pub fn size(&self) -> usize {
        match self {
            Self::Data(bytes) => bytes.len() + 16,
            _ => 256,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    pub payload: Payload,
}

/// State after applying every entry through `index`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub index: u64,
    pub term: u64,
    pub membership: Membership,
    pub data: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// A pre-vote asks whether an election could succeed, and changes nothing.
    Vote {
        pre: bool,
        last_index: u64,
        last_term: u64,
    },
    Append {
        prev_index: u64,
        prev_term: u64,
        commit: u64,
        entries: Vec<Entry>,
    },
    /// The recipient already confirmed all entries through `commit`.
    Heartbeat {
        commit: u64,
    },
    Install(Snapshot),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub cluster: u64,
    pub from: NodeId,
    pub to: NodeId,
    pub term: u64,
    pub request: Request,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reply {
    pub term: u64,
    pub ok: bool,
    /// Last matching index on success, otherwise the last one that may match.
    pub index: u64,
}

pub(super) fn malformed() -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, "malformed consensus message")
}

fn u8_of(input: &mut Bytes) -> Result<u8> {
    input.try_get_u8().map_err(|_| malformed())
}

fn u32_of(input: &mut Bytes) -> Result<u32> {
    input.try_get_u32().map_err(|_| malformed())
}

fn u64_of(input: &mut Bytes) -> Result<u64> {
    input.try_get_u64().map_err(|_| malformed())
}

fn bytes_of(input: &mut Bytes) -> Result<Bytes> {
    let len = u32_of(input)? as usize;
    if len > input.len() {
        return Err(malformed());
    }
    Ok(input.split_to(len))
}

fn put_bytes(out: &mut BytesMut, bytes: &[u8]) {
    out.put_u32(u32::try_from(bytes.len()).expect("bounded consensus field"));
    out.extend_from_slice(bytes);
}

fn put_membership(out: &mut BytesMut, membership: &Membership) {
    put_bytes(
        out,
        &serde_json::to_vec(membership).expect("membership is plain data"),
    );
}

fn membership_of(input: &mut Bytes) -> Result<Membership> {
    serde_json::from_slice(&bytes_of(input)?).map_err(|_| malformed())
}

pub(super) fn put_entries(out: &mut BytesMut, entries: &[Entry]) {
    out.put_u32(u32::try_from(entries.len()).expect("bounded consensus batch"));
    for entry in entries {
        out.put_u64(entry.term);
        match &entry.payload {
            Payload::Noop => out.put_u8(0),
            Payload::Data(bytes) => {
                out.put_u8(1);
                put_bytes(out, bytes);
            }
            Payload::Config(membership) => {
                out.put_u8(2);
                put_membership(out, membership);
            }
        }
    }
}

pub(super) fn entries_of(input: &mut Bytes) -> Result<Vec<Entry>> {
    let count = u32_of(input)?;
    let mut entries = Vec::new();
    for _ in 0..count {
        let term = u64_of(input)?;
        let payload = match u8_of(input)? {
            0 => Payload::Noop,
            1 => Payload::Data(bytes_of(input)?),
            2 => Payload::Config(membership_of(input)?),
            _ => return Err(malformed()),
        };
        entries.push(Entry { term, payload });
    }
    Ok(entries)
}

pub(super) fn put_snapshot(out: &mut BytesMut, snapshot: &Snapshot) {
    out.put_u64(snapshot.index);
    out.put_u64(snapshot.term);
    put_membership(out, &snapshot.membership);
    put_bytes(out, &snapshot.data);
}

pub(super) fn snapshot_of(input: &mut Bytes) -> Result<Snapshot> {
    Ok(Snapshot {
        index: u64_of(input)?,
        term: u64_of(input)?,
        membership: membership_of(input)?,
        data: bytes_of(input)?,
    })
}

impl Envelope {
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(64);
        out.put_u8(FORMAT);
        out.put_u64(self.cluster);
        out.put_u32(self.from.get());
        out.put_u32(self.to.get());
        out.put_u64(self.term);
        match &self.request {
            Request::Vote {
                pre,
                last_index,
                last_term,
            } => {
                out.put_u8(if *pre { 0 } else { 1 });
                out.put_u64(*last_index);
                out.put_u64(*last_term);
            }
            Request::Append {
                prev_index,
                prev_term,
                commit,
                entries,
            } => {
                out.put_u8(2);
                out.put_u64(*prev_index);
                out.put_u64(*prev_term);
                out.put_u64(*commit);
                put_entries(&mut out, entries);
            }
            Request::Heartbeat { commit } => {
                out.put_u8(3);
                out.put_u64(*commit);
            }
            Request::Install(snapshot) => {
                out.put_u8(4);
                put_snapshot(&mut out, snapshot);
            }
        }
        out.freeze()
    }

    pub fn decode(mut input: Bytes) -> Result<Self> {
        let input = &mut input;
        if u8_of(input)? != FORMAT {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "unsupported consensus format",
            ));
        }
        let envelope = Self {
            cluster: u64_of(input)?,
            from: NodeId(u32_of(input)?),
            to: NodeId(u32_of(input)?),
            term: u64_of(input)?,
            request: match u8_of(input)? {
                kind @ (0 | 1) => Request::Vote {
                    pre: kind == 0,
                    last_index: u64_of(input)?,
                    last_term: u64_of(input)?,
                },
                2 => Request::Append {
                    prev_index: u64_of(input)?,
                    prev_term: u64_of(input)?,
                    commit: u64_of(input)?,
                    entries: entries_of(input)?,
                },
                3 => Request::Heartbeat {
                    commit: u64_of(input)?,
                },
                4 => Request::Install(snapshot_of(input)?),
                _ => return Err(malformed()),
            },
        };
        if !input.is_empty() {
            return Err(malformed());
        }
        Ok(envelope)
    }
}

impl Reply {
    pub fn encode(self) -> Bytes {
        let mut out = BytesMut::with_capacity(18);
        out.put_u8(FORMAT);
        out.put_u64(self.term);
        out.put_u8(self.ok.into());
        out.put_u64(self.index);
        out.freeze()
    }

    pub fn decode(mut input: Bytes) -> Result<Self> {
        let input = &mut input;
        if u8_of(input)? != FORMAT {
            return Err(malformed());
        }
        let reply = Self {
            term: u64_of(input)?,
            ok: match u8_of(input)? {
                0 => false,
                1 => true,
                _ => return Err(malformed()),
            },
            index: u64_of(input)?,
        };
        if !input.is_empty() {
            return Err(malformed());
        }
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_message_round_trips_and_rejects_truncation() {
        let membership = Membership {
            members: [(
                NodeId(1),
                Member {
                    addr: "a:1".into(),
                    voter: true,
                },
            )]
            .into(),
            retired: [NodeId(4)].into(),
        };
        let entries = [
            Payload::Noop,
            Payload::Data(Bytes::from_static(b"x")),
            Payload::Config(membership.clone()),
        ]
        .map(|payload| Entry { term: 3, payload })
        .to_vec();
        for request in [
            Request::Vote {
                pre: true,
                last_index: 1,
                last_term: 2,
            },
            Request::Vote {
                pre: false,
                last_index: 1,
                last_term: 2,
            },
            Request::Append {
                prev_index: 5,
                prev_term: 2,
                commit: 4,
                entries,
            },
            Request::Heartbeat { commit: 9 },
            Request::Install(Snapshot {
                index: 7,
                term: 2,
                membership,
                data: Bytes::from_static(b"state"),
            }),
        ] {
            let envelope = Envelope {
                cluster: 77,
                from: NodeId(1),
                to: NodeId(2),
                term: 3,
                request,
            };
            let bytes = envelope.encode();
            assert_eq!(Envelope::decode(bytes.clone()).unwrap(), envelope);
            for cut in 0..bytes.len() {
                assert!(Envelope::decode(bytes.slice(..cut)).is_err());
            }
        }
        let reply = Reply {
            term: 3,
            ok: true,
            index: 8,
        };
        let bytes = reply.encode();
        assert_eq!(Reply::decode(bytes.clone()).unwrap(), reply);
        for cut in 0..bytes.len() {
            assert!(Reply::decode(bytes.slice(..cut)).is_err());
        }
    }
}
