//! Every message as older builds know it, in `tests/messages.txt`. Samples come
//! from the definitions themselves, so no message can be forgotten here.

use std::collections::BTreeMap;
use std::fmt::Debug;

use super::meta::{DirectoryEntry, Inode, MoveState};
use super::wire::{Reader, Writer};
use super::{Body, RpcRequest, methods, wire};
use crate::{ServiceId, protocol};
use threefs_core::{Result, StatusCode};

#[path = "../../tests/recorded/mod.rs"]
mod recorded;

/// By protocol number, method, direction and a serial number.
pub type Messages = BTreeMap<String, Vec<u8>>;

/// Makes different values for the fields of a message.
pub struct Seed {
    count: u64,
    picks: usize,
    number: u8,
}

/// Enough for the longest list of variants.
const ROUNDS: usize = 8;

impl Seed {
    fn new(round: usize, number: u8) -> Self {
        Self {
            count: 0,
            picks: round,
            number,
        }
    }

    pub fn number(&mut self) -> u64 {
        self.count += 1;
        self.count
    }

    pub fn pick(&mut self, choices: usize) -> usize {
        assert!(choices <= ROUNDS, "increase ROUNDS");
        self.picks += 1;
        (self.picks - 1) % choices
    }

    /// One of the tags that exist at this protocol number.
    pub fn choose(&mut self, tags: &[(u8, u8)]) -> u8 {
        let known: Vec<u8> = tags
            .iter()
            .filter(|(since, _)| *since <= self.number)
            .map(|(_, tag)| *tag)
            .collect();
        known[self.pick(known.len())]
    }

    pub fn added<T: Body + Default>(&mut self, since: u8) -> T {
        if self.number >= since {
            T::sample(self)
        } else {
            T::default()
        }
    }
}

fn add<T: Body>(name: &str, since: u8, out: &mut Messages) {
    let mut seen = Vec::new();
    for number in since..=protocol::CURRENT {
        for round in 0..ROUNDS {
            let value = T::sample(&mut Seed::new(round, number));
            let bytes = wire::encode(number, since, &value).unwrap();
            // The same value again in a later build, which also proves that it
            // still writes what a build of this number can read.
            assert_eq!(
                wire::encode(protocol::CURRENT, since, &value).unwrap(),
                bytes
            );
            // Referring to data instead of copying it changes nothing.
            let pieces = wire::pieces(number, since, &value).unwrap();
            assert_eq!(pieces.bytes(), &bytes);
            let read: T = wire::decode(&bytes).unwrap();
            assert_eq!(wire::encode(number, since, &read).unwrap(), bytes);
            if !seen.contains(&bytes) {
                out.insert(format!("{number} {name} {round}"), bytes.to_vec());
                seen.push(bytes);
            }
        }
    }
}

pub fn record<R: RpcRequest>(method: &str, out: &mut Messages) {
    let (family, service) = (R::SERVICE, R::SERVICE as u16);
    let name = format!("{family:?}.{method} {service}.{}", R::METHOD_ID);
    add::<R>(&format!("{name} request"), R::SINCE, out);
    add::<R::Response>(&format!("{name} response"), R::SINCE, out);
}

#[test]
fn messages_are_what_other_builds_expect() {
    let mut all = Messages::new();
    for service in 1.. {
        let Ok(service) = ServiceId::try_from(service) else {
            break;
        };
        for method in methods(service).iter().copied().flatten() {
            (method.record)(method.name, &mut all);
        }
    }
    for code in 1..100 {
        if let Ok(known) = StatusCode::try_from(code) {
            all.insert(format!("any status {known:?}"), code.to_be_bytes().into());
        }
    }
    add::<Inode>("stored Inode", 1, &mut all);
    add::<DirectoryEntry>("stored DirectoryEntry", 1, &mut all);
    add::<MoveState>("stored MoveState", 1, &mut all);
    recorded::check(
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/messages.txt"),
        &all,
    );
}

message! { Row { id: u64, note: String = Hint 2, only_if: u64 = Must 2 } }
message! { Rows { rows: Vec<Row>, last: u64 } }

fn rows(note: &str, only_if: u64) -> Rows {
    let row = |id| Row {
        id,
        note: note.into(),
        only_if,
    };
    Rows {
        rows: vec![row(1), row(2)],
        last: 3,
    }
}

fn exchange<T: Body + PartialEq + Debug>(reader: u8, message: &T) -> Result<(u8, T)> {
    let bytes = wire::encode(reader, 1, message)?;
    Ok((bytes[0], wire::decode(&bytes)?))
}

#[test]
fn nested_fields_reach_only_peers_that_know_them() {
    let old = rows("", 0);
    // Without the new fields, both builds send and read the same.
    for reader in [1, 2] {
        assert_eq!(exchange(reader, &old).unwrap(), (1, old.clone()));
    }
    let hint = rows("n", 0);
    assert_eq!(exchange(2, &hint).unwrap(), (2, hint.clone()));
    assert_eq!(exchange(1, &hint).unwrap(), (1, old));
    let must = rows("n", 7);
    assert_eq!(exchange(2, &must).unwrap(), (2, must.clone()));
    let error = exchange(1, &must).unwrap_err();
    assert_eq!(error.code(), StatusCode::Unimplemented);
    // One format must not be taken for the other.
    let mut bytes = wire::encode(2, 1, &must).unwrap().to_vec();
    bytes[0] = 1;
    assert!(wire::decode::<Rows>(&bytes.into()).is_err());
    for format in [0, protocol::CURRENT + 1] {
        assert!(wire::decode::<u8>(&vec![format, 1].into()).is_err());
    }
}
