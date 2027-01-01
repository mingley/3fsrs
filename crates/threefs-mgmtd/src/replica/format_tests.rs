//! Managers of two releases share a log during an upgrade, and a later one
//! reads the log and snapshot of an earlier one. Both must come to the same
//! state, so neither the JSON of a command nor its effect may change.
//!
//! `tests/log.jsonl` holds commands as the first release wrote them, and
//! `tests/state.json` what they lead to: the outcome of each with a checksum of
//! the state after it, then the last state. To cover a new command, add it to the
//! end of the log and run this test with THREEFS_RECORD_LOG=1. Apart from that
//! addition, the recorded files must not change.

use std::collections::BTreeSet;
use std::path::PathBuf;

use super::*;
use crate::changes::checksum_json;
use crate::consensus::{Member, Writes};

struct Nowhere;

impl Disk for Nowhere {
    fn write(&mut self, _: &Writes) -> Result<()> {
        Ok(())
    }
}

struct Still;

impl Clock for Still {
    fn now_micros(&self) -> u64 {
        0
    }
}

/// Without a wildcard, so that nobody forgets a new command.
fn kind(operation: &Operation) -> usize {
    let command = match operation {
        Operation::Share(ClusterChange::SetConfig { .. }) => return 0,
        Operation::Share(ClusterChange::TagClients { .. }) => return 1,
        Operation::Share(ClusterChange::SetGroup { .. }) => return 2,
        Operation::Import(_) => return 3,
        Operation::Route { command, .. } => command,
    };
    match command {
        Command::Register(_) => 4,
        Command::Heartbeat(_) => 5,
        Command::Timeout(_) => 6,
        Command::Join { .. } => 7,
        Command::Observe { .. } => 8,
        Command::Expire(_) => 9,
        Command::AddTarget { .. } => 10,
        Command::Report { .. } => 11,
        Command::SetChain { .. } => 12,
        Command::Prefer { .. } => 13,
        Command::Rotate(_) => 14,
        Command::SetTable { .. } => 15,
        Command::CreateMapping { .. } => 16,
        Command::DeleteMapping(_) => 17,
        Command::AddNode(_) => 18,
        Command::DisableNode(_) => 19,
        Command::EnableNode(_) => 20,
        Command::RemoveNode(_) => 21,
        Command::TagNode { .. } => 22,
        Command::DisableTarget(_) => 23,
        Command::EnableTarget(_) => 24,
        Command::RemoveTarget(_) => 25,
        Command::RemoveChain(_) => 26,
        Command::AdoptStale { .. } => 27,
    }
}
const KINDS: usize = 28;

fn replica() -> Replica {
    let identity = Identity {
        cluster: 7,
        node: NodeId(1),
    };
    let member = Member {
        addr: "a:1".into(),
        voter: true,
    };
    let members = BTreeMap::from([(NodeId(1), member)]);
    let stored = Stored::new(initial_snapshot(members).unwrap());
    Replica::new(identity, stored, Nowhere, ReplicaConfig::default(), Still).unwrap()
}

#[test]
fn recorded_commands_keep_their_form_and_their_effect() {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests");
    let log = std::fs::read_to_string(dir.join("log.jsonl")).unwrap();
    let replica = replica();
    let mut inner = replica.inner.lock().unwrap();
    let mut kinds = BTreeSet::new();
    let mut results = String::new();
    for line in log.lines() {
        let operation: Operation = strict(line.as_bytes()).unwrap();
        assert_eq!(serde_json::to_string(&operation).unwrap(), line);
        let number = kind(&operation);
        let outcome = match inner.apply(operation) {
            Ok(_) => {
                kinds.insert(number);
                "ok".to_owned()
            }
            Err(error) => error.code().to_string(),
        };
        // Later commands can hide a difference, such as in a target that is
        // removed in the end.
        let sum = checksum_json(&(&*inner.routing, &*inner.cluster));
        results.push_str(&format!("{outcome} {sum:08x}\n"));
    }
    let state = encode_state(&inner.routing, &inner.cluster).unwrap();
    decode_state(&state).unwrap();
    let outcome = format!("{results}{}\n", std::str::from_utf8(&state).unwrap());
    let path = dir.join("state.json");
    if std::env::var_os("THREEFS_RECORD_LOG").is_some() {
        std::fs::write(&path, &outcome).unwrap();
    }
    assert_eq!(std::fs::read_to_string(&path).unwrap(), outcome);
    let missing: Vec<_> = (0..KINDS).filter(|kind| !kinds.contains(kind)).collect();
    assert!(missing.is_empty(), "never applied: {missing:?}");
}

#[test]
fn a_manager_stops_at_what_it_does_not_know() {
    let fields = [
        r#"{"Route":{"command":{"Rotate":1},"only_if":3}}"#,
        r#"{"Route":{"command":{"SetChain":{"id":1,"targets":[1],"only_if":3}}}}"#,
        r#"{"Route":{"command":{"Join":{"node":1,"addr":"a:1","targets":
            [{"id":1,"disk":"d","complete":false,"weight":2}]}}}}"#,
        r#"{"Route":{"command":{"Unheard":1}}}"#,
    ];
    for json in fields {
        assert!(strict::<Operation>(json.as_bytes()).is_err(), "{json}");
    }
    let (routing, cluster) = Default::default();
    let state = encode_state(&routing, &cluster).unwrap();
    let mut state: serde_json::Value = serde_json::from_slice(&state).unwrap();
    state["routing"]["nodes"]["1"] = serde_json::json!({ "online": false, "weight": 2 });
    state["routing"]["version"] = 1.into();
    let error = decode_state(state.to_string().as_bytes()).unwrap_err();
    assert_eq!(error.code(), StatusCode::VersionMismatch);
    assert!(error.message().contains("weight"), "{error}");
}
