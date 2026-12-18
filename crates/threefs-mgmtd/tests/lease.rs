//! Fencing must hold across concurrent elections and durable restarts.
use std::fs;
use std::sync::{Arc, Barrier};
use std::thread;

use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_mgmtd::{Authority, Command, DurableState, FileStore, MemoryStore, Store};
use threefs_net::SimNetwork;

#[test]
fn one_winner_even_at_the_expiration_boundary() -> Result<()> {
    let clock = SimNetwork::new(908, Default::default())?;
    let db = Authority::new(MemoryStore::default(), clock.clone())?;
    let barrier = Barrier::new(8);
    for round in 1..=12 {
        let leases = thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|id| {
                    let gate = &barrier;
                    let db = &db;
                    scope.spawn(move || {
                        gate.wait();
                        db.acquire(NodeId(id), 10)
                    })
                })
                .collect();
            handles
                .into_iter()
                .filter_map(|h| match h.join().unwrap() {
                    Ok(lease) => Some(lease),
                    Err(err) => {
                        assert_eq!(err.code(), StatusCode::Unavailable);
                        None
                    }
                })
                .collect::<Vec<_>>()
        });
        assert_eq!(leases.len(), 1);
        let winner = leases[0];
        assert_eq!(winner.epoch, round);
        clock.advance_to(winner.until_micros)?;
        assert_eq!(db.primary(), None);
        assert_eq!(
            db.renew(winner, 100).unwrap_err().code(),
            StatusCode::VersionMismatch
        );
    }
    Ok(())
}

#[test]
fn restart_preserves_routing_and_fences_old_tokens_even_with_a_new_clock() -> Result<()> {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("epoch-{}", std::process::id()));
    fs::create_dir(&dir)?;
    let reopen = || -> Result<Authority> {
        Authority::new(
            FileStore::open(&dir)?,
            SimNetwork::new(3, Default::default())?,
        )
    };
    let db = reopen()?;
    let first = db.acquire(NodeId(1), 1_000_000)?;
    db.apply(first, Command::Register(NodeId(11)))?;
    let before = db.snapshot();
    db.heartbeat(first, NodeId(11))?;
    assert!(Arc::ptr_eq(&before, &db.snapshot()));
    drop(db);
    let db = reopen()?;
    assert_eq!(db.primary(), None);
    assert_eq!(before, db.snapshot());
    let second = db.acquire(first.node, 1_000_000)?;
    assert!(second.epoch > first.epoch);
    assert_eq!(second.until_micros, first.until_micros);
    assert_eq!(
        db.apply(first, Command::Timeout(NodeId(11)))
            .unwrap_err()
            .code(),
        StatusCode::VersionMismatch
    );
    assert_eq!(before, db.snapshot());
    db.apply(second, Command::Timeout(NodeId(11)))?;
    assert!(!db.snapshot().nodes[&NodeId(11)].online);
    drop(db);
    fs::remove_dir_all(dir)?;
    Ok(())
}

#[test]
fn ambiguous_store_failure_fences_the_authority() -> Result<()> {
    struct FailSecondSave(bool);
    impl Store for FailSecondSave {
        fn load(&self) -> Result<DurableState> {
            Ok(DurableState::default())
        }
        fn save(&mut self, _: &DurableState) -> Result<()> {
            if std::mem::replace(&mut self.0, true) {
                return Err(ThreeFsError::new(
                    StatusCode::Internal,
                    "injected sync failure",
                ));
            }
            Ok(())
        }
    }
    let db = Authority::new(
        FailSecondSave(false),
        SimNetwork::new(42, Default::default())?,
    )?;
    let first = db.acquire(NodeId(1), 100)?;
    assert!(db.apply(first, Command::Register(NodeId(3))).is_err());
    assert!(db.snapshot().nodes.is_empty());
    assert!(db.confirmed_snapshot().is_err());
    assert!(db.primary().is_none());
    assert!(db.acquire(NodeId(2), 10).is_err());
    assert!(db.renew(first, 100).is_err());
    Ok(())
}

#[test]
fn simultaneous_timeout_preserves_previous_head_independent_of_node_id() -> Result<()> {
    use threefs_core::{ChainId, PublicTargetState, TargetId};

    let clock = SimNetwork::new(101, Default::default())?;
    let db = Authority::new(MemoryStore::default(), clock.clone())?;
    let lease = db.acquire(NodeId(99), 100)?;
    for id in 1..=3 {
        db.apply(lease, Command::Register(NodeId(id)))?;
        db.apply(
            lease,
            Command::AddTarget {
                id: TargetId(id.into()),
                node: NodeId(id),
            },
        )?;
    }
    db.apply(
        lease,
        Command::SetChain {
            id: ChainId(1),
            targets: vec![TargetId(2), TargetId(1), TargetId(3)],
        },
    )?;
    let before = db.snapshot();
    clock.advance_to(10)?;
    assert_eq!(db.expire_nodes(lease, 10)?.len(), 3);
    let after = db.snapshot();
    assert_eq!(after.version.get(), before.version.get() + 3);
    assert_eq!(
        after.chains[&ChainId(1)].version.get(),
        before.chains[&ChainId(1)].version.get() + 3
    );
    assert_eq!(
        after.targets[&TargetId(2)].public,
        PublicTargetState::LastSrv
    );
    assert_eq!(db.expire_nodes(lease, 10)?.len(), 0);
    after.validate()
}
