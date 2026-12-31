//! Which passes a scheduled worker runs, and with which plan.

mod support;

use std::sync::Mutex;
use std::time::Duration;

use bytes::Bytes;
use support::Cluster;
use threefs_core::{ChainId, ChunkId, Result, StatusCode, ThreeFsError};
use threefs_ec::{
    Config, EcStore, EcWorker, EncodingArgs, Group, Layout, MatrixKind, Plan, Report, Schedule,
    Scheduled, State,
};

const SOURCE: ChainId = ChainId(1);

/// Hands out what the test put here last.
struct Script(Mutex<Option<Vec<Group>>>);

impl Plan for &Script {
    async fn groups(&self) -> Result<Vec<Group>> {
        let groups = self.0.lock().unwrap().clone();
        groups.ok_or_else(|| ThreeFsError::new(StatusCode::Unavailable, "no managers"))
    }
}

const fn secs(secs: u64) -> Duration {
    Duration::from_secs(secs)
}

#[tokio::test]
async fn passes_run_when_due_and_outlive_a_lost_manager() {
    let encoding = EncodingArgs {
        matrix: MatrixKind::Cauchy,
        data_fragments: 2,
        parity_fragments: 1,
    };
    let group = Group {
        sources: vec![SOURCE],
        layout: Layout::new(encoding, (100..103).map(ChainId).collect()).unwrap(),
    };
    let cluster = Cluster::default();
    let key = ChunkId::new(b"key");
    let data = Bytes::from(vec![7; 1000]);
    cluster.edit(|inner| inner.set(SOURCE, &key, State::Data(data.clone())));
    let config = Config {
        min_len: 1,
        cold_after: secs(20),
        ..Config::default()
    };
    let schedule = Schedule {
        convert: secs(10),
        maintain: secs(25),
        verify: secs(40),
    };
    let plan = Script(Mutex::new(None));
    let worker = EcWorker::new(EcStore::new(&cluster), Vec::new(), config);
    let mut scheduled = Scheduled::new(&plan, worker, schedule, secs(100));

    // Nothing counts as done before the first plan.
    assert!(scheduled.run_due(secs(100)).await.is_err());
    assert_eq!(scheduled.idle(secs(100)), Duration::ZERO);
    *plan.0.lock().unwrap() = Some(vec![group]);
    let ran = scheduled.run_due(secs(101)).await.unwrap();
    assert_eq!(ran.maintained, Some(Report::default()));
    assert_eq!(ran.converted, Some(Report::default()));
    assert_eq!(scheduled.idle(secs(102)), secs(9));
    assert_eq!(
        scheduled.run_due(secs(110)).await.unwrap(),
        Default::default()
    );

    // The key turns cold while the managers are away.
    *plan.0.lock().unwrap() = None;
    let mut log = Vec::new();
    for now in 111..=142 {
        let ran = scheduled.run_due(secs(now)).await.unwrap();
        assert_eq!(ran.stale.is_some(), ran != Default::default());
        if let Some(report) = ran.maintained {
            assert_eq!((report.failed, report.repaired), (0, u64::from(now == 140)));
            log.push((now, "maintain"));
        }
        if let Some(report) = ran.converted {
            assert_eq!(
                (report.failed, report.converted),
                (0, u64::from(now == 121))
            );
            log.push((now, "convert"));
        }
        if now == 130 {
            cluster.edit(|inner| inner.tables.get_mut(&ChainId(101)).unwrap().clear());
        }
    }
    let expected = [
        (111, "convert"),
        (121, "convert"),
        (126, "maintain"),
        (131, "convert"),
        (140, "maintain"),
        (141, "convert"),
    ];
    assert_eq!(log, expected);
    let value = scheduled.worker().store().read(SOURCE, &key).await.unwrap();
    assert_eq!(value.data, Some(data));
}
