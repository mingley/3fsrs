//! The store and worker on real chunk stores, over TCP, across restarts.

use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
};
use threefs_ec::{
    Chains, Config, EcStore, EcWorker, EncodingArgs, Group, MatrixKind, Report, Sealed, State,
};
use threefs_storage::{Mutation, RequestId};

#[path = "support/disk.rs"]
mod disk;
use disk::{Disks, SOURCE};

const SLOT: u32 = 256 * 1024;
const COUNT: usize = 6;

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn value(seed: usize) -> Bytes {
    let len = 200_000 + seed * 90_001;
    (0..len)
        .map(|i| (i.wrapping_mul(31 + seed) >> 3) as u8)
        .collect()
}

fn key(index: usize) -> ChunkId {
    ChunkId::new([b'k', 0, index as u8])
}

fn worker<C: Chains>(chains: C, layout: &threefs_ec::Layout) -> EcWorker<C> {
    let group = Group {
        sources: vec![SOURCE],
        layout: layout.clone(),
    };
    let config = Config {
        cold_after: Duration::ZERO,
        orphan_after: Duration::ZERO,
        ..Config::default()
    };
    EcWorker::new(EcStore::new(chains), vec![group], config)
}

async fn check<C: Chains>(store: &EcStore<C>, expected: &[Option<Bytes>]) -> Result<()> {
    for (index, data) in expected.iter().enumerate() {
        let id = key(index);
        assert!(store.read(SOURCE, &id).await?.data == *data, "key {index}");
        if let Some(data) = data {
            let part = store.read_range(SOURCE, &id, 77_777, 100_000).await?;
            assert!(part.data.unwrap() == data[77_777..177_777]);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripes_survive_restarts_lost_disks_and_damage() -> Result<()> {
    let root = Scratch(
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("ec-disk-{}", std::process::id())),
    );
    let layout = disk::layout(EncodingArgs {
        matrix: MatrixKind::Cauchy,
        data_fragments: 4,
        parity_fragments: 2,
    });
    fs::create_dir_all(&root.0)?;
    let mut expected: Vec<_> = (0..COUNT).map(|i| Some(value(i))).collect();
    let now = Duration::ZERO;

    // Ordinary clients write, and the worker converts behind their back.
    {
        let disks = Disks::open(&root.0, &layout, SLOT).await?;
        for (index, data) in expected.iter().enumerate() {
            let request = RequestId {
                client: ClientId(7),
                channel: ChannelId(1),
                sequence: ChannelSeqNum(1),
            };
            let (offset, data) = (0, data.clone().unwrap());
            let write = Mutation::Write { offset, data };
            let chain = disks.replicated.chain();
            let flags = FeatureFlags::DEFAULT;
            chain.update(&key(index), request, write, flags).await?;
        }
        let mut worker = worker(disks.chains()?, &layout);
        let report = worker.convert(now).await;
        assert_eq!((report.converted, report.failed), (COUNT as u64, 0));
        assert_eq!(worker.maintain(now, true).await, Report::default());
        check(worker.store(), &expected).await?;
        // Unaware readers get an error, never the descriptor.
        assert!(
            disks
                .replicated
                .chain()
                .read(NodeId(1), &key(0))
                .await
                .is_err()
        );
        assert_eq!(disks.replicated.chain().verify().await?, COUNT);

        // One key is replaced by a direct write, one is removed.
        let (store, chains) = (worker.store(), worker.store().chains());
        let version = store.read(SOURCE, &key(1)).await?.version;
        assert_eq!(version, ChunkVer(2));
        let (id, new) = (key(1), value(9));
        let write = store.write_striped(SOURCE, &id, version, &new, &layout, 5);
        assert_eq!(write.await?, Sealed::Yes);
        expected[1] = Some(new);
        let remove = threefs_ec::Change::Remove;
        chains.update(SOURCE, &key(2), ChunkVer(2), remove).await?;
        expected[2] = None;
        let report = worker.maintain(now, false).await;
        assert_eq!((report.removed, report.failed), (12, 0));
        assert_eq!(worker.maintain(now, true).await, Report::default());
        check(worker.store(), &expected).await?;
    }

    // Two disks are replaced by empty ones while everything is stopped.
    for &chain in &layout.chains[1..3] {
        fs::remove_dir_all(disk::store_dir(&root.0, chain))?;
    }
    {
        let disks = Disks::open(&root.0, &layout, SLOT).await?;
        let mut worker = worker(disks.chains()?, &layout);
        check(worker.store(), &expected).await?;
        let report = worker.maintain(now, false).await;
        assert_eq!((report.repaired, report.failed), (10, 0));
        assert_eq!(worker.maintain(now, true).await, Report::default());
        // The rebuilt fragments now stand in for two others.
        for &chain in &layout.chains[3..5] {
            worker.store().chains().set_available(chain, false);
        }
        check(worker.store(), &expected).await?;
    }

    // Bytes rot on one disk. The chunk store notices, and the worker moves
    // every affected value to a stripe that does not depend on them.
    let extents = disk::store_dir(&root.0, layout.chains[0]).join("extents.bin");
    let file = File::options().read(true).write(true).open(extents)?;
    let mut slot = vec![0; 100];
    for offset in (0..file.metadata()?.len()).step_by(SLOT as usize) {
        file.read_exact_at(&mut slot, offset)?;
        slot.iter_mut().for_each(|byte| *byte ^= 0x55);
        file.write_all_at(&slot, offset)?;
    }
    drop(file);
    let disks = Disks::open(&root.0, &layout, SLOT).await?;
    let mut worker = worker(disks.chains()?, &layout);
    check(worker.store(), &expected).await?;
    let report = worker.maintain(now, true).await;
    assert_eq!((report.rewritten, report.failed), (5, 0), "{report:?}");
    let report = worker.maintain(now, true).await;
    assert_eq!((report.removed, report.failed), (30, 0), "{report:?}");
    assert_eq!(worker.maintain(now, true).await, Report::default());
    check(worker.store(), &expected).await?;
    for &chain in &layout.chains[1..3] {
        worker.store().chains().set_available(chain, false);
    }
    check(worker.store(), &expected).await?;
    let found = worker.store().chains().read(SOURCE, &key(0), 0, 0).await?;
    assert!(matches!(found.state, State::Sealed(_)));
    Ok(())
}
