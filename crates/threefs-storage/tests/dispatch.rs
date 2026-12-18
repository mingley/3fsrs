//! Dispatch through the same coordinator, socket pairs and disks as the CLI.

use std::fs;
use std::path::PathBuf;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, Uid,
};
use threefs_storage::{Dispatcher, LocalChain, Mutation, RequestId};

const WRITER: Uid = Uid(7);
const READER: Uid = Uid(8);
const FLAGS: FeatureFlags = FeatureFlags::DEFAULT;

struct Root(PathBuf);

impl Root {
    fn new(name: &str) -> Result<Self> {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("dispatch-{name}-{}", std::process::id()));
        fs::create_dir(&dir)?;
        Ok(Self(dir))
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn request(channel: u16, sequence: u64) -> RequestId {
    RequestId {
        client: ClientId(1),
        channel: ChannelId(channel),
        sequence: ChannelSeqNum(sequence),
    }
}

fn write(data: impl Into<Bytes>) -> Mutation {
    Mutation::Write {
        offset: 0,
        data: data.into(),
    }
}

#[tokio::test]
async fn concurrent_retries_and_small_reads_share_two_slots() -> Result<()> {
    let root = Root::new("mixed")?;
    let local = LocalChain::open(&root.0).await?;
    let queue = Dispatcher::new(local.chain(), 2, 4096, 4, 8)?;
    let small = ChunkId::new(b"lookup");
    let large = ChunkId::new(b"checkpoint");
    let second = ChunkId::new(b"other");
    let marker = Bytes::from_static(b"stable");
    assert_eq!(
        queue
            .update(WRITER, &small, request(1, 1), write(marker.clone()), FLAGS)
            .await?,
        ChunkVer(1)
    );

    for version in 1..=4 {
        let block = Bytes::from(vec![version as u8; 64 * 1024]);
        let retry = || {
            queue.update(
                WRITER,
                &large,
                request(2, version),
                write(block.clone()),
                FLAGS,
            )
        };
        // Start a checkpoint and its identical retry, then queue both a
        // second upload and a read at each replica behind those requests.
        let (a, b, c, head, middle, tail) = tokio::try_join!(biased;
            retry(), retry(),
            queue.update(WRITER, &second, request(3, version), write(block.clone()), FLAGS),
            queue.read(READER, NodeId(1), &small, 6),
            queue.read(READER, NodeId(2), &small, 6),
            queue.read(READER, NodeId(3), &small, 6),
        )?;
        assert_eq!([a, b, c], [ChunkVer(version as u32); 3]);
        for result in [head, middle, tail] {
            assert_eq!(result.as_ref(), Some(&marker));
        }
        for key in [&large, &second] {
            let result = queue
                .read(READER, NodeId(2), key, block.len() as u32)
                .await?;
            assert_eq!(result.as_ref(), Some(&block));
        }
    }

    let error = queue
        .update(WRITER, &large, request(2, 4), Mutation::Remove, FLAGS)
        .await
        .unwrap_err();
    assert_eq!(error.code(), StatusCode::VersionMismatch);
    assert_eq!(
        queue
            .update(WRITER, &large, request(2, 5), Mutation::Remove, FLAGS)
            .await?,
        ChunkVer(5)
    );
    assert_eq!(queue.read(READER, NodeId(3), &large, 1).await?, None);
    assert_eq!(local.chain().verify().await?, 3);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_a_waiting_write_returns_capacity_without_mutating_the_key() -> Result<()> {
    let root = Root::new("cancel")?;
    let local = LocalChain::open(&root.0).await?;
    let queue = Dispatcher::new(local.chain(), 1, 4096, 1, 2)?;
    let skipped = ChunkId::new(b"cancelled");
    let live = ChunkId::new(b"accepted");
    let mut first = Box::pin(queue.read(READER, NodeId(1), &skipped, 1));
    let mut waiting = Box::pin(queue.update(WRITER, &skipped, request(1, 1), write("skip"), FLAGS));

    // Poll synchronously without yielding to the TCP server. The first RPC
    // holds the only slot and the writer has filled its per-user queue.
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    let mut rejected = Box::pin(queue.update(WRITER, &live, request(2, 1), write("full"), FLAGS));
    assert!(matches!(rejected.as_mut().poll(&mut cx),
        Poll::Ready(Err(error)) if error.code() == StatusCode::Unavailable));

    drop(waiting);
    let mut replacement =
        Box::pin(queue.update(WRITER, &live, request(2, 1), write("accepted"), FLAGS));
    assert!(replacement.as_mut().poll(&mut cx).is_pending());
    let (absent, committed) = tokio::try_join!(first, replacement)?;
    assert_eq!(absent, None);
    assert_eq!(committed, ChunkVer(1));
    for node in [NodeId(1), NodeId(2), NodeId(3)] {
        assert_eq!(queue.read(READER, node, &skipped, 4).await?, None);
        assert_eq!(
            queue.read(READER, node, &live, 8).await?.as_deref(),
            Some(&b"accepted"[..])
        );
    }
    assert_eq!(local.chain().verify().await?, 1);
    Ok(())
}
