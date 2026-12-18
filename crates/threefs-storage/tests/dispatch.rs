//! Dispatch through the same coordinator, socket pairs and disks as the CLI.

use std::fs;
use std::path::PathBuf;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, Uid,
};
use threefs_storage::{
    Dispatcher, LocalChain, MAX_BATCH_READS, MAX_VALUE, Mutation, ReadRange, RequestId,
};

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

fn range(id: &ChunkId, offset: u32, len: u32) -> ReadRange {
    ReadRange {
        id: id.clone(),
        offset,
        len,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn maximum_batch_enters_a_busy_window_without_raising_scalar_limits() -> Result<()> {
    let root = Root::new("max-batch")?;
    let local = LocalChain::open(&root.0).await?;
    let queue = Dispatcher::new(local.chain(), 1, 4096, 1, 1)?;
    let id = ChunkId::new(b"large");
    let data = Bytes::from(vec![0xa5; MAX_VALUE]);
    queue
        .update(WRITER, &id, request(1, 1), write(data.clone()), FLAGS)
        .await?;
    let mut ranges = vec![range(&id, 0, 1); MAX_BATCH_READS];
    let longest = MAX_VALUE - (MAX_BATCH_READS - 1);
    ranges[0].len = longest as u32;

    // The full budget plus 127 minimum charges must fit even on the queued path.
    let mut held = Box::pin(queue.read(READER, NodeId(1), &id, 1));
    let mut batch = Box::pin(queue.read_batch(READER, NodeId(2), &ranges));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(held.as_mut().poll(&mut cx).is_pending());
    assert!(batch.as_mut().poll(&mut cx).is_pending());
    // Reject malformed input before queueing even when every slot is full.
    let mut invalid = ranges.clone();
    invalid[0].len += 1;
    let mut bad_batch = Box::pin(queue.read_batch(WRITER, NodeId(3), &invalid));
    assert!(matches!(bad_batch.as_mut().poll(&mut cx),
        Poll::Ready(Err(err)) if err.code() == StatusCode::InvalidArgument));
    let mut bad_estimate = Box::pin(queue.read(WRITER, NodeId(3), &id, MAX_VALUE as u32 + 1));
    assert!(matches!(bad_estimate.as_mut().poll(&mut cx),
        Poll::Ready(Err(err)) if err.code() == StatusCode::InvalidArgument));

    drop(held);
    let result = batch.await?;
    assert_eq!(result.len(), MAX_BATCH_READS);
    assert_eq!(result[0], Some(data.slice(..longest)));
    for item in &result[1..] {
        assert_eq!(item.as_deref(), Some(&[0xa5][..]));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_and_grant_handoff_respect_overlapping_range_charges() -> Result<()> {
    let root = Root::new("batch-handoff")?;
    let local = LocalChain::open(&root.0).await?;
    let queue = Dispatcher::new(local.chain(), 1, 4096, 1, 2)?;
    let id = ChunkId::new(b"missing");
    let ranges = [range(&id, 0, 1), range(&id, 0, 1)];
    let large_user = Uid(10);
    let batch = || Box::pin(queue.read_batch(large_user, NodeId(2), &ranges));
    let read = || Box::pin(queue.read(READER, NodeId(3), &id, 1));
    let mut cx = Context::from_waker(Waker::noop());
    let mut held = read();
    assert!(held.as_mut().poll(&mut cx).is_pending());
    let mut waiting = batch();
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    drop(waiting);
    let mut replacement = batch();
    assert!(replacement.as_mut().poll(&mut cx).is_pending());
    let mut scalar = read();
    assert!(scalar.as_mut().poll(&mut cx).is_pending());
    drop(held);

    // Each UID can queue one job. The duplicate ranges need two quanta,
    // so the later scalar reader owns the first grant. Only that user's
    // waiting slot can now be refilled, before either call is polled again.
    assert!(matches!(batch().as_mut().poll(&mut cx),
        Poll::Ready(Err(err)) if err.code() == StatusCode::Unavailable));
    let mut following = read();
    assert!(following.as_mut().poll(&mut cx).is_pending());
    drop(scalar);
    let (values, absent) = tokio::try_join!(replacement, following)?;
    assert_eq!(values, [None, None]);
    assert_eq!(absent, None);
    Ok(())
}

#[tokio::test]
async fn interleaved_ranges_from_one_key_never_mix_concurrent_replacements() -> Result<()> {
    let root = Root::new("batch-replace")?;
    let local = LocalChain::open(&root.0).await?;
    let queue = Dispatcher::new(local.chain(), 2, 4096, 2, 4)?;
    let hot = ChunkId::new(b"checkpoint");
    let fixed = ChunkId::new(b"marker");
    let ranges = [
        range(&hot, 1024, 256),
        range(&fixed, 1, 3),
        range(&hot, 63, 1024),
        range(&ChunkId::new(b"absent"), 0, 1),
        // This separate span must use the same image even after the two
        // overlapping ranges and their duplicate have been coalesced.
        range(&hot, 1853, 148),
        range(&hot, 1024, 256),
    ];
    let image =
        |version: u8| Bytes::from((0..2048).map(|i| (i as u8) ^ version).collect::<Vec<_>>());
    let expected = |bytes: &Bytes| {
        vec![
            Some(bytes.slice(1024..1280)),
            Some(Bytes::from_static(b"tag")),
            Some(bytes.slice(63..1087)),
            None,
            Some(bytes.slice(1853..2001)),
            Some(bytes.slice(1024..1280)),
        ]
    };
    let mut previous = image(1);
    queue
        .update(WRITER, &fixed, request(1, 1), write("!tag!"), FLAGS)
        .await?;
    queue
        .update(WRITER, &hot, request(2, 1), write(previous.clone()), FLAGS)
        .await?;
    for version in 2u8..=13 {
        let peer = NodeId(1 + u32::from(version % 3));
        let next = image(version);
        let (ack, observed) = tokio::try_join!(biased;
            queue.update(WRITER, &hot, request(2, version.into()), write(next.clone()), FLAGS),
            queue.read_batch(READER, peer, &ranges)
        )?;
        assert_eq!(ack, ChunkVer(version.into()));
        assert!(observed == expected(&previous) || observed == expected(&next));
        assert_eq!(
            queue.read_batch(READER, peer, &ranges).await?,
            expected(&next)
        );
        previous = next;
    }
    assert_eq!(local.chain().verify().await?, 2);
    Ok(())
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
