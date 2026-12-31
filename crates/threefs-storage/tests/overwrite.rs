//! Count replies at real disk-backed replicas without decoding private RPCs.

use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_net::SimNetwork;
use threefs_storage::{Chain, Mutation, Replica, RequestId};

const HEAD: NodeId = NodeId(1);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [HEAD, NodeId(2), TAIL];
const CLIENT: NodeId = NodeId(4);
const SIZE: usize = 512 * 1024;

struct Root(PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn a_covering_write_fetches_only_receipts_and_preserves_retry_decisions() -> Result<()> {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("overwrite-{}", std::process::id()));
    fs::create_dir(&path)?;
    let root = Root(path);
    let net = SimNetwork::new(17, Default::default())?;
    let replies = Arc::new(Mutex::new(Vec::new()));
    let chain_id = ChainId(9);
    let epoch = ChainVersion(2);
    for node in PEERS {
        let engine = ChunkEngine::open_with_config(
            &root.0.join(node.get().to_string()),
            EngineConfig {
                max_chunk: 1 << 20,
                regions: 17,
            },
        )?;
        let replica = Replica::new(Arc::new(engine), chain_id, epoch, node == TAIL);
        let replies = Arc::clone(&replies);
        net.bind(node, move |request| {
            let reply = replica.handle(request)?;
            replies
                .lock()
                .unwrap()
                .push((node, reply.payload.as_bytes().len()));
            Ok(reply)
        })?;
    }
    let transport = net.bind(CLIENT, |_| Err(ThreeFsError::unimplemented("client")))?;
    let chain = Chain::new(chain_id, epoch, PEERS.to_vec(), transport)?;
    let key = ChunkId::new(b"checkpoint");
    let put = |client, sequence, data| {
        replies.lock().unwrap().clear();
        let request = RequestId {
            client: ClientId(client),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(sequence),
        };
        chain.update(
            &key,
            request,
            Mutation::Write { offset: 0, data },
            FeatureFlags::DEFAULT,
        )
    };
    let first_reply = |calls| {
        let trace = replies.lock().unwrap();
        assert_eq!(trace.len(), calls, "unexpected RPC count: {trace:?}");
        assert_eq!(trace[0].0, HEAD);
        trace[0].1
    };
    let read_all = async |expected: &Bytes| -> Result<()> {
        for node in PEERS {
            let value = chain.read(node, &key).await?;
            assert!(value.as_ref() == Some(expected), "wrong bytes at {node:?}");
        }
        Ok(())
    };

    let original = Bytes::from(vec![0x51; SIZE]);
    let replacement = Bytes::from(vec![0xb7; SIZE]);
    assert_eq!(put(1, 1, original.clone()).await?, ChunkVer(1));

    // One initial head query, three forward calls and two reverse commits.
    // Exact coverage must eliminate the old bytes without a second lookup.
    assert_eq!(put(2, 1, replacement.clone()).await?, ChunkVer(2));
    // The 22-byte envelope and value header precede 62 bytes per receipt.
    assert_eq!(first_reply(6), 84);
    read_all(&replacement).await?;

    // Both clients use the same channel and sequence. Retrying the first
    // client's original operation returns its old version without rewriting.
    assert_eq!(put(1, 1, original.clone()).await?, ChunkVer(1));
    assert_eq!(first_reply(1), 146);
    assert_eq!(
        put(1, 1, replacement.clone()).await.unwrap_err().code(),
        StatusCode::VersionMismatch
    );
    read_all(&replacement).await?;

    // One byte short still requires preserving the suffix.
    let prefix = original.slice(..SIZE - 1);
    assert_eq!(put(1, 2, prefix.clone()).await?, ChunkVer(3));
    assert_eq!(first_reply(6), SIZE + 146);
    let mut expected = original.to_vec();
    expected[SIZE - 1] = replacement[SIZE - 1];
    read_all(&expected.into()).await?;

    // Only the tail's reply is lost. Its new, longer version must already
    // be visible, and retrying must finish the reverse commit exactly once.
    let larger = Bytes::from(vec![0x29; SIZE + 1]);
    net.partition(TAIL, CLIENT);
    let lost = put(2, 2, larger.clone()).await.unwrap_err();
    assert_eq!(lost.code(), StatusCode::TimedOut);
    assert_eq!(first_reply(4), 146);
    net.heal(TAIL, CLIENT);
    read_all(&larger).await?;
    assert_eq!(put(2, 2, larger.clone()).await?, ChunkVer(4));
    assert_eq!(put(1, 2, prefix).await?, ChunkVer(3));
    assert_eq!(
        put(2, 2, vec![0x42; SIZE + 1].into())
            .await
            .unwrap_err()
            .code(),
        StatusCode::VersionMismatch
    );
    read_all(&larger).await?;
    assert_eq!(chain.verify().await?, 1);
    Ok(())
}
