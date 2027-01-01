use std::fmt::Debug;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, InodeId,
    LocalTargetState, NodeId, RoutingInfoVersion, StatusCode, TargetId,
};

use super::wire::{Reader, Writer};
use super::*;

fn round_trip<R>(request: R, response: R::Response)
where
    R: RpcRequest + Debug + PartialEq,
    R::Response: Debug + PartialEq + Clone,
{
    let req = request.encode_request(42).unwrap();
    let req = MessagePacket::decode(req.encode().unwrap()).unwrap();
    assert_eq!(R::decode_request(&req).unwrap(), request);

    let rsp = R::encode_response(&req, Ok(response.clone())).unwrap();
    let rsp = MessagePacket::decode(rsp.encode().unwrap()).unwrap();
    assert_eq!(R::decode_response(42, &rsp).unwrap(), response);
    assert!(R::decode_response(43, &rsp).is_err());
    assert!(R::decode_request(&rsp).is_err());
    assert!(R::decode_response(42, &req).is_err());

    for n in 0..req.payload.as_bytes().len() {
        let short =
            MessagePacket::request(R::SERVICE, R::METHOD_ID, 42, req.payload.bytes().slice(..n));
        assert!(R::decode_request(&short).is_err());
    }
    for n in 0..rsp.payload.as_bytes().len() {
        let short = req.response(rsp.payload.bytes().slice(..n));
        assert!(R::decode_response(42, &short).is_err());
    }
}

#[test]
fn all_methods_round_trip_and_reject_each_truncation() {
    round_trip(
        GetRoutingInfo {
            cluster: 8,
            known_version: RoutingInfoVersion(3),
        },
        RoutingInfo {
            version: RoutingInfoVersion(4),
            snapshot: Bytes::from_static(b"cached"),
        },
    );
    round_trip(
        GetRoutingChanges {
            cluster: 8,
            known_version: RoutingInfoVersion(3),
            checksum: 9,
        },
        RoutingChanges {
            version: RoutingInfoVersion(4),
            checksum: 7,
            base: RoutingInfoVersion(3),
            snapshot: Bytes::from_static(b"cached"),
        },
    );
    round_trip(
        RegisterNode {
            cluster: 8,
            node: NodeId(1),
            addr: "10.0.0.1:80".into(),
            peer_addr: Some("10.1.0.1:80".into()),
            targets: vec![
                RegisterTarget {
                    target: TargetId(9),
                    disk: "a".into(),
                    adopted: None,
                    complete: false,
                },
                RegisterTarget {
                    target: TargetId(10),
                    disk: "b".into(),
                    adopted: Some(Adopted {
                        chain: ChainId(2),
                        version: ChainVersion(3),
                    }),
                    complete: false,
                },
            ],
        },
        Registration {
            version: RoutingInfoVersion(4),
            incarnation: 4,
        },
    );
    let report = |state| TargetReport {
        target: TargetId(1),
        chain: ChainId(2),
        chain_version: ChainVersion(3),
        state,
    };
    round_trip(
        Heartbeat {
            cluster: 8,
            node: NodeId(1),
            incarnation: 4,
            targets: vec![
                report(LocalTargetState::Online),
                report(LocalTargetState::Offline),
                report(LocalTargetState::UpToDate),
            ],
            unreachable: vec![Unreachable {
                target: TargetId(1),
                peer: TargetId(2),
                chain: ChainId(3),
                chain_version: ChainVersion(4),
            }],
        },
        HeartbeatReply {
            version: RoutingInfoVersion(5),
            lease_micros: 1,
            config_version: 2,
            leave: vec![LeaveChain {
                target: TargetId(1),
                chain: ChainId(3),
                chain_version: ChainVersion(4),
            }],
        },
    );
    round_trip(
        Mutate {
            cluster: 8,
            expected: Some(RoutingInfoVersion(5)),
            command: Bytes::from_static(b"{}"),
        },
        Revision {
            version: RoutingInfoVersion(6),
        },
    );
    let config = ConfigInfo {
        version: 2,
        content: "a = 1".into(),
        description: "why".into(),
    };
    let label = Label {
        key: "rack".into(),
        value: "r1".into(),
    };
    round_trip(
        SetConfig {
            cluster: 8,
            kind: "storage".into(),
            current: 1,
            content: "a = 1".into(),
            description: "why".into(),
        },
        ConfigVersion { version: 2 },
    );
    round_trip(
        GetConfig {
            cluster: 8,
            kind: "storage".into(),
            version: Some(2),
            known: 1,
        },
        ConfigReply {
            config: Some(config.clone()),
        },
    );
    round_trip(
        ListConfigs { cluster: 8 },
        ConfigKinds {
            kinds: vec![ConfigKind {
                kind: "storage".into(),
                versions: vec![1, 2],
            }],
        },
    );
    round_trip(
        TagClients {
            cluster: 8,
            universal: "host".into(),
            set: vec![label.clone()],
            remove: vec!["old".into()],
        },
        Tagged {
            labels: vec![label.clone()],
        },
    );
    round_trip(
        ExtendSession {
            cluster: 8,
            client: "c".into(),
            start: 3,
            kind: "client".into(),
            universal: "host".into(),
            description: "test".into(),
            config_version: 1,
        },
        SessionReply {
            config: Some(config),
            labels: vec![label],
            timeout_micros: 5,
        },
    );
    round_trip(
        ListSessions { cluster: 8 },
        Sessions {
            complete: true,
            sessions: vec![Session {
                client: "c".into(),
                start: 3,
                kind: "client".into(),
                universal: "host".into(),
                description: "test".into(),
                idle_micros: 9,
            }],
        },
    );
    let view = GroupView {
        epoch: 2,
        primary: NodeId(1),
        members: vec![GroupMember {
            node: NodeId(1),
            addr: "10.0.0.3:80".into(),
        }],
    };
    round_trip(
        GetGroup {
            cluster: 8,
            group: 1,
        },
        GroupReply {
            view: Some(view.clone()),
        },
    );
    round_trip(
        ReplaceGroup {
            cluster: 8,
            group: 1,
            view,
        },
        GroupReplaced { replaced: true },
    );
    round_trip(
        ExportState { cluster: 8 },
        StateExport {
            state: Bytes::from_static(b"{}"),
        },
    );
    round_trip(
        ImportState {
            cluster: 8,
            state: Bytes::from_static(b"{}"),
        },
        Revision {
            version: RoutingInfoVersion(6),
        },
    );
    round_trip(
        GetChallenge { cluster: 8 },
        Challenge {
            nonce: Bytes::from_static(b"once"),
        },
    );
    round_trip(
        Authorized {
            cluster: 8,
            nonce: Bytes::from_static(b"once"),
            method: 36,
            body: Bytes::from_static(b"request"),
            proof: Bytes::from_static(b"proof"),
        },
        AuthorizedReply {
            body: Bytes::from_static(b"reply"),
        },
    );
    let manager = Manager {
        node: NodeId(1),
        addr: "10.0.0.2:80".into(),
        voter: true,
    };
    let managers = Managers {
        cluster: 8,
        term: 2,
        leader: Some(NodeId(1)),
        members: vec![manager.clone()],
    };
    round_trip(GetManagers {}, managers.clone());
    round_trip(
        ChangeManager {
            cluster: 8,
            node: NodeId(1),
            member: Some(manager),
        },
        managers,
    );
    round_trip(
        Consensus {
            body: Bytes::from_static(b"ask"),
        },
        ConsensusReply {
            body: Bytes::from_static(b"answer"),
        },
    );
    round_trip(
        QueryChunk {
            chain: ChainId(55),
            chunk: ChunkId::new([0, 0xff, 1]),
        },
        ChunkMetadata {
            chain_version: ChainVersion(5),
            committed: ChunkVer(10),
            updated: ChunkVer(11),
            size: 1024,
            crc32c: 0xaabb_ccdd,
        },
    );
    round_trip(
        StatInodes {
            inodes: vec![InodeId(u64::MAX)],
        },
        InodeBatch { inodes: vec![None] },
    );
    round_trip(
        EcEcho {
            message: Bytes::from_static(b"ping"),
        },
        EcEchoResponse {
            message: Bytes::from_static(b"ping"),
        },
    );
    round_trip(
        GetDiskStatus {
            node: NodeId(10),
            disk_index: 3,
        },
        DiskStatus {
            capacity_bytes: 1 << 40,
            free_bytes: 1 << 30,
            local_head_chains: 8,
        },
    );
}

#[test]
fn guarded_replacements_versioned_reads_and_listings_round_trip() {
    let at = ChainEpoch {
        chain: ChainId(7),
        version: ChainVersion(9),
    };
    let chunk = ChunkId::new([0, 0xff]);
    let bytes = Bytes::from_static(b"bytes");
    let version = ChunkVer(4);
    for (guard, change) in [
        (ChunkGuard::Any, ChunkChange::Put(bytes.clone())),
        (ChunkGuard::Absent, ChunkChange::Seal(bytes.clone())),
        (ChunkGuard::Version(version), ChunkChange::Remove),
        (ChunkGuard::Any, ChunkChange::Write(5, bytes.clone())),
        (ChunkGuard::Any, ChunkChange::Truncate(6)),
        (ChunkGuard::Any, ChunkChange::Resize(7)),
    ] {
        round_trip(
            ReplaceChunk {
                at: at.clone(),
                chunk: chunk.clone(),
                tag: UpdateTag {
                    client: ClientId(1),
                    channel: ChannelId(2),
                    sequence: ChannelSeqNum(3),
                },
                flags: 0,
                guard,
                change,
            },
            ChunkUpdated { version },
        );
    }
    let range = ChunkRange {
        chunk: chunk.clone(),
        offset: 1,
        len: 2,
    };
    let values = [
        ChunkContent::Absent,
        ChunkContent::Data(bytes.clone()),
        ChunkContent::Sealed(bytes.clone()),
    ]
    .map(|content| ChunkVersion { version, content });
    round_trip(
        ReadVersions {
            at: at.clone(),
            flags: ReadVersions::BACKGROUND,
            ranges: vec![range; 3],
        },
        VersionsRead {
            values: values.into(),
        },
    );
    let rows = [
        ChunkSummary::Removed,
        ChunkSummary::Data(8),
        ChunkSummary::Sealed(bytes.clone()),
        ChunkSummary::Damaged,
    ]
    .map(|summary| ChunkRow {
        chunk: chunk.clone(),
        version,
        summary,
        unverified: Bytes::new(),
    });
    round_trip(
        QuerySpace { at: at.clone() },
        ChainSpace {
            capacity: 1 << 43,
            free: 5,
        },
    );
    round_trip(
        ListAccesses {
            at: at.clone(),
            chunks: vec![chunk.clone(); 2],
        },
        AccessesListed {
            accesses: vec![
                ChunkAccess {
                    last: 1 << 50,
                    count: 3,
                };
                2
            ],
        },
    );
    round_trip(
        ListChunks {
            at,
            prefix: bytes,
            after: Some(chunk.clone()),
            limit: 3,
            tombstones: true,
            reverse: true,
            peek: None,
        },
        ChunksListed {
            rows: rows.into(),
            next: Some(chunk),
        },
    );
}

#[test]
fn storage_client_and_peer_methods_round_trip() {
    let at = ChainEpoch {
        chain: ChainId(7),
        version: ChainVersion(9),
    };
    let chunk = ChunkId::new([0, 0xff]);
    let tag = UpdateTag {
        client: ClientId(1 << 100),
        channel: ChannelId(3),
        sequence: ChannelSeqNum(1 << 40),
    };
    let done = ChunkUpdated {
        version: ChunkVer(4),
    };
    round_trip(
        WriteChunk {
            at: at.clone(),
            chunk: chunk.clone(),
            tag: tag.clone(),
            flags: 0,
            offset: 5,
            data: Bytes::from_static(b"data"),
        },
        done.clone(),
    );
    round_trip(
        TruncateChunk {
            at: at.clone(),
            chunk: chunk.clone(),
            tag: tag.clone(),
            flags: 1,
            len: 3,
        },
        done.clone(),
    );
    round_trip(
        ExtendChunk {
            at: at.clone(),
            chunk: chunk.clone(),
            tag: tag.clone(),
            flags: 0,
            len: 8,
        },
        done.clone(),
    );
    round_trip(
        RemoveChunk {
            at: at.clone(),
            chunk: chunk.clone(),
            tag,
            flags: 0,
        },
        done,
    );
    round_trip(
        ReadChunks {
            at: at.clone(),
            ranges: vec![ChunkRange {
                chunk,
                offset: 1,
                len: 2,
            }],
        },
        ChunksRead {
            values: vec![Some(Bytes::from_static(b"ab")), None, Some(Bytes::new())],
        },
    );
    let query = QueryEpoch { at: at.clone() }.encode_request(1).unwrap();
    let reply = QueryEpoch::encode_response(
        &query,
        Ok(EpochAdopted {
            version: at.version,
            max_chunk: 1 << 20,
            floor: ChunkVer(5),
            room: Room {
                free: vec![9, 7],
                reserve: 8,
            },
        }),
    );
    assert_eq!(
        QueryEpoch::decode_response(1, &reply.unwrap()).unwrap(),
        EpochAdopted {
            version: at.version,
            max_chunk: 1 << 20,
            floor: ChunkVer(5),
            room: Room {
                free: vec![9, 7],
                reserve: 8,
            },
        }
    );
    let finish = FinishSync { at }.encode_request(2).unwrap();
    let reply = FinishSync::encode_response(&finish, Ok(SyncFinished {})).unwrap();
    assert!(FinishSync::decode_response(2, &reply).is_ok());
}

#[test]
fn query_schema_and_bounds() {
    let query = QueryChunk {
        chain: ChainId(0x0102_0304),
        chunk: ChunkId::new([255, 254]),
    };
    let mut req = query.encode_request(5).unwrap();
    assert_eq!(req.payload.as_bytes(), &[1, 1, 2, 3, 4, 0, 2, 255, 254]);
    assert!(EcEcho::decode_request(&req).is_err());
    req.header.method_id = 0xffff;
    assert!(QueryChunk::decode_request(&req).is_err());

    for len in [0, 65536] {
        let request = QueryChunk {
            chain: query.chain,
            chunk: ChunkId::new(vec![0; len]),
        };
        assert!(request.encode_request(9).is_err());
    }
    for body in [
        &[1, 0, 0, 0, 1, 0, 0][..],
        &[1, 0, 0, 0, 1, 255, 255, 0],
        &[1, 0, 0, 0, 1, 0, 1, 0, 0],
    ] {
        let invalid = MessagePacket::request(
            ServiceId::Storage,
            QueryChunk::METHOD_ID,
            1,
            Bytes::copy_from_slice(body),
        );
        assert!(QueryChunk::decode_request(&invalid).is_err());
    }
}

#[test]
fn opaque_fields_share_payload_and_check_version_and_size() {
    let request = EcEcho {
        message: Bytes::from_static(b"123"),
    }
    .encode_request(1)
    .unwrap();
    let echo = EcEcho::decode_request(&request).unwrap();
    assert_eq!(
        echo.message.as_ptr(),
        request.payload.as_bytes()[5..].as_ptr()
    );
    let unknown = request.response(Bytes::from_static(&[255, 0, 0, 0, 0]));
    assert_eq!(
        EcEcho::decode_response(1, &unknown).unwrap_err().code(),
        StatusCode::VersionMismatch
    );
    let huge = request.response(Bytes::from_static(&[1, 255, 255, 255, 255]));
    assert!(EcEcho::decode_response(1, &huge).is_err());
    let too_large = EcEcho {
        message: Bytes::from(vec![0; crate::MAX_PAYLOAD_LEN - 4]),
    };
    assert!(too_large.encode_request(1).is_err());
}

#[test]
fn dispatch_returns_correlated_service_error() {
    message! { Find { inode: InodeId } }
    service!(FindService, FIND, Meta { find = 100: Find -> Find });
    struct Missing;
    impl FindService for Missing {
        async fn find(&self, request: Find) -> Result<Find> {
            Err(ThreeFsError::new(
                StatusCode::NotFound,
                request.inode.to_string(),
            ))
        }
    }

    let request = Find {
        inode: InodeId(123),
    }
    .encode_request(4)
    .unwrap();
    let mut task = std::pin::pin!(Missing.dispatch(&request));
    let Poll::Ready(reply) = task.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("find unexpectedly suspended")
    };
    let reply = MessagePacket::decode(reply.unwrap().encode().unwrap()).unwrap();
    let error = Find::decode_response(4, &reply).unwrap_err();
    assert_eq!(error.code(), StatusCode::NotFound);
    assert_eq!(error.message(), "InodeId(123)");
}

mod many {
    use super::*;

    message! { Ping {} }
    message! { Add { left: u64, right: u64 } }
    message! { Sum { total: u64 } }
    service!(Several, SEVERAL, Meta {
        ping = 100: Ping -> Ping,
        add = 101: Add -> Sum,
    });

    struct Local;
    impl Several for Local {
        async fn ping(&self, request: Ping) -> Result<Ping> {
            Ok(request)
        }

        async fn add(&self, request: Add) -> Result<Sum> {
            Ok(Sum {
                total: request.left + request.right,
            })
        }
    }

    fn call(packet: &MessagePacket) -> Result<MessagePacket> {
        let mut task = std::pin::pin!(Local.dispatch(packet));
        let Poll::Ready(reply) = task.as_mut().poll(&mut Context::from_waker(Waker::noop())) else {
            panic!("unexpectedly suspended")
        };
        reply
    }

    #[test]
    fn one_service_routes_several_methods() {
        let ping = Ping {}.encode_request(1).unwrap();
        assert_eq!(Ping::decode_response(1, &call(&ping).unwrap()), Ok(Ping {}));
        let mut add = Add { left: 2, right: 3 }.encode_request(2).unwrap();
        let sum = Add::decode_response(2, &call(&add).unwrap()).unwrap();
        assert_eq!(sum.total, 5);

        add.header.method_id = 102;
        assert_eq!(call(&add).unwrap_err().code(), StatusCode::Unimplemented);
        add.header.method_id = 101;
        add.header.service = ServiceId::Storage;
        assert_eq!(call(&add).unwrap_err().code(), StatusCode::Unimplemented);
    }
}

/// Managers are upgraded first, so they have to understand older servers.
#[test]
fn registrations_without_complete_targets_keep_their_first_form() -> Result<()> {
    let mut request = RegisterNode {
        cluster: 1,
        node: NodeId(2),
        addr: "a".into(),
        peer_addr: None,
        targets: vec![RegisterTarget {
            target: TargetId(3),
            disk: "d".into(),
            adopted: None,
            complete: false,
        }],
    };
    let old = request.encode_request(1)?;
    let bytes = old.payload.bytes();
    let first_form = [
        &[1][..],
        &1u64.to_be_bytes(),
        &2u32.to_be_bytes(),
        &[0, 0, 0, 1, b'a', 0],
        &[0, 0, 0, 1],
        &3u64.to_be_bytes(),
        &[0, 0, 0, 1, b'd', 0],
    ]
    .concat();
    assert_eq!(&bytes[..], first_form);
    assert_eq!(RegisterNode::decode_request(&old)?, request);
    request.targets[0].complete = true;
    let new = request.encode_request(1)?;
    assert_eq!((new.header.needs, new.payload.bytes()[0]), (2, 2));
    assert_eq!(RegisterNode::decode_request(&new)?, request);
    // Managers of the first form assume an incomplete target, which is safe.
    let for_old = request.encode_request_for(1, 1)?;
    assert_eq!(for_old.header.needs, 1);
    assert_eq!(for_old.payload.bytes()[..], first_form);
    Ok(())
}

#[test]
fn methods_have_the_names_of_their_contracts() {
    for (service, method, name) in [
        (ServiceId::Mgmtd, 37, Some("consensus")),
        (ServiceId::Meta, 1, Some("stat_path")),
        (ServiceId::Meta, 101, Some("ship_log")),
        (ServiceId::Storage, 24, Some("read_chunks")),
        (ServiceId::Storage, 121, Some("finish_sync")),
        (ServiceId::Storage, 1, None),
        (ServiceId::EcWorker, 1, Some("echo")),
        (ServiceId::GcWorker, 3, Some("get_disk_status")),
    ] {
        assert_eq!(method_name(service, method), name);
    }
}
