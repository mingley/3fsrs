use super::*;
use threefs_core::{ChainTableId, ChainTableVersion};

fn file() -> Inode {
    Inode {
        id: InodeId(0x0102),
        acl: Acl {
            uid: Uid(10),
            gid: Gid(20),
            mode: 0o640,
            iflags: 0,
        },
        links: 1,
        accessed: -1,
        modified: 2,
        changed: 3,
        data: InodeData::File(FileData {
            length: 9,
            truncate_version: 1,
            lazy_length: false,
            layout: Layout {
                chains: ChainSelection::List(vec![3, 1]),
                table_version: ChainTableVersion(4),
                ..Layout::template(ChainTableId(1), 4096, 2)
            },
        }),
    }
}

#[test]
fn stored_inodes_round_trip_and_reject_damage() {
    let mut inodes = vec![file()];
    for data in [
        InodeData::Directory(DirectoryData {
            parent: ROOT_INODE,
            name: Bytes::from_static(b"\xff/"),
            layout: Layout::template(ChainTableId(1), 4096, 2),
            lock: Some(ClientId(u128::MAX)),
        }),
        InodeData::Symlink(Bytes::from_static(b"../a")),
        InodeData::Special(SpecialKind::Socket),
    ] {
        inodes.push(Inode { data, ..file() });
    }
    for inode in inodes {
        let bytes = inode.encode().unwrap();
        assert_eq!(Inode::decode(&bytes).unwrap(), inode);
        for cut in 0..bytes.len() {
            assert!(Inode::decode(&bytes.slice(..cut)).is_err());
        }
        let mut newer = bytes.to_vec();
        newer[0] = protocol::CURRENT + 1;
        assert_eq!(
            Inode::decode(&newer.into()).unwrap_err().code(),
            StatusCode::VersionMismatch
        );
    }
}

#[test]
fn chunk_keys_sort_by_file_then_chunk_and_reject_other_spaces() {
    let key = file().chunk_id(7).unwrap();
    assert_eq!(parse_file_chunk_id(&key), Some((InodeId(0x0102), 0, 7)));
    assert!(key < file().chunk_id(256).unwrap());
    assert!(file_chunk_id(InodeId(1), 0, u32::MAX) < file_chunk_id(InodeId(2), 0, 0));
    assert_eq!(parse_file_chunk_id(&ChunkId::new([0; 15])), None);
    assert_eq!(parse_file_chunk_id(&ChunkId::new([1; 16])), None);
}

#[test]
fn only_the_first_matching_permission_class_counts() {
    let acl = Acl {
        mode: 0o067,
        ..file().acl
    };
    let user = |uid, gid, groups: &[u32]| UserInfo {
        uid: Uid(uid),
        gid: Gid(gid),
        groups: groups.iter().map(|&g| Gid(g)).collect(),
    };
    assert!(acl.check(&user(10, 20, &[]), Access::Read).is_err());
    acl.check(&user(11, 20, &[]), Access::ReadWrite).unwrap();
    acl.check(&user(11, 0, &[20]), Access::Read).unwrap();
    assert!(acl.check(&user(11, 20, &[]), Access::Execute).is_err());
    acl.check(&user(11, 0, &[]), Access::Execute).unwrap();
    acl.check(&user(0, 0, &[]), Access::ReadWrite).unwrap();
}

#[test]
fn requests_round_trip_with_optional_fields() {
    let caller = Caller {
        uid: Uid(1),
        gid: Gid(2),
        groups: vec![Gid(3)],
        client: ClientId(4),
        request: 5,
    };
    let request = SetAttributes {
        caller,
        path: PathAt::root("a/b"),
        follow: true,
        uid: None,
        gid: Some(Gid(7)),
        mode: Some(0o700),
        iflags: None,
        accessed: Some(SetTime::Now),
        modified: Some(SetTime::At(-5)),
        layout: None,
    };
    let packet = request.encode_request(1).unwrap();
    assert_eq!(SetAttributes::decode_request(&packet).unwrap(), request);
    let done = SetAttributes::encode_response(&packet, Ok(file())).unwrap();
    assert_eq!(SetAttributes::decode_response(1, &done).unwrap(), file());
    let bad_tag = MessagePacket::request(ServiceId::Meta, 14, 1, Bytes::from_static(&[9]));
    assert!(SetAttributes::decode_request(&bad_tag).is_err());
}

#[test]
fn a_question_about_the_confirmed_log_round_trips() {
    let request = ReadIndex { group: 1 };
    let packet = request.encode_request(7).unwrap();
    assert_eq!(ReadIndex::decode_request(&packet).unwrap(), request);
    let index = ConfirmedIndex {
        position: u64::MAX,
        epoch: 3,
    };
    let reply = ReadIndex::encode_response(&packet, Ok(index.clone())).unwrap();
    assert_eq!(ReadIndex::decode_response(7, &reply).unwrap(), index);
}
