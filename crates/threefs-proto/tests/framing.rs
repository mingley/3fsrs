//! Public wire contract, including malformed frames with valid checksums.
use bytes::{Buf, Bytes};
use threefs_core::{StatusCode, ThreeFsError, crc32c};
use threefs_proto::{
    HEADER_LEN, MAX_FRAME_LEN, MAX_PAYLOAD_LEN, MessageHeader, MessagePacket, PieceReader,
    RawPayload, ServiceId, encode_frame,
};

fn request(id: u64) -> MessagePacket {
    MessagePacket::request(ServiceId::Mgmtd, 1, id, Bytes::new())
}

#[test]
fn version_one_golden_frame_and_zero_copy_decode() {
    let mut req =
        MessagePacket::request(ServiceId::Storage, 0x1122, 0x0102030405060708, "123456789");
    req.header.deadline_micros = 123456789;
    req.header.trace_id = 0x0102030405060708;
    req.header.trace_micros = 12345;
    let frame = req.encode().unwrap();
    // Independent bitwise Castagnoli reference with reflected polynomial 0x82f63b78.
    let expected = b"\x00\x00\x00\x45\x33\x46\x52\x53\x01\x00\x00\x00\x00\x03\x11\x22\
                     \x00\x00\x00\x01\x01\x02\x03\x04\x05\x06\x07\x08\x00\x00\x00\x00\
                     \x07\x5b\xcd\x15\x01\x02\x03\x04\x05\x06\x07\x08\x00\x00\x00\x00\
                     \x00\x00\x30\x39\x00\x00\x00\x09\xe3\x06\x92\x83\x23\x93\x0e\x11\
                     123456789";
    assert_eq!(&frame[..], expected);
    let decoded = MessagePacket::decode(frame.clone()).unwrap();
    assert_eq!(decoded, req);
    assert_eq!(
        decoded.payload.bytes().as_ptr(),
        frame[HEADER_LEN..].as_ptr()
    );
    let single = encode_frame(ServiceId::Mgmtd, 1, &[]).unwrap();
    assert_eq!(MessagePacket::decode(single.into()).unwrap(), request(0));
}

#[test]
fn cached_snapshots_share_bytes_across_distinct_correlations() {
    let plain = Bytes::from(vec![42; 64 * 1024]);
    let cached = RawPayload::compressed(plain.clone()).unwrap();
    assert!(cached.is_compressed());
    assert_eq!(cached.as_bytes().as_ptr(), plain.as_ptr());
    let first = request(10).response(cached.clone());
    let second = request(11).response(cached);
    let (head1, bytes1) = first.encode_parts().unwrap();
    let (head2, bytes2) = second.encode_parts().unwrap();
    assert_ne!(head1, head2);
    assert!(bytes1.len() < plain.len());
    assert_eq!(bytes1.as_ptr(), bytes2.as_ptr());
    let frame = first.encode().unwrap();
    assert_eq!(&frame[..HEADER_LEN], &head1);
    assert_eq!(&frame[HEADER_LEN..], bytes1);
    let reply = MessagePacket::decode(frame).unwrap();
    assert_eq!(reply, first);
    assert_eq!(reply.payload.as_bytes(), &plain[..]);
    assert!(reply.header.is_response_to(&request(10).header));
    assert!(!reply.header.is_response_to(&request(11).header));

    let spliced = request(10).response(RawPayload::from(plain.clone()));
    assert_eq!(
        spliced.encode().unwrap(),
        request(10).response(plain).encode().unwrap()
    );
    assert!(!RawPayload::compressed("tiny").unwrap().is_compressed());
    assert!(
        !RawPayload::compressed(Bytes::new())
            .unwrap()
            .is_compressed()
    );
}

#[test]
fn a_payload_in_pieces_is_the_same_payload() {
    let plain: Bytes = (0..10_000_u32).map(|i| (i * 7 % 251) as u8).collect();
    for cuts in [
        vec![],
        vec![0, 0],
        vec![1, 9_999],
        vec![3_000, 3_004, 10_000],
    ] {
        let mut pieces = Vec::new();
        let mut start = 0;
        for &cut in cuts.iter().chain([&plain.len()]) {
            pieces.push(plain.slice(start..cut));
            start = cut;
        }
        let payload = RawPayload::from_pieces(pieces.clone());
        assert_eq!((payload.len(), payload.wire_len()), (10_000, 10_000));
        let whole = request(1).response(plain.clone());
        let split = request(1).response(payload.clone());
        assert_eq!(split.encode().unwrap(), whole.encode().unwrap());
        assert_eq!(split, whole);

        // Across the borders, and without copying within a piece.
        let mut input = PieceReader::new(&payload);
        assert_eq!(input.copy_to_bytes(3_001), plain[..3_001]);
        assert_eq!(input.get_u32(), (&plain[3_001..]).get_u32());
        input.advance(95);
        let rest = input.copy_to_bytes(5_000);
        assert_eq!(rest.as_ptr(), plain[3_100..].as_ptr());
        assert_eq!(input.remaining(), 1_900);
        assert!(input.copy_to_bytes(1_900) == plain[8_100..] && !input.has_remaining());

        // A known checksum gives the same one, and a wrong one is noticed.
        for (wrong, last) in [(0, pieces.last().unwrap()), (1, pieces.last().unwrap())] {
            let mut known = RawPayload::from_pieces(pieces.clone());
            known.know(last, crc32c(last) ^ wrong);
            known.know(&Bytes::copy_from_slice(last), 77);
            let frame = request(1).response(known).encode().unwrap();
            let expected = wrong == 0 || last.is_empty();
            assert_eq!(MessagePacket::decode(frame).is_ok(), expected);
        }
    }
    let empty = request(1).response(RawPayload::from_pieces(vec![Bytes::new()]));
    assert_eq!(empty, request(1).response(Bytes::new()));
    assert_eq!(PieceReader::new(&empty.payload).remaining(), 0);
}

#[test]
fn deadlines_and_structured_errors_survive_roundtrip() {
    let mut req = request(u64::MAX);
    assert!(!req.header.is_expired(u64::MAX));
    req.header.deadline_micros = u64::MAX;
    req.header.trace_id = 12;
    let error = ThreeFsError::new(StatusCode::NotFound, "missing routing version");
    let reply = MessagePacket::decode(req.error_response(&error).encode().unwrap()).unwrap();
    assert!(reply.header.is_response_to(&req.header));
    assert!(!reply.header.is_expired(u64::MAX - 1));
    assert!(reply.header.is_expired(u64::MAX));
    assert_eq!(reply.into_result().unwrap_err(), error);

    let long = ThreeFsError::new(StatusCode::Internal, "字".repeat(2000));
    let frame = req.error_response(&long).encode().unwrap();
    let diagnostic = MessagePacket::decode(frame)
        .unwrap()
        .into_result()
        .unwrap_err();
    assert_eq!(diagnostic.message(), "字".repeat(1365));
    let mut invalid = req.response(vec![0xff]);
    invalid.header.status = Some(StatusCode::Internal);
    assert!(invalid.encode().is_err());
    req.header.status = Some(StatusCode::TimedOut);
    assert!(req.encode().is_err());
}

#[test]
fn every_truncation_bit_flip_or_extra_byte_is_rejected() {
    for payload in [
        RawPayload::from("sample"),
        RawPayload::compressed(vec![7; 2000]).unwrap(),
    ] {
        let frame = request(1).response(payload).encode().unwrap();
        for end in 0..frame.len() {
            assert!(
                MessagePacket::decode(frame.slice(..end)).is_err(),
                "end={end}"
            );
        }
        for bit in 0..frame.len() * 8 {
            let mut changed = frame.to_vec();
            changed[bit / 8] ^= 1 << (bit % 8);
            assert!(MessagePacket::decode(changed.into()).is_err(), "bit={bit}");
        }
        let mut extra = frame.to_vec();
        extra.push(0);
        assert!(MessagePacket::decode(extra.into()).is_err());
    }
}

// Recompute both CRCs so mutations reach the decoders behind the integrity check.
fn reseal(mut frame: Vec<u8>) -> Bytes {
    let wire_crc = crc32c(&frame[64..]);
    frame[56..60].copy_from_slice(&wire_crc.to_be_bytes());
    let header_crc = crc32c(&frame[..60]);
    frame[60..64].copy_from_slice(&header_crc.to_be_bytes());
    frame.into()
}

#[test]
fn checksummed_malformed_headers_and_compression_are_rejected() {
    let base = request(1).encode().unwrap();
    for (offset, byte) in [
        (0, 0xff),
        (4, 0),
        (8, 0),
        (9, 1),
        (11, 4),
        (13, 6),
        (17, 1),
        (17, 0xff),
        (18, 1),
        (19, 0),
        (52, 0xff),
        (55, 1),
    ] {
        let mut frame = base.to_vec();
        frame[offset] = byte;
        assert!(
            MessagePacket::decode(reseal(frame)).is_err(),
            "offset={offset}"
        );
    }
    let mut bad_error = request(1).response(vec![0xff]).encode().unwrap().to_vec();
    bad_error[17] = 1;
    assert!(MessagePacket::decode(reseal(bad_error)).is_err());

    let compressed = request(0)
        .response(RawPayload::compressed(vec![7; 2048]).unwrap())
        .encode()
        .unwrap();
    for decoded_len in [0, 2047, 2049, MAX_PAYLOAD_LEN as u32, u32::MAX] {
        let mut frame = compressed.to_vec();
        frame[52..56].copy_from_slice(&decoded_len.to_be_bytes());
        assert!(
            MessagePacket::decode(reseal(frame)).is_err(),
            "len={decoded_len}"
        );
    }
    let mut invalid_block = compressed.to_vec();
    invalid_block[HEADER_LEN..].fill(0xff);
    assert!(MessagePacket::decode(reseal(invalid_block)).is_err());
}

/// Packets move between tasks by value. Eight bytes more cost 2% of the
/// instructions of a small call.
#[test]
fn headers_stay_small() {
    assert_eq!(size_of::<MessageHeader>(), 40);
}

#[test]
fn needed_protocol_and_unknown_status_survive() {
    let mut call = request(1);
    call.header.needs = 200;
    let read = MessagePacket::decode(call.encode().unwrap()).unwrap();
    assert_eq!(read.header.needs, 200);
    assert!(read.header.check_peer(200).is_ok());
    let error = read.header.check_peer(199).unwrap_err();
    assert_eq!(error.code(), StatusCode::Unimplemented);

    let error = ThreeFsError::new(StatusCode::NotFound, "why");
    let mut frame = call.error_response(&error).encode().unwrap().to_vec();
    frame[16..18].copy_from_slice(&999_u16.to_be_bytes());
    let reply = MessagePacket::decode(reseal(frame)).unwrap();
    let error = reply.into_result().unwrap_err();
    assert_eq!(
        (error.code(), error.message()),
        (StatusCode::Internal, "why")
    );
}

#[test]
fn wire_and_decoded_size_limits() {
    let bytes = Bytes::from(vec![0; MAX_PAYLOAD_LEN + 1]);
    assert!(RawPayload::compressed(bytes.clone()).is_err());
    assert!(request(0).response(bytes.clone()).encode().is_err());
    let largest = request(0).response(bytes.slice(..MAX_PAYLOAD_LEN));
    let frame = largest.encode().unwrap();
    assert_eq!(frame.len(), MAX_FRAME_LEN);
    assert_eq!(MessagePacket::decode(frame).unwrap(), largest);
    assert!(MessagePacket::decode(Bytes::from(vec![0; MAX_FRAME_LEN + 1])).is_err());
}

#[test]
fn seeded_roundtrips_and_structure_aware_fuzz() {
    let mut seed = 0x3f5a_1cde_1234_5678_u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for i in 0..4096 {
        let len = (next() % 512) as usize;
        let mut data: Vec<u8> = (0..len).map(|_| next() as u8).collect();
        if i % 3 == 0 {
            data[len / 3..].fill(next() as u8);
        }
        let payload = RawPayload::compressed(data).unwrap();
        let service = ServiceId::try_from(1 + i % 5).unwrap();
        let mut packet = MessagePacket::request(service, next() as u16, next(), payload);
        packet.header.is_response = i % 2 == 0;
        packet.header.deadline_micros = next();
        packet.header.trace_id = next();
        packet.header.trace_micros = next();
        let frame = packet.encode().unwrap();
        assert_eq!(MessagePacket::decode(frame.clone()).unwrap(), packet);

        // Force the LZ4 path with arbitrary input. Any accepted block must
        // roundtrip, even if its encoding differs from our encoder's choice.
        let mut mutated = frame.to_vec();
        mutated[11] |= 2;
        let claim = (mutated.len() - HEADER_LEN) as u32 + 1 + (next() % 1024) as u32;
        mutated[52..56].copy_from_slice(&claim.to_be_bytes());
        for byte in &mut mutated[HEADER_LEN..] {
            *byte ^= next() as u8;
        }
        let fuzzed = reseal(mutated);
        if let Ok(decoded) = MessagePacket::decode(fuzzed.clone()) {
            assert_eq!(decoded.payload.as_bytes().len(), claim as usize);
            assert_eq!(decoded.encode().unwrap(), fuzzed);
        }
    }
}
