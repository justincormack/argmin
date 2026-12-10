// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0
use super::*;
fn specimen() -> Request {
    Request {
        node: NodeId::new(4),
        pg: PgId::new(3),
        epoch: ClusterEpoch::new(5).unwrap(),
        preparation: [0x11; 32],
        response: [0x22; 32],
    }
}
#[test]
fn complete_stream_introduction_install_frozen_exchange() {
    let request = specimen();
    let bytes = encode(request);
    assert_eq!(bytes, crate::tests::frozen_hex_fixture("5349495101000400000003000000050000000000000011111111111111111111111111111111111111111111111111111111111111112222222222222222222222222222222222222222222222222222222222222222"));
    assert_eq!(decode(&bytes).unwrap(), request);
    let reply = confirmation(request);
    assert_eq!(
        reply,
        crate::tests::frozen_hex_fixture(
            "534949430100ba6b6e310a7979eec8e1f48736d83bcf8e30bd34718874c067e00345cb75215a"
        )
    );
    require_confirmation(request, &reply).unwrap();
    let mut corpus = String::new();
    for (label, payload) in [
        ("request", bytes),
        ("reply", encode_storage_rpc_success_response(&reply)),
    ] {
        let kind = StorageRpcMessageKind::StagingStreamIntroductionInstall;
        assert_eq!(kind as u16, 198);
        let frame = encode_storage_rpc_frame(17, kind, &payload).unwrap();
        let decoded = read_storage_rpc_frame_from(&mut std::io::Cursor::new(&frame)).unwrap();
        assert_eq!(decoded.kind, kind);
        assert_eq!(decoded.request_id, 17);
        assert_eq!(decoded.payload, payload);
        use std::fmt::Write;
        writeln!(
            corpus,
            "{label} {}",
            frame.iter().map(|b| format!("{b:02x}")).collect::<String>()
        )
        .unwrap();
    }
    assert_eq!(
        corpus,
        include_str!("testdata/stream_introduction_install_rpc_v38_payload_v1.hex")
    );
}
#[test]
fn complete_stream_introduction_install_rejects_malformed_and_crossed_confirmations() {
    let request = specimen();
    let bytes = encode(request);
    let reply = confirmation(request);
    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end]).is_err());
    }
    for offset in [0, 4, 5] {
        let mut bad = bytes.clone();
        bad[offset] ^= 1;
        assert!(decode(&bad).is_err());
    }
    let mut bad = bytes.clone();
    bad[14..22].fill(0);
    assert!(decode(&bad).is_err());
    bad = bytes.clone();
    bad.push(0);
    assert!(decode(&bad).is_err());
    for end in 0..reply.len() {
        assert!(require_confirmation(request, &reply[..end]).is_err());
    }
    let mut bad = reply.clone();
    bad.push(0);
    assert!(require_confirmation(request, &bad).is_err());
    for field in 0..5 {
        let mut crossed = request;
        match field {
            0 => crossed.node = NodeId::new(9),
            1 => crossed.pg = PgId::new(9),
            2 => crossed.epoch = ClusterEpoch::new(9).unwrap(),
            3 => crossed.preparation[0] ^= 1,
            4 => crossed.response[0] ^= 1,
            _ => unreachable!(),
        }
        assert!(require_confirmation(crossed, &reply).is_err());
    }
    let mut frame = StorageRpcFrame {
        request_id: 17,
        kind: StorageRpcMessageKind::StagingStreamIntroductionInstall,
        payload: bytes,
    };
    validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
    frame.payload.push(0);
    assert!(matches!(
        validate_storage_rpc_request_frame_payload_limit(&frame),
        Err(StorageRpcFrameError::PayloadTooLarge { len: 87, limit: 86 })
    ));
}
