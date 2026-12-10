// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Complete transfer-carrier composites. The base-install request and export
//! response are different operations, both containing a versioned checkpoint.
//! Old checkpoint bytes are evidence, not an authorization to read old formats.

use super::*;

const REQUEST_ID: u64 = 0x0102_0304_0506_0708;

fn current_checkpoint() -> MetadataCommandCheckpoint {
    let bytes = crate::tests::frozen_hex_fixture(include_str!(
        "../pg_store/testdata/checkpoint_v8_canonical_v10_pg_v11_sse_s3_v5.hex"
    ));
    let checkpoint = decode_metadata_command_checkpoint_payload(&bytes).unwrap();
    checkpoint.verify().unwrap();
    checkpoint
}

fn install_request() -> StorageRpcMetadataCommandTransferCheckpointBaseRequest {
    StorageRpcMetadataCommandTransferCheckpointBaseRequest {
        node_id: NodeId::new(7),
        cluster_epoch: ClusterEpoch::new(4).unwrap(),
        pg_id: PgId::new(1),
        checkpoint: current_checkpoint(),
    }
}

fn frozen_frame(
    input: &str,
    len: usize,
    sha256: [u8; 32],
    kind: StorageRpcMessageKind,
) -> (Vec<u8>, StorageRpcFrame) {
    // An outer-version or checksum rejection cannot satisfy the nested-format
    // regressions: the production frame reader must first accept these bytes.
    assert_eq!(STORAGE_RPC_FRAME_ENCODING_VERSION, 38);
    let bytes = crate::tests::frozen_hex_fixture(input);
    assert_eq!(bytes.len(), len);
    assert_eq!(checksum::sha256::digest(&bytes), sha256);
    let frame = decode_storage_rpc_frame(&bytes).expect("valid V38 outer frame");
    assert_eq!(frame.request_id, REQUEST_ID);
    assert_eq!(frame.kind, kind);
    (bytes, frame)
}

#[test]
fn checkpoint_transfer_v38_v7_install_request_rejects_exact_nested_version() {
    let (_, frame) = frozen_frame(
        include_str!("testdata/checkpoint_transfer_rpc_v38_checkpoint_v7_install_request_canonical_v9_pg_v10.hex"),
        7_884,
        [223, 113, 126, 23, 248, 29, 34, 80, 106, 251, 225, 31, 54, 74, 240, 81, 179, 35, 32, 29, 48, 144, 229, 121, 155, 49, 82, 93, 164, 136, 40, 248],
        StorageRpcMessageKind::MetadataCommandTransferCheckpointBaseInstall,
    );
    validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
    assert_eq!(
        &frame.payload[..16],
        &[7, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0]
    );
    let checkpoint = crate::tests::frozen_hex_fixture(include_str!(
        "../pg_store/testdata/checkpoint_v7_canonical_v9_pg_v10_sse_s3_v5.hex"
    ));
    assert_eq!(&frame.payload[16..], checkpoint);
    assert_eq!(
        decode_metadata_command_transfer_checkpoint_base_request(&frame.payload),
        Err(StorageRpcPayloadError::UnsupportedMetadataCheckpointEncodingVersion { actual: 7 }),
    );
}

#[test]
fn checkpoint_transfer_v38_v7_export_response_rejects_exact_nested_version() {
    let (_, frame) = frozen_frame(
        include_str!("testdata/checkpoint_transfer_rpc_v38_checkpoint_v7_export_response_canonical_v9_pg_v10.hex"),
        7_874,
        [180, 114, 71, 25, 251, 158, 100, 137, 164, 143, 15, 140, 188, 149, 175, 104, 130, 235, 107, 7, 210, 217, 11, 179, 143, 130, 78, 132, 204, 189, 145, 18],
        StorageRpcMessageKind::MetadataCommandCheckpointExport,
    );
    let payload = decode_storage_rpc_response_payload(&frame.payload)
        .unwrap()
        .unwrap();
    let checkpoint = crate::tests::frozen_hex_fixture(include_str!(
        "../pg_store/testdata/checkpoint_v7_canonical_v9_pg_v10_sse_s3_v5.hex"
    ));
    assert_eq!(payload, checkpoint);
    assert_eq!(
        decode_metadata_command_checkpoint_response(&payload),
        Err(StorageRpcPayloadError::UnsupportedMetadataCheckpointEncodingVersion { actual: 7 }),
    );
}

#[test]
fn checkpoint_transfer_v38_v8_install_request_matches_frozen_composite() {
    let (bytes, frame) = frozen_frame(
        include_str!("testdata/checkpoint_transfer_rpc_v38_checkpoint_v8_install_request_canonical_v10_pg_v11.hex"),
        9_707,
        [130, 33, 32, 124, 3, 52, 163, 147, 27, 77, 164, 151, 49, 231, 56, 27, 250, 205, 250, 110, 230, 35, 191, 160, 9, 176, 112, 132, 109, 96, 59, 4],
        StorageRpcMessageKind::MetadataCommandTransferCheckpointBaseInstall,
    );
    validate_storage_rpc_request_frame_payload_limit(&frame).unwrap();
    let expected = install_request();
    assert_eq!(
        decode_metadata_command_transfer_checkpoint_base_request(&frame.payload).unwrap(),
        expected,
    );
    let payload = encode_metadata_command_transfer_checkpoint_base_request(&expected).unwrap();
    assert_eq!(
        encode_storage_rpc_frame(
            REQUEST_ID,
            StorageRpcMessageKind::MetadataCommandTransferCheckpointBaseInstall,
            &payload
        )
        .unwrap(),
        bytes,
    );
}

#[test]
fn checkpoint_transfer_v38_v8_export_response_matches_frozen_composite() {
    let (bytes, frame) = frozen_frame(
        include_str!("testdata/checkpoint_transfer_rpc_v38_checkpoint_v8_export_response_canonical_v10_pg_v11.hex"),
        9_697,
        [224, 244, 102, 93, 163, 175, 152, 77, 57, 125, 78, 154, 74, 61, 93, 62, 114, 182, 44, 246, 190, 201, 59, 174, 124, 223, 168, 179, 6, 95, 173, 219],
        StorageRpcMessageKind::MetadataCommandCheckpointExport,
    );
    let payload = decode_storage_rpc_response_payload(&frame.payload)
        .unwrap()
        .unwrap();
    let expected = StorageRpcMetadataCommandCheckpointResponse {
        checkpoint: current_checkpoint(),
    };
    assert_eq!(
        decode_metadata_command_checkpoint_response(&payload).unwrap(),
        expected
    );
    let payload = encode_storage_rpc_success_response(
        &encode_metadata_command_checkpoint_response(&expected).unwrap(),
    );
    assert_eq!(
        encode_storage_rpc_frame(
            REQUEST_ID,
            StorageRpcMessageKind::MetadataCommandCheckpointExport,
            &payload
        )
        .unwrap(),
        bytes,
    );
}
