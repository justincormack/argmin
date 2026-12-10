// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) fn assert_versioned_frame_pair(
    label: &str,
    v37: &str,
    v38: &str,
    kind: StorageRpcMessageKind,
    payload: &[u8],
) {
    let frozen = |fixture: &str| {
        let mut matches = fixture.lines().filter_map(|line| {
            let (name, hex) = line.split_once(' ')?;
            (name == label).then_some(hex)
        });
        let specimen = matches
            .next()
            .unwrap_or_else(|| panic!("missing frame for {label}"));
        assert!(matches.next().is_none(), "duplicate frame for {label}");
        crate::tests::frozen_hex_fixture(specimen)
    };
    let historical = frozen(v37);
    assert_eq!(
        encode_storage_rpc_frame_with_version_for_test(17, kind, payload, 37),
        historical,
        "V37 {label}: the nested payload changed"
    );
    assert_eq!(
        decode_storage_rpc_frame(&historical),
        Err(StorageRpcFrameError::UnsupportedVersion(37)),
        "V37 {label}"
    );
    assert_eq!(
        encode_storage_rpc_frame(17, kind, payload).unwrap(),
        frozen(v38),
        "V38 {label}"
    );
}

#[test]
fn storage_rpc_v38_rejects_every_frozen_v37_outer_frame() {
    // Excludes payload-only fixtures and the separately tested signed carrier.
    let corpus = [
        (include_str!("../pg_store/testdata/complete_log_range_rpc_v37_command_v14_context_v1.hex"), 1),
        (include_str!("testdata/abandoned_log_range_rpc_v37.hex"), 1),
        (include_str!("testdata/checkpoint_transfer_rpc_v37_checkpoint_v7_export_response_canonical_v9_pg_v10.hex"), 1),
        (include_str!("testdata/checkpoint_transfer_rpc_v37_checkpoint_v7_install_request_canonical_v9_pg_v10.hex"), 1),
        (include_str!("testdata/checkpoint_transfer_rpc_v37_checkpoint_v8_export_response_canonical_v10_pg_v11.hex"), 1),
        (include_str!("testdata/checkpoint_transfer_rpc_v37_checkpoint_v8_install_request_canonical_v10_pg_v11.hex"), 1),
        (include_str!("testdata/complete_abandonment_rpc_v37_payload_v1_command_v14_context_v1_request.hex"), 1),
        (include_str!("testdata/complete_abandonment_rpc_v37_payload_v1_command_v14_context_v1_response.hex"), 1),
        (include_str!("testdata/complete_application_rpc_v37_payload_v1_command_v14_context_v1_request.hex"), 1),
        (include_str!("testdata/complete_application_rpc_v37_payload_v1_command_v14_context_v1_state_v10_response.hex"), 1),
        (include_str!("testdata/complete_publication_rpc_v37_payload_v1_command_v14_context_v1_request.hex"), 1),
        (include_str!("testdata/complete_publication_rpc_v37_payload_v1_command_v14_context_v1_response.hex"), 1),
        (include_str!("testdata/complete_replica_abandonment_rpc_v37_payload_v1_command_v14_context_v1_request.hex"), 1),
        (include_str!("testdata/complete_replica_abandonment_rpc_v37_payload_v1_command_v14_context_v1_response.hex"), 1),
        (include_str!("testdata/complete_retirement_rpc_v37_payload_v1_command_v14_context_v1_request.hex"), 1),
        (include_str!("testdata/complete_retirement_rpc_v37_payload_v1_command_v14_context_v1_response.hex"), 1),
        (include_str!("testdata/direct_file_primary_rpc_v37_descriptor_v1_request.hex"), 1),
        (include_str!("testdata/direct_file_primary_rpc_v37_descriptor_v1_state_v10_response.hex"), 1),
        (include_str!("testdata/direct_introduction_rpc_v37_payload_v1_command_v14_context_v1_reply.hex"), 1),
        (include_str!("testdata/direct_introduction_rpc_v37_payload_v1_command_v14_context_v1_request.hex"), 1),
        (include_str!("testdata/peering_abandonment_inspection_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/peering_abandonment_restart_rpc_v37_v1.hex"), 7),
        (include_str!("testdata/peering_applied_cohort_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/peering_finalizer_preparation_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/peering_finalizer_release_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/peering_finalizer_retirement_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/peering_receipt_removal_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/peering_receipt_removal_rpc_v37_v2.hex"), 2),
        (include_str!("testdata/peering_receipt_removal_rpc_v37_v3.hex"), 2),
        (include_str!("testdata/peering_successor_handoff_rpc_v37_v1.hex"), 6),
        (include_str!("testdata/pending_staging_scavenger_rpc_v37_request.hex"), 1),
        (include_str!("testdata/pending_staging_scavenger_rpc_v37_response.hex"), 1),
        (include_str!("testdata/primary_window_rpc_v37_descriptor_v1_request.hex"), 1),
        (include_str!("testdata/primary_window_rpc_v37_descriptor_v1_state_v10_response.hex"), 1),
        (include_str!("testdata/reported_part_abort_inspection_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/retired_part_cleanup_inspection_rpc_v37_v1.hex"), 2),
        (include_str!("testdata/settled_witness_rpc_v37_payload_v1_request.hex"), 1),
        (include_str!("testdata/settled_witness_rpc_v37_payload_v1_state_v10_response.hex"), 1),
        (include_str!("testdata/staging_scavenger_rpc_v37_request.hex"), 1),
        (include_str!("testdata/staging_scavenger_rpc_v37_response.hex"), 1),
        (include_str!("testdata/stream_allocation_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"), 1),
        (include_str!("testdata/stream_allocation_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_response.hex"), 1),
        (include_str!("testdata/stream_file_primary_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex"), 1),
        (include_str!("testdata/stream_file_primary_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_response.hex"), 1),
        (include_str!("testdata/bucket_reservation_rpc_v37.hex"), 91),
        (include_str!("testdata/shard_ack_rpc_v37.hex"), 18),
        (include_str!("testdata/stream_creation_rpc_v37_command_v13_sse_s3_v5.hex"), 37),
        (include_str!("testdata/stream_introduction_contender_rpc_v37.hex"), 5),
        (include_str!("testdata/stream_introduction_decision_rpc_v37_payload_v1_command_v14_context_v1.hex"), 4),
        (include_str!("testdata/stream_introduction_install_rpc_v37_payload_v1.hex"), 2),
        (include_str!("testdata/stream_introduction_rpc_v37_payload_v1_command_v14_context_v1.hex"), 4),
    ];
    for (text, count) in corpus {
        let text = text
            .lines()
            .filter(|line| !line.starts_with('#'))
            .filter_map(|line| line.split_whitespace().last())
            .collect::<String>();
        let bytes = crate::tests::frozen_hex_fixture(&text);
        let mut remaining = bytes.as_slice();
        for _ in 0..count {
            let len_offset = 4 + STORAGE_RPC_FRAME_MAGIC.len() + 2 + 8 + 2;
            let payload_len =
                u32::from_le_bytes(remaining[len_offset..len_offset + 4].try_into().unwrap())
                    as usize;
            let (frame, rest) = remaining.split_at(len_offset + 4 + 8 + payload_len);
            assert_eq!(
                decode_storage_rpc_frame(frame),
                Err(StorageRpcFrameError::UnsupportedVersion(37))
            );
            assert!(matches!(
                read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(frame)),
                Err(StorageRpcStreamError::Frame(
                    StorageRpcFrameError::UnsupportedVersion(37)
                ))
            ));
            remaining = rest;
        }
        assert!(remaining.is_empty());
    }
}

#[test]
fn storage_rpc_v38_rejects_the_v37_inline_frames_and_headers() {
    let cases = include_str!("testdata/inline_rpc_v37_frames_and_headers.hex")
        .lines()
        .filter(|line| !line.starts_with('#'));
    assert_eq!(cases.clone().count(), 32);
    for line in cases {
        let bytes = crate::tests::frozen_hex_fixture(line);
        assert_eq!(
            decode_storage_rpc_frame(&bytes),
            Err(StorageRpcFrameError::UnsupportedVersion(37))
        );
        assert!(matches!(
            read_storage_rpc_request_frame_from(&mut std::io::Cursor::new(bytes)),
            Err(StorageRpcStreamError::Frame(
                StorageRpcFrameError::UnsupportedVersion(37)
            ))
        ));
    }
}
