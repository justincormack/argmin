// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Receiver-only capture from exact durable primary evidence. The all-member
//! sender and wire dispatch are deliberately not claimed by this local harness.
use super::*;
use crate::metadata_command::{
    MetadataCommandEnvelope, MetadataCommandPayload, MetadataCommandReplicaState,
};

#[test]
fn staging_remote_part_preparation_complete_v14_source_v2_state_v10_composites() {
    use crate::storage_rpc::{
        complete_abandoned_part_prepare as wire, complete_applied, complete_settled_prefix,
        StorageRpcOperationDeadline,
    };
    let dir = test_util::tempdir();
    let pg = PgStore::open(
        dir.path(),
        fixture(multipart_target()).subject.object_pg.get(),
    )
    .unwrap();
    let owner = part::initialize(&pg, 2);
    let raw = part::command(&pg, &owner);
    let source = abandonment::source_context(&raw);
    let cleanup = ContextualCommand::abandoned_part(
        crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource::capture_for_test(&raw).unwrap()
            .bind_cleanup(abandonment::cleanup(&pg, &owner, &raw), &topology()).unwrap(), &topology()).unwrap();
    let encoded = source.encode_command().unwrap();
    let terminal = cleanup.encode_command().unwrap();
    let route = complete_settled_prefix::Request {
        node: NodeId::new(4),
        epoch: source.id().cluster_epoch(),
        pg: source.id().pg_id(),
        deadline: StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: 50_000,
        },
        topology: complete_settled_prefix::topology_digest(&topology()),
    };
    let request = wire::encode_request(wire::Request {
        route,
        source_index: source.id().log_index(),
        source_checksum: encoded.checksum_crc64(),
        source: encoded.bytes(),
    })
    .unwrap();
    let prefix = MetadataCommandReplicaState {
        cluster_epoch: route.epoch,
        applied_log_index: source.id().log_index().get(),
        applied_log_hash: crate::control_plane::MetadataCommandLogHash::for_test(0x1234),
        state_digest: crate::control_plane::CanonicalStateDigest::for_test(0x5678),
    };
    let response = wire::encode_response(
        &request,
        prefix,
        complete_applied::BorrowedRequest {
            node_id: route.node,
            epoch: route.epoch,
            pg_id: route.pg,
            checksum: terminal.checksum_crc64(),
            command: terminal.bytes(),
        },
        StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: 40_000,
        },
    )
    .unwrap();
    let frozen_request = crate::tests::frozen_hex_fixture(include_str!(
        "../storage_rpc/testdata/abandoned_part_prepare_v1_command_v14_source_v2_state_v10_request.hex"));
    let frozen_response = crate::tests::frozen_hex_fixture(include_str!(
        "../storage_rpc/testdata/abandoned_part_prepare_v1_command_v14_source_v2_state_v10_response.hex"));
    assert_eq!(request.bytes(), frozen_request);
    assert_eq!(response, frozen_response);
    // Decode immutable bytes independently, including both complete contexts.
    let decoded = wire::decode_request(&frozen_request).unwrap();
    let source_context =
        ContextualCommand::decode_command(decoded.source, decoded.source_checksum, &topology())
            .unwrap();
    assert_eq!(source_context.id(), source.id());
    let bound = wire::encode_request(decoded).unwrap();
    let decoded = bound.decode_response(&frozen_response).unwrap();
    assert_eq!(decoded.prefix, prefix);
    let cleanup_context = ContextualCommand::decode_command(
        decoded.command.command,
        decoded.command.checksum,
        &topology(),
    )
    .unwrap();
    assert_eq!(
        cleanup_context.encode_command().unwrap().bytes(),
        terminal.bytes()
    );
    assert_eq!(
        cleanup_context.id().log_index().get(),
        decoded.prefix.applied_log_index + 1
    );
    pg.conn.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn staging_remote_part_preparation_receiver_binds_admission_source_cutoffs_without_mutation() {
    for count in [0, 2] {
        for case in [
            "healthy",
            "admission",
            "crossed",
            "expiry",
            "slot",
            "scope",
            "routes",
            "tombstone",
            "started",
            "later-tip",
            "tip-hash",
            "parked-reconnect",
            "parked-expiry",
        ] {
            let dir = test_util::tempdir();
            let (map, handle, source, cleanup, raw) =
                abandonment_preparation::setup_with_seed(&dir, count, part::command);
            let mut payload = raw.payload().clone();
            let MetadataCommandPayload::CommitStreamPart(ref mut part) = payload else {
                unreachable!()
            };
            part.part.etag.extend_from_slice(b"-crossed");
            let crossed =
                abandonment::source_context(&MetadataCommandEnvelope::new(source.id(), payload));
            let f =
                fanout_mixed::Mixed::from_fixture(map, handle, source, 2, [(4, false), (0, false)]);
            let server = &f.remote(NodeId::new(4)).unwrap().server;
            let node = f.node(NodeId::new(4));
            let before = {
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                pg.test_record_complete_command_abandoned(4, &f.context.encode_command().unwrap())
                    .unwrap();
                let damage = match case {
                    "slot" => Some("DELETE FROM metadata_command_pending_slot"),
                    "scope" => Some("UPDATE metadata_command_pending_slot SET scope_bucket = NULL"),
                    "routes" => Some("DELETE FROM metadata_command_pending_route_dependencies"),
                    "tombstone" => Some("DELETE FROM metadata_command_log"),
                    "started" => {
                        Some("UPDATE metadata_command_pending_slot SET publication_started = 1")
                    }
                    _ => None,
                };
                if let Some(sql) = damage {
                    pg.conn.execute_batch(sql).unwrap();
                }
                if matches!(case, "later-tip" | "tip-hash") {
                    abandonment_preparation::damage_source_tip(&pg, f.context.id(), case);
                }
                (snapshot(&pg), pg.conn.total_changes())
            };
            let source_bytes = f.context.encode_command().unwrap();
            let cleanup_bytes = cleanup.encode_command().unwrap();
            let crossed_bytes = crossed.encode_command().unwrap();
            server.test_abandoned_part_receiver(
                (
                    f.context.id(),
                    source_bytes.checksum_crc64(),
                    source_bytes.bytes(),
                ),
                (
                    cleanup.id(),
                    cleanup_bytes.checksum_crc64(),
                    cleanup_bytes.bytes(),
                ),
                (
                    crossed.id(),
                    crossed_bytes.checksum_crc64(),
                    crossed_bytes.bytes(),
                ),
                case,
            );
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            assert_eq!(
                (snapshot(&pg), pg.conn.total_changes()),
                before,
                "{count}/{case}"
            );
        }
    }
}
