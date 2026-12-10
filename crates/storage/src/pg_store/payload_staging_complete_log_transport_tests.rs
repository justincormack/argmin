// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate framed transport, not installed RPC/recovery admission. Real
//! complete application supplies the rows; decoded contexts must remain intact.

use super::super::abandonment::source::PartFinalizationSource;
use super::complete_log_range::{apply, index, ordinary};
use super::*;
use crate::clock::test_time_override_guard;
use crate::metadata_command::{
    abandoned_command_log_bytes, metadata_command_log_hash, MetadataCommandEnvelope,
    MetadataCommandPayload, ReserveObjectVersionCommand,
};
use crate::node_runtime::pg_store::command_log::{
    CompleteCommandLogEntryKind, CompleteLogRangeRequest,
};
use crate::storage_rpc::{self as rpc, complete_log_range as wire};

fn encode_untrusted(entries: Vec<wire::WireEntry<'_>>) -> Vec<u8> {
    entries
        .into_iter()
        .try_fold(wire::Encoder::new(), |encoder, entry| encoder.push(entry))
        .unwrap()
        .finish()
}

#[test]
fn staging_complete_log_transport_receiver_deadline_stops_row_validation() {
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::time::{Duration, Instant};

    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let (_dir, mut pg, context) = complete_application::setup(3);
    apply(&pg, &context);
    let id = context.id();
    let scope = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        id.log_index(),
        index(id.log_index().get() + 1),
        &topology,
    )
    .unwrap();
    let writes = pg.conn.total_changes();
    let reads = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&reads);
    let loads = Arc::new(AtomicUsize::new(0));
    let observed_loads = Arc::clone(&loads);
    let deadline = Instant::now() + Duration::from_millis(250);
    pg.conn
        .trace_v2(
            TraceEventCodes::SQLITE_TRACE_STMT,
            Some(move |event: TraceEvent<'_>| {
                let TraceEvent::Stmt(_, sql) = event else {
                    return;
                };
                if sql.contains("SELECT CASE WHEN typeof(command_bytes)") {
                    observed.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
                } else if sql.contains("SELECT command_checksum, command_bytes, abandoned") {
                    observed_loads.fetch_add(1, Ordering::Relaxed);
                }
            }),
        )
        .unwrap();
    let failure = scope.read_response_until(&pg, 0, deadline).unwrap_err();
    pg.conn
        .trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>)
        .unwrap();
    assert!(
        matches!(
            failure,
            crate::node_runtime::pg_store::command_log::CompleteLogReadError::Store(
                crate::StoreError::OperationDeadlineExceeded {
                    context: "complete retained command log read"
                }
            )
        ),
        "{failure:?}"
    );
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    assert_eq!(loads.load(Ordering::Relaxed), 0);
    assert!(pg.conn.is_autocommit());
    assert_eq!(pg.conn.total_changes(), writes);
    // Retry succeeds with the same live SQLite connection and range.
    let bytes = scope
        .read_response_until(&pg, 0, Instant::now() + Duration::from_secs(10))
        .unwrap();
    assert_eq!(scope.decode_page(&bytes).unwrap().len(), 1);
}

#[test]
fn staging_complete_log_transport_checks_parked_append_suffix_coverage_and_subject() {
    use crate::control_plane::{CanonicalStateDigest, MetadataCommandLogHash};

    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let subject = fixture(StagingTarget::StreamPut).subject;
    let (_dir, pg, origin) = complete_application::setup(3);
    let epoch = origin.id().cluster_epoch();
    let id = |position| MetadataCommandId::new(epoch, subject.object_pg, index(position));
    apply(&pg, &origin);
    let parked = pg.metadata_command_replica_state().unwrap();
    let first = parked.applied_log_index + 1;
    let last = first + 1;

    let keys: Vec<_> = (0..1000)
        .map(|n| ObjectKey::new(format!("other-suffix-key-{n}")).unwrap())
        .filter(|key| topology.object_pg_for(&subject.bucket, key) == subject.object_pg.get())
        .take(2)
        .collect();
    assert_eq!(keys.len(), 2);
    for (position, key) in (first..=last).zip(&keys) {
        assert_ne!(key, &subject.key);
        let command = MetadataCommandEnvelope::new(
            id(position),
            MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                subject.bucket.clone(),
                key.clone(),
                crate::VersionId::from_u64(17),
            )),
        );
        apply(
            &pg,
            &ContextualCommand::decode_field(command, &[1, 0, 0], &topology).unwrap(),
        );
    }
    let fresh = pg.metadata_command_replica_state().unwrap();
    let request = CompleteLogRangeRequest::new(
        subject.object_pg,
        epoch,
        index(first),
        index(last),
        &topology,
    )
    .unwrap();
    let bytes = request.read_response(&pg, 0).unwrap();
    let page = request.decode_page(&bytes).unwrap();
    let check = |key, parked, fresh| {
        page.require_unrelated_version_reservation_suffix(
            &topology,
            &subject.bucket,
            key,
            parked,
            fresh,
        )
    };
    check(&subject.key, parked, fresh).unwrap();
    for key in &keys {
        assert_eq!(
            check(key, parked, fresh).unwrap_err(),
            rpc::StorageRpcPayloadError::InvalidResponseEnvelope(
                "parked append suffix command family or subject"
            )
        );
    }
    for (parked_side, expected) in [
        (true, "parked append suffix continuity"),
        (false, "parked append suffix endpoint"),
    ] {
        let original = if parked_side { parked } else { fresh };
        for changed in [
            crate::metadata_command::MetadataCommandReplicaState {
                applied_log_hash: MetadataCommandLogHash::for_test(
                    original.applied_log_hash.value() ^ 1,
                ),
                ..original
            },
            crate::metadata_command::MetadataCommandReplicaState {
                state_digest: CanonicalStateDigest::for_test(original.state_digest.value() ^ 1),
                ..original
            },
        ] {
            let result = if parked_side {
                check(&subject.key, changed, fresh)
            } else {
                check(&subject.key, parked, changed)
            };
            assert_eq!(
                result.unwrap_err(),
                rpc::StorageRpcPayloadError::InvalidResponseEnvelope(expected)
            );
        }
    }
    let mut wire_entries = wire::decode(&bytes).unwrap();
    wire_entries[1].pre_state_digest = Some(CanonicalStateDigest::for_test(
        wire_entries[0].post_state_digest.unwrap().value() ^ 1,
    ));
    let broken_link = request
        .decode_page(&encode_untrusted(wire_entries))
        .unwrap();
    assert_eq!(
        broken_link
            .require_unrelated_version_reservation_suffix(
                &topology,
                &subject.bucket,
                &subject.key,
                parked,
                fresh,
            )
            .unwrap_err(),
        rpc::StorageRpcPayloadError::InvalidResponseEnvelope("parked append suffix continuity")
    );
    let sparse = request
        .decode_page(&request.encode_response(&page.entries()[1..]).unwrap())
        .unwrap();
    let short = CompleteLogRangeRequest::new(
        subject.object_pg,
        epoch,
        index(first),
        index(first),
        &topology,
    )
    .unwrap();
    let reduced = short
        .decode_page(&short.read_response(&pg, 0).unwrap())
        .unwrap();
    for incomplete in [sparse, reduced] {
        assert_eq!(
            incomplete
                .require_unrelated_version_reservation_suffix(
                    &topology,
                    &subject.bucket,
                    &subject.key,
                    parked,
                    fresh,
                )
                .unwrap_err(),
            rpc::StorageRpcPayloadError::InvalidResponseEnvelope(
                "parked append suffix scope or coverage"
            )
        );
    }

    let anchored = CompleteLogRangeRequest::new(
        subject.object_pg,
        epoch,
        origin.id().log_index(),
        index(last),
        &topology,
    )
    .unwrap();
    let anchored_bytes = anchored.read_response(&pg, 0).unwrap();
    let primary = anchored.decode_page(&anchored_bytes).unwrap();
    let digest = origin.encode_command().unwrap().command_sha256();
    let subject = (&subject.bucket, &subject.key);
    let check = |witness: &crate::node_runtime::pg_store::CompleteLogPage, digest| {
        primary.require_witnessed_parked_suffix(
            witness,
            &topology,
            subject,
            (parked, digest),
            fresh,
        )
    };
    check(&anchored.decode_page(&anchored_bytes).unwrap(), digest).unwrap();
    assert_eq!(
        check(&page, digest).unwrap_err(),
        rpc::StorageRpcPayloadError::InvalidResponseEnvelope(
            "parked append suffix witness scope or coverage"
        )
    );
    let mut rows = wire::decode(&anchored_bytes).unwrap();
    rows[1].post_state_digest = Some(CanonicalStateDigest::for_test(
        rows[1].post_state_digest.unwrap().value() ^ 1,
    ));
    let crossed = anchored.decode_page(&encode_untrusted(rows)).unwrap();
    assert_eq!(
        check(&crossed, digest).unwrap_err(),
        rpc::StorageRpcPayloadError::InvalidResponseEnvelope(
            "parked append suffix witness disagreement"
        )
    );
}

#[test]
fn staging_complete_log_transport_equal_crc_cannot_substitute_anchored_command() {
    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let dir = test_util::tempdir();
    let subject = fixture(multipart_target()).subject;
    let pg =
        crate::node_runtime::pg_store::PgStore::open(dir.path(), subject.object_pg.get()).unwrap();
    let owner = part::initialize(&pg, 2);
    let command = part::command(&pg, &owner);
    let crossed = abandonment::source_carrier::crossed_proof_with_equal_crc(&command, "etag");
    let command = ContextualCommand::decode_field(command, &[1, 0, 0], &topology).unwrap();
    let crossed = ContextualCommand::decode_field(crossed, &[1, 0, 0], &topology).unwrap();
    let original = command.encode_command().unwrap();
    let crossed = crossed.encode_command().unwrap();
    assert_eq!(original.checksum_crc64(), crossed.checksum_crc64());
    assert_ne!(original.command_sha256(), crossed.command_sha256());
    let id = original.id();
    complete_application::anchor(&pg, id);
    apply(&pg, &command);
    let parked = pg.metadata_command_replica_state().unwrap();
    let next = index(id.log_index().get() + 1);
    let unrelated = (0..1000)
        .map(|n| ObjectKey::new(format!("after-anchor-{n}")).unwrap())
        .find(|key| topology.object_pg_for(&subject.bucket, key) == id.pg_id().get())
        .unwrap();
    let suffix = MetadataCommandEnvelope::new(
        MetadataCommandId::new(id.cluster_epoch(), id.pg_id(), next),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            subject.bucket.clone(),
            unrelated,
            crate::VersionId::from_u64(17),
        )),
    );
    apply(
        &pg,
        &ContextualCommand::decode_field(suffix, &[1, 0, 0], &topology).unwrap(),
    );
    let fresh = pg.metadata_command_replica_state().unwrap();
    let request = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        id.log_index(),
        next,
        &topology,
    )
    .unwrap();
    let bytes = request.read_response(&pg, 0).unwrap();
    let exact = request.decode_page(&bytes).unwrap();
    let mut rows = wire::decode(&bytes).unwrap();
    rows[0].kind = wire::WireKind::Applied {
        checksum: crossed.checksum_crc64(),
        bytes: crossed.bytes(),
    };
    let substitute = request.decode_page(&encode_untrusted(rows)).unwrap();
    let check = |primary: &crate::node_runtime::pg_store::CompleteLogPage, witness, digest| {
        primary.require_witnessed_parked_suffix(
            witness,
            &topology,
            (&subject.bucket, &subject.key),
            (parked, digest),
            fresh,
        )
    };
    check(&exact, &exact, original.command_sha256()).unwrap();
    for (primary, witness, reason) in [
        (&substitute, &substitute, "parked append suffix anchor"),
        (
            &exact,
            &substitute,
            "parked append suffix witness disagreement",
        ),
    ] {
        assert_eq!(
            check(primary, witness, original.command_sha256()).unwrap_err(),
            rpc::StorageRpcPayloadError::InvalidResponseEnvelope(reason)
        );
    }
}

#[test]
fn staging_complete_log_transport_rejects_other_command_families_in_parked_suffix() {
    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let (_dir, pg, command) = complete_application::setup(3);
    let subject = fixture(StagingTarget::StreamPut).subject;
    let id = command.id();
    assert_eq!(subject.object_pg, id.pg_id());
    let unrelated_key = (0..1000)
        .map(|n| ObjectKey::new(format!("parked-suffix-{n}")).unwrap())
        .find(|key| topology.object_pg_for(&subject.bucket, key) == id.pg_id().get())
        .unwrap();
    let parked = pg.metadata_command_replica_state().unwrap();
    apply(&pg, &command);
    let fresh = pg.metadata_command_replica_state().unwrap();
    let request = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        id.log_index(),
        id.log_index(),
        &topology,
    )
    .unwrap();
    let page = request
        .decode_page(&request.read_response(&pg, 0).unwrap())
        .unwrap();
    assert_eq!(
        page.require_unrelated_version_reservation_suffix(
            &topology,
            &subject.bucket,
            &unrelated_key,
            parked,
            fresh,
        )
        .unwrap_err(),
        rpc::StorageRpcPayloadError::InvalidResponseEnvelope(
            "parked append suffix command family or subject"
        )
    );
}

#[test]
fn staging_complete_log_transport_preserves_all_contexts_and_exact_replay() {
    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    for case in 0..18 {
        let (_dir, pg, context) = complete_application::setup(case);
        apply(&pg, &context);
        let id = context.id();
        let request = CompleteLogRangeRequest::new(
            id.pg_id(),
            id.cluster_epoch(),
            id.log_index(),
            id.log_index(),
            &topology,
        )
        .unwrap();
        let entries = pg
            .retained_complete_metadata_command_log_entries(
                0,
                id.cluster_epoch(),
                id.log_index(),
                id.log_index(),
                &topology,
            )
            .unwrap();
        let payload = request.encode_response(&entries).unwrap();
        let frame = rpc::encode_storage_rpc_frame(
            17,
            rpc::StorageRpcMessageKind::MetadataCommandRetainedLogEntries,
            &rpc::encode_storage_rpc_success_response(&payload),
        )
        .unwrap();
        let frame = rpc::decode_storage_rpc_frame(&frame).unwrap();
        let body = rpc::decode_storage_rpc_response_payload(&frame.payload)
            .unwrap()
            .unwrap();
        let mut decoded = request.decode_response(&body).unwrap();
        assert_eq!(
            request.encode_response(&decoded).unwrap(),
            payload,
            "case {case}"
        );
        let CompleteCommandLogEntryKind::Applied(decoded) = decoded.pop().unwrap().into_kind()
        else {
            panic!("case {case}")
        };
        assert_eq!(
            decoded.encode_command().unwrap().bytes(),
            context.encode_command().unwrap().bytes()
        );
        let writes = pg.conn.total_changes();
        apply(&pg, &decoded);
        assert_eq!(
            pg.conn.total_changes(),
            writes,
            "replay mutated case {case}"
        );
        assert!(
            rpc::decode_metadata_command_log_entry_range_response(
                &body,
                &crate::node_runtime::MetadataCommandDecodeAuthority::new()
            )
            .is_err(),
            "live V13 decoder accepted complete V14"
        );
    }
}

#[test]
fn staging_complete_log_transport_rejects_resealed_crossed_commands_and_old_contexts() {
    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let (_dir, pg, context) = complete_application::setup(5);
    apply(&pg, &context);
    let id = context.id();
    let request = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        id.log_index(),
        id.log_index(),
        &topology,
    )
    .unwrap();
    let entries = pg
        .retained_complete_metadata_command_log_entries(
            0,
            id.cluster_epoch(),
            id.log_index(),
            id.log_index(),
            &topology,
        )
        .unwrap();
    let good = request.encode_response(&entries).unwrap();
    let writes = pg.conn.total_changes();
    for change in [
        "pg", "epoch", "index", "v13", "context", "crc", "hash", "pre", "post",
    ] {
        let mut bytes = context.encode_command().unwrap().bytes().to_vec();
        if change == "v13" {
            bytes = ordinary(id).command_bytes();
        } else if change == "context" {
            *bytes.last_mut().unwrap() = 42;
        } else if matches!(change, "pg" | "epoch" | "index") {
            let crossed_id = MetadataCommandId::new(
                if change == "epoch" {
                    ClusterEpoch::new(id.cluster_epoch().get() + 1).unwrap()
                } else {
                    id.cluster_epoch()
                },
                if change == "pg" {
                    PgId::new(id.pg_id().get() ^ 1)
                } else {
                    id.pg_id()
                },
                if change == "index" {
                    index(id.log_index().get() + 1)
                } else {
                    id.log_index()
                },
            );
            bytes = ContextualCommand::decode_field(ordinary(crossed_id), &[1, 0, 0], &topology)
                .unwrap()
                .encode_command()
                .unwrap()
                .bytes()
                .to_vec();
        }
        let mut row = wire::decode(&good).unwrap().pop().unwrap();
        let checksum = checksum::crc64::checksum(&bytes);
        row.log_hash = metadata_command_log_hash(
            id.cluster_epoch(),
            id.pg_id(),
            id.log_index(),
            row.previous_log_hash.value(),
            checksum,
        );
        row.kind = wire::WireKind::Applied {
            checksum: if change == "crc" {
                checksum ^ 1
            } else {
                checksum
            },
            bytes: &bytes,
        };
        if change == "hash" {
            row.log_hash = row.previous_log_hash;
        }
        if change == "pre" {
            row.pre_state_digest = None;
        }
        if change == "post" {
            row.post_state_digest = None;
        }
        assert!(
            request
                .decode_response(&encode_untrusted(vec![row]))
                .is_err(),
            "accepted {change}"
        );
        assert_eq!(pg.conn.total_changes(), writes);
    }
}

#[test]
fn staging_complete_log_transport_checks_order_range_tombstones_and_adjacent_links() {
    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let (_dir, pg, context) = complete_application::setup(5);
    apply(&pg, &context);
    let id = context.id();
    let first = index(id.log_index().get() - 2);
    let request = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        first,
        id.log_index(),
        &topology,
    )
    .unwrap();
    let entries = pg
        .retained_complete_metadata_command_log_entries(
            0,
            id.cluster_epoch(),
            first,
            id.log_index(),
            &topology,
        )
        .unwrap();
    let good = request.encode_response(&entries).unwrap();
    assert_eq!(request.decode_response(&good).unwrap().len(), 3);
    for change in [
        "order",
        "duplicate",
        "range",
        "tombstone_crc",
        "tombstone_sha",
        "link",
    ] {
        let mut rows = wire::decode(&good).unwrap();
        match change {
            "order" => rows.swap(0, 1),
            "duplicate" => rows[1] = wire::decode(&good).unwrap().remove(0),
            "range" => rows[0].log_index -= 1,
            "tombstone_crc" | "tombstone_sha" => {
                let wire::WireKind::Abandoned { checksum, sha256 } = &mut rows[0].kind else {
                    panic!()
                };
                if change == "tombstone_crc" {
                    *checksum ^= 1;
                } else {
                    sha256[0] ^= 1;
                }
            }
            "link" => {
                let wire::WireKind::Abandoned { checksum, sha256 } = rows[1].kind else {
                    panic!()
                };
                let row_id = MetadataCommandId::new(
                    id.cluster_epoch(),
                    id.pg_id(),
                    index(rows[1].log_index),
                );
                let checksum = checksum::crc64::checksum(&abandoned_command_log_bytes(
                    row_id, checksum, sha256,
                ));
                rows[1].previous_log_hash = rows[0].previous_log_hash;
                rows[1].log_hash = metadata_command_log_hash(
                    id.cluster_epoch(),
                    id.pg_id(),
                    row_id.log_index(),
                    rows[1].previous_log_hash.value(),
                    checksum,
                );
                let isolated = CompleteLogRangeRequest::new(
                    id.pg_id(),
                    id.cluster_epoch(),
                    row_id.log_index(),
                    row_id.log_index(),
                    &topology,
                )
                .unwrap();
                let body = encode_untrusted(vec![rows.remove(1)]);
                assert_eq!(isolated.decode_response(&body).unwrap().len(), 1);
                rows.insert(1, wire::decode(&body).unwrap().remove(0));
                // Validate while `body` still owns the borrowed record.
                assert!(request.decode_response(&encode_untrusted(rows)).is_err());
                continue;
            }
            _ => unreachable!(),
        }
        assert!(
            request.decode_response(&encode_untrusted(rows)).is_err(),
            "accepted {change}"
        );
    }
    let mut sparse = wire::decode(&good).unwrap();
    sparse.remove(1);
    assert_eq!(
        request
            .decode_response(&encode_untrusted(sparse))
            .unwrap()
            .len(),
        2
    );
    assert!(request
        .decode_response(&wire::Encoder::new().finish())
        .unwrap()
        .is_empty());
}

#[test]
fn staging_complete_log_transport_validates_scope_topology_and_truncated_framing() {
    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let (_dir, pg, context) = complete_application::setup(0);
    apply(&pg, &context);
    let id = context.id();
    let entries = pg
        .retained_complete_metadata_command_log_entries(
            0,
            id.cluster_epoch(),
            id.log_index(),
            id.log_index(),
            &topology,
        )
        .unwrap();
    let request = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        id.log_index(),
        id.log_index(),
        &topology,
    )
    .unwrap();
    let bytes = request.encode_response(&entries).unwrap();
    for end in 0..bytes.len() {
        assert!(
            request.decode_response(&bytes[..end]).is_err(),
            "accepted truncation {end}"
        );
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(request.decode_response(&trailing).is_err());
    let foreign = PgTopology::new(&(0..16).collect::<Vec<_>>()).unwrap();
    let crossed = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        id.log_index(),
        id.log_index(),
        &foreign,
    )
    .unwrap();
    assert!(crossed.decode_response(&bytes).is_err());
    assert!(crossed.encode_response(&entries).is_err());
    for (first, last) in [(2, 1), (1, 32), (u64::MAX, u64::MAX)] {
        assert!(CompleteLogRangeRequest::new(
            id.pg_id(),
            id.cluster_epoch(),
            index(first),
            index(last),
            &topology
        )
        .is_err());
    }
    assert!(CompleteLogRangeRequest::new(
        PgId::new(99),
        id.cluster_epoch(),
        index(1),
        index(1),
        &topology
    )
    .is_err());
}

#[test]
fn staging_complete_log_transport_v38_v14_context_v1_composite() {
    let _clock = test_time_override_guard(2_000);
    let topology = topology();
    let (_dir, pg, context) = complete_application::setup(5);
    apply(&pg, &context);
    let id = context.id();
    let first = index(id.log_index().get() - 1);
    let entries = pg
        .retained_complete_metadata_command_log_entries(
            0,
            id.cluster_epoch(),
            first,
            id.log_index(),
            &topology,
        )
        .unwrap();
    let request = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        first,
        id.log_index(),
        &topology,
    )
    .unwrap();
    let payload = request.encode_response(&entries).unwrap();
    let frame = rpc::encode_storage_rpc_frame(
        17,
        rpc::StorageRpcMessageKind::MetadataCommandRetainedLogEntries,
        &rpc::encode_storage_rpc_success_response(&payload),
    )
    .unwrap();
    assert_eq!(
        frame,
        crate::tests::frozen_hex_fixture(include_str!(
            "testdata/complete_log_range_rpc_v38_command_v14_context_v1.hex"
        ))
    );
    assert_eq!(
        request
            .encode_response(&request.decode_response(&payload).unwrap())
            .unwrap(),
        payload
    );
}

#[test]
fn staging_complete_log_transport_retains_maximal_source_above_current_item_cap() {
    use crate::metadata_command::{
        MetadataCommandEnvelope, MetadataCommandPayload, MAX_METADATA_COMMAND_BYTES,
    };
    use crate::node_runtime::pg_store::PgStore;
    let topology = topology();
    let dir = test_util::tempdir();
    let pg = PgStore::open(
        dir.path(),
        fixture(multipart_target()).subject.object_pg.get(),
    )
    .unwrap();
    let owner = part::initialize(&pg, 0);
    let source = part::command(&pg, &owner);
    let cleanup = abandonment::cleanup(&pg, &owner, &source);
    let MetadataCommandPayload::CommitStreamPart(mut payload) = source.payload().clone() else {
        panic!()
    };
    // Capacity-only canonical specimen, not an S3 publication/apply fixture.
    payload.part.etag.resize(
        payload.part.etag.len() + MAX_METADATA_COMMAND_BYTES - source.command_bytes().len(),
        0x41,
    );
    let source = MetadataCommandEnvelope::new(
        source.id(),
        MetadataCommandPayload::CommitStreamPart(payload),
    );
    let context = ContextualCommand::abandoned_part(
        PartFinalizationSource::capture_for_test(&source)
            .unwrap()
            .bind_cleanup(cleanup, &topology)
            .unwrap(),
        &topology,
    )
    .unwrap();
    let encoded = context.encode_command().unwrap();
    assert!(encoded.bytes().len() > MAX_METADATA_COMMAND_BYTES);
    let id = context.id();
    let row = wire::WireEntry {
        log_index: id.log_index().get(),
        previous_log_hash: crate::control_plane::MetadataCommandLogHash::for_test(0),
        log_hash: metadata_command_log_hash(
            id.cluster_epoch(),
            id.pg_id(),
            id.log_index(),
            0,
            encoded.checksum_crc64(),
        ),
        pre_state_digest: Some(crate::control_plane::CanonicalStateDigest::for_test(1)),
        post_state_digest: Some(crate::control_plane::CanonicalStateDigest::for_test(2)),
        kind: wire::WireKind::Applied {
            checksum: encoded.checksum_crc64(),
            bytes: encoded.bytes(),
        },
    };
    let body = encode_untrusted(vec![row]);
    let frame = rpc::encode_storage_rpc_frame(
        17,
        rpc::StorageRpcMessageKind::MetadataCommandRetainedLogEntries,
        &rpc::encode_storage_rpc_success_response(&body),
    )
    .unwrap();
    let frame = rpc::decode_storage_rpc_frame(&frame).unwrap();
    assert_eq!(
        rpc::decode_storage_rpc_response_payload(&frame.payload)
            .unwrap()
            .unwrap(),
        body
    );
    let request = CompleteLogRangeRequest::new(
        id.pg_id(),
        id.cluster_epoch(),
        id.log_index(),
        id.log_index(),
        &topology,
    )
    .unwrap();
    let decoded = request.decode_response(&body).unwrap();
    assert_eq!(request.encode_response(&decoded).unwrap(), body);
    let CompleteCommandLogEntryKind::Applied(received) =
        decoded.into_iter().next().unwrap().into_kind()
    else {
        panic!()
    };
    assert_eq!(received.encode_command().unwrap().bytes(), encoded.bytes());
    assert!(rpc::decode_metadata_command_log_entry_range_response(
        &body,
        &crate::node_runtime::MetadataCommandDecodeAuthority::new()
    )
    .is_err());
    pg.conn.execute_batch("ROLLBACK").unwrap();
}
