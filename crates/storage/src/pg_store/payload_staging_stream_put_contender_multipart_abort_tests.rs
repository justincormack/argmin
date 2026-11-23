// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only whole-MPU abort beside an independent waiting streamed PUT.
//! Command retirement does not authorize physical cleanup or owner removal.
use super::*;
use crate::metadata_command::{AbortMultipartUploadCommand, MetadataCommandEnvelope};
use crate::node_runtime::pg_store::TerminalReservationObservation;

fn payload(command: &MetadataCommandEnvelope) -> &AbortMultipartUploadCommand {
    let MetadataCommandPayload::AbortMultipartUpload(abort) = command.payload() else {
        unreachable!()
    };
    abort
}

fn prepare(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    count: usize,
    empty_upload: bool,
) -> (Vec<StagingOwnerRecord>, MetadataCommandEnvelope) {
    let (template, owners) = if empty_upload {
        (part_publication::seed_upload(f, waiting), Vec::new())
    } else {
        let owners = multipart_completion::stage_attempts(f, waiting, count);
        (owners[0].clone(), owners)
    };
    let id = next(f).id();
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(id.pg_id().get())
        .unwrap();
    let raw = abort::command(&pg, &template);
    let MetadataCommandPayload::AbortMultipartUpload(mut body) = raw.payload().clone() else {
        unreachable!()
    };
    body.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
    assert_eq!(body.cleanup.parts.len(), if empty_upload { 0 } else { 3 });
    assert_eq!(body.cleanup.streaming_segments.len(), count * 3);
    assert_eq!(
        body.cleanup.stream_uploads.len(),
        if empty_upload { 0 } else { 2 }
    );
    assert_eq!(body.cleanup.stream_upload_segments.len(), count);
    assert_eq!(
        body.cleanup.upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    (
        owners,
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::AbortMultipartUpload(body)),
    )
}

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::MultipartAbort
    );
    context
}

fn assert_aborted(f: &Setup, command: &MetadataCommandEnvelope, owners: &[StagingOwnerRecord]) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(command.id().pg_id().get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        abort::assert_aborted(&pg, command, owners);
        assert!(
            matches!(
                pg.get_object_version(
                    &payload(command).bucket,
                    &payload(command).key,
                    VersionId::Null
                ),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "whole-MPU abort is not an object publication"
        );
        read.finish().unwrap();
    }
}

#[test]
fn staging_stream_put_contender_multipart_abort_preserves_all_attempts_and_waiting_put() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (empty_upload, count) in [(true, 0), (false, 0), (false, 2)] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let (owners, command) = prepare(&f, &waiting_owner, count, empty_upload);
            let context = context(&command);
            reservation::seed(&f, &waiting_owner, &command);
            let proof = &payload(&command).bucket_write_reservation;
            let retained: Vec<_> = reservation::reservations(&f, &command)
                .1
                .into_iter()
                .filter(|r| !proof.matches_record(r))
                .collect();
            assert_eq!(retained.len(), 2);
            install(&f, &context);
            let failure = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .test_finish_losing_release_reply(section)
                .err()
                .expect("lost abort proof release reply");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Unconfirmed
            );
            assert_aborted(&f, &command, &owners);
            let released = reservation::reservations(&f, &command);
            assert_eq!(released.1, retained);
            let after = failure
                .retry_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(
                reservation::reservations(&f, &command),
                released,
                "release retry must not mutate bucket records"
            );
            assert_applied(&f, &context, &waiting_owner);
            let fresh = after
                .reinspect_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(fresh.existing_etag(), None);
            let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
            let input = input(fresh.test_snapshot(), &committed);
            let prepared = fresh
                .prepare_terminal_embedded(section, &input, &committed)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert!(object::payload(&prepared.test_command())
                .stale_payload
                .is_none());
            assert_aborted(&f, &command, &owners);
        });
    }
}

#[test]
fn staging_stream_put_contender_multipart_abort_retains_partial_apply_and_lost_retirement() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for loss in ["application", "retirement"] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let (owners, command) = prepare(&f, &waiting_owner, 2, false);
            let context = context(&command);
            reservation::seed(&f, &waiting_owner, &command);
            let original = reservation::reservations(&f, &command);
            install(&f, &context);
            let mut reached = false;
            let failure = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .test_finish(section, |stage, point| {
                    if (stage, point) == (loss, "after-commit") {
                        assert!(!reached);
                        reached = true;
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "multipart abort reply lost",
                        })
                    } else {
                        Ok(())
                    }
                })
                .err()
                .expect("lost reply");
            assert!(reached);
            let before_retry = reservation::reservations(&f, &command);
            if loss == "application" {
                assert_eq!(
                    before_retry, original,
                    "partial apply cannot release abort proof"
                );
                // Witness committed, primary and remaining replicas did not.
                for member in 0..5 {
                    let pg = f
                        .map
                        .node(NodeId::new(member))
                        .unwrap()
                        .test_node()
                        .get_pg(command.id().pg_id().get())
                        .unwrap();
                    let read = pg.command_build_snapshot().unwrap();
                    if member == 0 {
                        abort::assert_aborted(&pg, &command, &owners);
                    } else {
                        assert_eq!(
                            pg.get_multipart_upload(&payload(&command).upload_id)
                                .unwrap(),
                            payload(&command).cleanup.upload
                        );
                        for owner in &owners {
                            assert_eq!(append::load(&pg, owner), *owner);
                        }
                    }
                    assert_eq!(append::load(&pg, &waiting_owner), waiting_owner);
                    read.finish().unwrap();
                }
            } else {
                assert_eq!(
                    failure.test_reservation(),
                    TerminalReservationObservation::Released
                );
                assert_aborted(&f, &command, &owners);
            }
            let after = failure
                .retry_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            if loss == "retirement" {
                assert_eq!(reservation::reservations(&f, &command), before_retry);
            }
            assert_applied(&f, &context, &waiting_owner);
            assert_aborted(&f, &command, &owners);
            let fresh = after
                .reinspect_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(fresh.existing_etag(), None);
        });
    }
}

#[test]
fn staging_stream_put_contender_multipart_abort_rejects_damaged_retirement_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (owner_index, window_index) in [(0, 0), (0, 1), (3, 0), (3, 1), (4, 0), (5, 0)] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let (owners, command) = prepare(&f, &waiting_owner, 1, false);
            let context = context(&command);
            reservation::seed(&f, &waiting_owner, &command);
            install(&f, &context);
            let failure = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .test_finish(section, |stage, point| {
                    if (stage, point) == ("retirement", "before-delete") {
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "abort before retirement",
                        })
                    } else {
                        Ok(())
                    }
                })
                .err()
                .expect("stop after proof release");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Released
            );
            assert_aborted(&f, &command, &owners);
            let pg = f
                .map
                .node(NodeId::new(4))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            assert_eq!(pg.conn.execute(
                "DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2",
                rusqlite::params![owners[owner_index].subject.id.attempt, window_index],
            ).unwrap(), 1);
            drop(pg);
            let before = (observe(&f), reservation::reservations(&f, &command));
            let failure = failure
                .retry_embedded(section)
                .err()
                .expect("damaged retained owner");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Released
            );
            drop(failure);
            assert_eq!(
                (observe(&f), reservation::reservations(&f, &command)),
                before
            );
            let pg = f
                .map
                .node(NodeId::new(4))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            assert_eq!(
                pg.conn
                    .query_row(
                        "SELECT count(*) FROM metadata_command_pending_slot",
                        [],
                        |r| r.get::<_, u64>(0)
                    )
                    .unwrap(),
                1
            );
            let read = pg.command_build_snapshot().unwrap();
            assert_eq!(append::load(&pg, &waiting_owner), waiting_owner);
            read.finish().unwrap();
        });
    }
}
