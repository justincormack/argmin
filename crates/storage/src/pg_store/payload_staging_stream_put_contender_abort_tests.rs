// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only ordinary stream aborts. Source-bound abandonment stays gated.
use super::*;
use crate::metadata_command::MetadataCommandEnvelope;
use crate::node_runtime::pg_store::TerminalReservationObservation;

pub(in super::super::super) fn command(
    f: &Setup,
    owner: &StagingOwnerRecord,
) -> MetadataCommandEnvelope {
    let id = next(f).id();
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(id.pg_id().get())
        .unwrap();
    let raw = close::command(&pg, owner);
    MetadataCommandEnvelope::new(id, raw.payload().clone())
}

fn context(command: &MetadataCommandEnvelope) -> ContextualCommand {
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(context.terminal_slot_work(), TerminalSlotWork::StreamAbort);
    context
}

fn stage(f: &Setup, waiting: &StagingOwnerRecord, part: bool, count: usize) -> StagingOwnerRecord {
    let mut owner = if part {
        part_publication::seed_upload(f, waiting)
    } else {
        fresh_capture::template(StagingTarget::StreamPut)
    };
    owner.subject.id.attempt = crate::tests::stream_session_id("abort-contender");
    let owner = object_publication::stage(f, owner, count);
    assert_ne!(owner.subject.id.attempt, waiting.subject.id.attempt);
    assert_ne!(
        owner.subject.payload_generation,
        waiting.subject.payload_generation
    );
    owner
}

// UploadPart abort carries no command proof. Seed an independent, unrelated
// operation's proof plus the waiting PUT proof as non-release canaries instead.
fn seed(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
) -> crate::BucketWriteReservationProof {
    let MetadataCommandPayload::AbortStreamUpload(abort) = command.payload() else {
        unreachable!()
    };
    let proof = if let Some(proof) = &abort.stream_create_bucket_write_reservation {
        proof.clone()
    } else {
        reservation::command(f, waiting, true)
            .payload()
            .primary_bucket_write_reservation_proof()
            .unwrap()
            .clone()
    };
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let waiting_proof = node
        .get_pg(waiting.subject.object_pg.get())
        .unwrap()
        .get_stream_upload(&waiting.subject.id.attempt)
        .unwrap()
        .bucket_write_reservation
        .unwrap();
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    terminal_release::seed_pg_reservations(&pg, &proof, Some(&waiting_proof));
    pg.refresh_metadata_command_state_digest().unwrap();
    proof
}

fn reservations(
    f: &Setup,
    proof: &crate::BucketWriteReservationProof,
) -> (u64, Vec<crate::BucketWriteReservationRecord>) {
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    (
        pg.conn.total_changes(),
        pg.durable_bucket_write_reservations(&proof.bucket).unwrap(),
    )
}

pub(in super::super::super) fn assert_closed(f: &Setup, owner: &StagingOwnerRecord) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, owner), close::expected_closed(owner));
        assert!(matches!(
            pg.get_stream_upload(&owner.subject.id.attempt),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(pg
            .list_stream_segments(&owner.subject.id.attempt)
            .unwrap()
            .is_empty());
        assert!(matches!(
            pg.get_object_generation_reservation(
                &owner.subject.bucket,
                &owner.subject.key,
                &owner.subject.id.attempt
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        if let StagingTarget::UploadPart {
            upload_id,
            upload_generation,
            ..
        } = &owner.subject.target
        {
            let upload = pg.get_multipart_upload(upload_id).unwrap();
            assert_eq!(upload.object_generation_id, *upload_generation);
            assert_eq!(upload.state, crate::UploadState::InProgress);
        }
        read.finish().unwrap();
    }
}

#[test]
fn staging_stream_put_contender_stream_abort_keeps_closed_owner_and_independent_waiting_session() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for part in [false, true] {
        for count in [0, 2] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_reinspection();
                let owner = stage(&f, &waiting_owner, part, count);
                let command = command(&f, &owner);
                let canary = seed(&f, &waiting_owner, &command);
                let original = reservations(&f, &canary);
                let context = context(&command);
                install(&f, &context);
                let captured = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let failure = if part {
                    captured.test_finish(section, |stage, point| {
                        assert_ne!(
                            stage, "release",
                            "UploadPart abort has no command proof to release"
                        );
                        if (stage, point) == ("retirement", "before-delete") {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "abort before retirement",
                            })
                        } else {
                            Ok(())
                        }
                    })
                } else {
                    captured.test_finish_losing_release_reply(section)
                }
                .err()
                .expect("injected terminal failure");
                assert_eq!(
                    failure.test_reservation(),
                    if part {
                        TerminalReservationObservation::NotRequired
                    } else {
                        TerminalReservationObservation::Unconfirmed
                    }
                );
                assert_closed(&f, &owner);
                let after_failure = reservations(&f, &canary);
                if part {
                    assert_eq!(after_failure, original);
                } else {
                    let proof = &canary;
                    let retained: Vec<_> = original
                        .1
                        .into_iter()
                        .filter(|r| !proof.matches_record(r))
                        .collect();
                    assert_eq!(retained.len(), 2);
                    assert_eq!(after_failure.1, retained);
                }
                let after = failure
                    .retry_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(reservations(&f, &canary), after_failure);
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
                assert_closed(&f, &owner);
            });
        }
    }
}

#[test]
fn staging_stream_put_contender_stream_abort_requires_unused_window_before_slot_retirement() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for part in [false, true] {
        for count in [0, 2] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            allocation::with_confirmed(&f, "installed", |section, window| {
                let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = window
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_reinspection();
                let owner = stage(&f, &waiting_owner, part, count);
                let command = command(&f, &owner);
                let canary = seed(&f, &waiting_owner, &command);
                let context = context(&command);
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
                    .expect("stop before retirement");
                let observation = if part {
                    TerminalReservationObservation::NotRequired
                } else {
                    TerminalReservationObservation::Released
                };
                assert_eq!(failure.test_reservation(), observation);
                assert_closed(&f, &owner);
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(command.id().pg_id().get())
                    .unwrap();
                assert_eq!(owner.windows.len(), count + 1);
                assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![owner.subject.id.attempt, count]).unwrap(), 1);
                drop(pg);
                let before = (observe(&f), reservations(&f, &canary));
                let failure = failure
                    .retry_embedded(section)
                    .err()
                    .expect("unused window must survive");
                assert_eq!(failure.test_reservation(), observation);
                drop(failure);
                assert_eq!((observe(&f), reservations(&f, &canary)), before);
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
}

#[test]
fn staging_stream_put_contender_own_abort_converges_but_cannot_revive_waiting_session() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let waiting = prepared!(window, section, &expected)
            .into_submission()
            .into_reinspection()
            .ok()
            .unwrap();
        let command = command(&f, &owner);
        let canary = seed(&f, &owner, &command);
        let original = reservations(&f, &canary).1;
        assert!(original.iter().any(|record| canary.matches_record(record)));
        let context = context(&command);
        install(&f, &context);
        let after = waiting
            .inspect_contender_embedded(section)
            .unwrap_or_else(|e| panic!("{}", e.error()))
            .finish_embedded(section)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_closed(&f, &owner);
        let retained: Vec<_> = original
            .into_iter()
            .filter(|record| !canary.matches_record(record))
            .collect();
        assert_eq!(retained.len(), 1);
        assert_eq!(reservations(&f, &canary).1, retained);
        let before = (observe(&f), reservations(&f, &canary));
        let failure = after
            .reinspect_embedded(section)
            .err()
            .expect("aborted waiting session cannot resume");
        let failure = failure
            .retry_embedded(section)
            .err()
            .expect("retry cannot revive aborted session");
        drop(failure);
        assert_eq!((observe(&f), reservations(&f, &canary)), before);
        assert_closed(&f, &owner);
    });
}
