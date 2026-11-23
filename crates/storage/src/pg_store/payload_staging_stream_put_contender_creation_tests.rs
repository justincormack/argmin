// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only UploadPart creation while an independent streamed PUT waits.
use super::*;
use crate::metadata_command::MetadataCommandEnvelope;
use crate::node_runtime::pg_store::TerminalReservationObservation;

fn prepare(
    f: &Setup,
    waiting: &StagingOwnerRecord,
) -> (
    StagingOwnerRecord,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    let mut owner = part_publication::seed_upload(f, waiting);
    owner.subject.id.attempt = crate::tests::stream_session_id("part-creation");
    let (command, context) = object_publication::prepare_introduction(f, &mut owner);
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::UploadPartCreation
    );
    assert_ne!(
        owner.subject.payload_generation,
        waiting.subject.payload_generation
    );
    reservation::seed(f, waiting, &command);
    install(f, &context);
    (owner, command, context)
}

fn assert_created(
    f: &Setup,
    template: &StagingOwnerRecord,
    command: &MetadataCommandEnvelope,
) -> StagingOwnerRecord {
    let owner = object_publication::load(f, template);
    let MetadataCommandPayload::CreateStreamUpload(create) = command.payload() else {
        unreachable!()
    };
    assert_eq!(owner.subject, template.subject);
    assert_eq!(owner.lifecycle, StagingLifecycle::Active);
    assert_eq!(owner.windows.len(), 1);
    assert!(owner.references.is_empty());
    assert_eq!(
        owner.resources.creation,
        ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
            &create.bucket_write_reservation,
            PgId::new(topology().bucket_pg_for(&owner.subject.bucket))
        ))
    );
    assert!(matches!(
        owner.resources.generation,
        ResourceResponsibility::Live(_)
    ));
    assert_eq!(
        owner.resources.finalization,
        ResourceResponsibility::NoResource
    );
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(owner.subject.object_pg.get())
            .unwrap();
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, &owner), owner);
        let session = pg.get_stream_upload(&owner.subject.id.attempt).unwrap();
        assert_eq!(
            crate::StreamUploadCommandRecord::from(&session),
            create.session
        );
        assert_eq!(session.state, crate::StreamUploadState::InProgress);
        assert!(session.bucket_write_reservation.is_none());
        assert_eq!(session.next_segment_vid, create.initial_next_segment_vid);
        assert_eq!(session.cleanup_after, create.cleanup_after);
        assert_eq!(
            pg.get_object_generation_reservation(
                &owner.subject.bucket,
                &owner.subject.key,
                &owner.subject.id.attempt
            )
            .unwrap(),
            owner.subject.payload_generation
        );
        read.finish().unwrap();
    }
    owner
}

#[test]
fn staging_stream_put_contender_part_creation_retains_both_sessions_through_partial_and_uncertain_release(
) {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for fault in ["partial", "lost-release", "retirement"] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let (owner, command, context) = prepare(&f, &waiting_owner);
            let original = reservation::reservations(&f, &command);
            let proof = command
                .payload()
                .primary_bucket_write_reservation_proof()
                .unwrap();
            let retained: Vec<_> = original
                .1
                .iter()
                .filter(|r| !proof.matches_record(r))
                .cloned()
                .collect();
            assert_eq!(original.1.len(), 3);
            assert_eq!(retained.len(), 2);
            let captured = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut applied = 0;
            let result = if fault == "lost-release" {
                captured.test_finish_losing_release_reply(section)
            } else {
                captured.test_finish(section, |stage, point| {
                    if (stage, point) == ("application", "before-commit") {
                        applied += 1;
                        if fault == "partial" && applied == 2 {
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "part creation partial apply",
                            });
                        }
                    }
                    if fault == "retirement" && (stage, point) == ("retirement", "before-delete") {
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "part creation before retirement",
                        });
                    }
                    Ok(())
                })
            };
            let failure = result.err().expect("injected creation handoff failure");
            if fault == "partial" {
                assert_eq!(applied, 2);
                assert_eq!(reservation::reservations(&f, &command), original);
                let applied_members = (0..5)
                    .filter(|member| {
                        let pg = f
                            .map
                            .node(NodeId::new(*member))
                            .unwrap()
                            .test_node()
                            .get_pg(context.id().pg_id().get())
                            .unwrap();
                        pg.metadata_command_replica_state()
                            .unwrap()
                            .applied_log_index
                            == context.id().log_index().get()
                    })
                    .count();
                assert_eq!(
                    applied_members, 1,
                    "only witness applied; no proof release yet"
                );
            } else {
                assert_created(&f, &owner, &command);
                assert_eq!(
                    failure.test_reservation(),
                    if fault == "lost-release" {
                        TerminalReservationObservation::Unconfirmed
                    } else {
                        TerminalReservationObservation::Released
                    }
                );
            }
            let before_retry = reservation::reservations(&f, &command).0;
            let after = failure
                .retry_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let reservations = reservation::reservations(&f, &command);
            assert_eq!(reservations.1, retained);
            if fault != "partial" {
                assert_eq!(reservations.0, before_retry, "release is not duplicated");
            }
            assert_created(&f, &owner, &command);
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
            assert_created(&f, &owner, &command);
        });
    }
}

#[test]
fn staging_stream_put_contender_part_creation_retirement_requires_exact_cleanup_custody_after_release(
) {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["owner", "window", "creation-proof"] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (waiting_owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_reinspection();
            let (owner, command, _) = prepare(&f, &waiting_owner);
            let failure = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .test_finish(section, |stage, point| {
                    if (stage, point) == ("retirement", "before-delete") {
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "part creation before retirement",
                        })
                    } else {
                        Ok(())
                    }
                })
                .err()
                .expect("stopped after creation release");
            assert_eq!(
                failure.test_reservation(),
                TerminalReservationObservation::Released
            );
            assert_created(&f, &owner, &command);
            let pg = f
                .map
                .node(NodeId::new(4))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            let sql = match damage {
                "owner" => "DELETE FROM payload_staging_owners WHERE attempt = ?1",
                "window" => "DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0",
                "creation-proof" => "UPDATE payload_staging_resources SET owner_token = 'crossed' WHERE attempt = ?1 AND role = 0",
                _ => unreachable!(),
            };
            assert_eq!(
                pg.conn
                    .execute(sql, [owner.subject.id.attempt.as_str()])
                    .unwrap(),
                1
            );
            drop(pg);
            let before = (observe(&f), reservation::reservations(&f, &command));
            let failure = failure
                .retry_embedded(section)
                .err()
                .expect("damaged creation custody");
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
