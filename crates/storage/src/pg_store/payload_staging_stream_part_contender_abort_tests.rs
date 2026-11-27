// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only stream aborts; no physical deletion or payload-readback claim.
use super::*;
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Put,
    IndependentUpload,
    SameUpload,
    WaitingSession,
}

fn stage(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    target: Target,
    count: usize,
) -> StagingOwnerRecord {
    if target == Target::WaitingSession {
        assert_eq!(count, 1);
        return waiting.clone();
    }
    let mut template = if target == Target::IndependentUpload {
        stream_put_terminal::completion_contender_template(f, waiting)
    } else {
        waiting.clone()
    };
    if target == Target::Put {
        template.subject.target = StagingTarget::StreamPut;
    }
    template.subject.id.attempt = crate::tests::stream_session_id("aborted-attempt");
    let owner = stream_put_terminal::stage_object_contender(f, template, count);
    assert_ne!(owner.subject.id.attempt, waiting.subject.id.attempt);
    assert_ne!(
        owner.subject.payload_generation,
        waiting.subject.payload_generation
    );
    if let StagingTarget::UploadPart { upload_id, .. } = &owner.subject.target {
        let StagingTarget::UploadPart {
            upload_id: waiting_upload,
            ..
        } = &waiting.subject.target
        else {
            unreachable!()
        };
        assert_eq!(upload_id == waiting_upload, target == Target::SameUpload);
    }
    owner
}

fn install(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    owner: &StagingOwnerRecord,
) -> ContextualCommand {
    let command = stream_put_terminal::stream_abort_contender_command(f, owner);
    let MetadataCommandPayload::AbortStreamUpload(abort) = command.payload() else {
        unreachable!()
    };
    assert_eq!(
        abort.stream_create_bucket_write_reservation.is_some(),
        owner.subject.target == StagingTarget::StreamPut
    );
    if let Some(proof) = &abort.stream_create_bucket_write_reservation {
        reservation::seed_proof(f, waiting, proof);
    }
    let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
    assert_eq!(context.terminal_slot_work(), TerminalSlotWork::StreamAbort);
    complete_node_startup::install(
        &f.map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(waiting.subject.object_pg.get())
            .unwrap(),
        &context,
    );
    context
}

fn cases() -> [(Target, usize); 7] {
    [
        (Target::Put, 0),
        (Target::Put, 2),
        (Target::IndependentUpload, 0),
        (Target::IndependentUpload, 2),
        (Target::SameUpload, 0),
        (Target::SameUpload, 2),
        (Target::WaitingSession, 1),
    ]
}

#[test]
fn staging_stream_part_contender_stream_abort_retains_cleanup_and_releases_only_put_creation() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (target, count) in cases() {
        let (f, owner) = setup();
        let baseline = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let bounds = terminal.test_binding_state();
                let original = terminal.test_command();
                let proof = part::payload(&original).bucket_write_reservation.clone();
                let waiting_owners = drain::retained(&f, &owner);
                let waiting_reservations = reservations(&f, &owner);
                assert!(waiting_reservations.iter().any(|r| proof.matches_record(r)));
                let aborted = stage(&f, &waiting_owners[0], target, count);
                let context = install(&f, &owner, &aborted);
                let bucket_before = reservation::bucket_changes(&f, &owner);
                let captured = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let failure = if target == Target::Put {
                    captured.test_finish_losing_release_reply(&section)
                } else {
                    captured.test_finish(&section, |stage, point| {
                        assert_ne!(stage, "release", "UploadPart abort has no command proof");
                        if (stage, point) == ("retirement", "before-delete") {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "abort custody boundary",
                            })
                        } else {
                            Ok(())
                        }
                    })
                }
                .err()
                .expect("injected terminal failure");
                assert_eq!(
                    failure.test_reservation(),
                    if target == Target::Put {
                        Reservation::Unconfirmed
                    } else {
                        Reservation::NotRequired
                    }
                );
                assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                stream_put_terminal::assert_stream_abort_contender(&f, &aborted);
                assert_eq!(reservations(&f, &owner), waiting_reservations);
                let changes = reservation::bucket_changes(&f, &owner);
                if target != Target::Put {
                    assert_eq!(changes, bucket_before);
                }
                let after = failure
                    .retry_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(reservation::bucket_changes(&f, &owner), changes);
                drain::assert_applied(&f, &context);
                let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                if target == Target::WaitingSession {
                    let failed = after
                        .reinspect_embedded(&section)
                        .err()
                        .expect("aborted session cannot reopen");
                    assert!(
                        failed
                            .error()
                            .to_string()
                            .contains("confirmation owner/frontier differs"),
                        "{}",
                        failed.error()
                    );
                    let failed = failed
                        .retry_embedded(&section)
                        .err()
                        .expect("no stale-session revival");
                    assert!(
                        failed
                            .error()
                            .to_string()
                            .contains("confirmation owner/frontier differs"),
                        "{}",
                        failed.error()
                    );
                    drop(failed);
                } else {
                    let fresh = after
                        .reinspect_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let rebuilt = fresh
                        .prepare_terminal_embedded(&section, &input(&owner), None)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        part::payload(&rebuilt.test_command()),
                        part::payload(&original)
                    );
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        context.id().log_index().get() + 1
                    );
                    assert_eq!(drain::retained(&f, &owner), waiting_owners);
                }
                assert_eq!(
                    (observe(&f), reservation::bucket_changes(&f, &owner)),
                    before
                );
                assert_eq!(reservations(&f, &owner), waiting_reservations);
                stream_put_terminal::assert_stream_abort_contender(&f, &aborted);
            }
        );
        assert_eq!(reservations(&f, &owner), baseline);
    }
}

#[test]
fn staging_stream_part_contender_stream_abort_retirement_requires_unused_window() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (target, count) in cases() {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let bounds = terminal.test_binding_state();
                let proof = part::payload(&terminal.test_command())
                    .bucket_write_reservation
                    .clone();
                let waiting_owners = drain::retained(&f, &owner);
                let waiting_reservations = reservations(&f, &owner);
                let aborted = stage(&f, &waiting_owners[0], target, count);
                install(&f, &owner, &aborted);
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish(&section, |stage, point| {
                        if target != Target::Put {
                            assert_ne!(stage, "release");
                        }
                        if (stage, point) == ("retirement", "before-delete") {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "abort custody boundary",
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .err()
                    .expect("stop before retirement");
                let released = if target == Target::Put {
                    Reservation::Released
                } else {
                    Reservation::NotRequired
                };
                assert_eq!(failure.test_reservation(), released);
                stream_put_terminal::assert_stream_abort_contender(&f, &aborted);
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                {
                    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                    assert_eq!(aborted.windows.len(), count + 1);
                    assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![aborted.subject.id.attempt, count]).unwrap(), 1);
                }
                let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .expect("unused window must survive abort");
                assert_eq!(failure.test_reservation(), released);
                assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                drop(failure);
                assert_eq!(
                    (observe(&f), reservation::bucket_changes(&f, &owner)),
                    before
                );
                assert_eq!(reservations(&f, &owner), waiting_reservations);
                if target != Target::WaitingSession {
                    assert_eq!(drain::retained(&f, &owner), waiting_owners);
                }
                assert!(node
                    .get_pg(owner.subject.object_pg.get())
                    .unwrap()
                    .pending_metadata_command_route_references(4)
                    .unwrap()
                    .is_some());
            }
        );
    }
}
