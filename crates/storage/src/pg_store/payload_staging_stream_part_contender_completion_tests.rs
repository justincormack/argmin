// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only completion custody; no physical cleanup or decryption evidence.
use super::*;
use crate::metadata_command::{MetadataCommandEnvelope, ObjectPayloadReclaimCommand};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

fn setup_completion() -> (Setup, StagingOwnerRecord) {
    let f = stream_put_terminal::setup_segments_with_floor(multipart_target(), 1, Some(10));
    let owner = fresh_capture::template(multipart_target());
    seed_scope_reservations(&f, &owner);
    (f, owner)
}

fn prepare(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    same_upload: bool,
    count: usize,
    stale: Option<&ObjectPayloadReclaimCommand>,
) -> (
    Vec<StagingOwnerRecord>,
    MetadataCommandEnvelope,
    ContextualCommand,
) {
    let template = if same_upload {
        waiting.clone()
    } else {
        stream_put_terminal::completion_contender_template(f, waiting)
    };
    let mut owners = stream_put_terminal::stage_completion_contender(f, waiting, &template, count);
    if same_upload {
        owners.push(waiting.clone());
    }
    let command = stream_put_terminal::completion_contender_command(f, &owners[0], stale);
    let commit = completion::payload(&command);
    let StagingTarget::UploadPart { upload_id, .. } = &waiting.subject.target else {
        unreachable!()
    };
    assert_eq!(commit.upload_id == *upload_id, same_upload);
    assert_eq!(commit.stream_uploads.len(), if same_upload { 3 } else { 2 });
    assert_eq!(commit.selected_streaming_segments.len(), count * 2);
    assert_eq!(commit.omitted_streaming_segments.len(), count);
    assert_eq!(
        commit.stream_upload_segments.len(),
        count + usize::from(same_upload)
    );
    assert_eq!(
        commit
            .stream_uploads
            .iter()
            .any(|s| s.session_id == waiting.subject.id.attempt),
        same_upload
    );
    reservation::seed_proof(f, waiting, &commit.bucket_write_reservation);
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::MultipartCompletion
    );
    complete_node_startup::install(
        &f.map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(waiting.subject.object_pg.get())
            .unwrap(),
        &context,
    );
    (owners, command, context)
}

fn run_completion(same_upload: bool) {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        for displaced in [None, Some(false), Some(true)] {
            let (f, owner) = setup_completion();
            let previous = displaced
                .map(|multipart| stream_put_terminal::seed_predecessor_for(&f, &owner, multipart));
            let baseline = reservations(&f, &owner);
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let bounds = terminal.test_binding_state();
                    let original = terminal.test_command();
                    assert_eq!(
                        part::payload(&original).upload.encryption.key_binding(),
                        crate::ObjectEncryptionKeyBinding::ProvisionalV1
                    );
                    let proof = part::payload(&original).bucket_write_reservation.clone();
                    let waiting_owners = drain::retained(&f, &owner);
                    let waiting_reservations = reservations(&f, &owner);
                    let (owners, command, context) = prepare(
                        &f,
                        &waiting_owners[0],
                        same_upload,
                        count,
                        previous.as_ref().map(|(_, root)| root),
                    );
                    assert_eq!(
                        reservations(&f, &owner).len(),
                        waiting_reservations.len() + 1
                    );
                    let failure = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish_losing_release_reply(&section)
                        .err()
                        .expect("lost completion release reply");
                    assert_eq!(failure.test_reservation(), Reservation::Unconfirmed);
                    assert_eq!(
                        failure.test_binding_state(),
                        (bounds.0, bounds.1, proof.clone())
                    );
                    stream_put_terminal::assert_completion_contender(
                        &f,
                        &command,
                        &owners,
                        previous.as_ref().map(|(old, _)| old),
                    );
                    assert_eq!(reservations(&f, &owner), waiting_reservations);
                    let changes = reservation::bucket_changes(&f, &owner);
                    let after = failure
                        .retry_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(reservation::bucket_changes(&f, &owner), changes);
                    drain::assert_applied(&f, &context);
                    let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                    if same_upload {
                        let failed = after
                            .reinspect_embedded(&section)
                            .err()
                            .expect("completed MPU cannot prepare another part");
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
                        // Failure retains the scope borrow until it is dropped; it
                        // neither releases the finalizer nor abandons durable cleanup.
                        assert_eq!(reservations(&f, &owner), waiting_reservations);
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
                    stream_put_terminal::assert_completion_contender(
                        &f,
                        &command,
                        &owners,
                        previous.as_ref().map(|(old, _)| old),
                    );
                }
            );
            assert_eq!(reservations(&f, &owner), baseline);
        }
    }
}

#[test]
fn staging_stream_part_contender_completion_of_independent_upload_preserves_waiting_finalizer() {
    run_completion(false);
}

#[test]
fn staging_stream_part_contender_completion_of_same_upload_retires_payload_not_request_finalizer() {
    run_completion(true);
}

#[test]
fn staging_stream_part_contender_completion_damaged_custody_blocks_retirement_after_release() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["selected", "omitted", "waiting", "displaced"] {
        let (f, owner) = setup_completion();
        let (old, root) = stream_put_terminal::seed_predecessor_for(&f, &owner, true);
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
                let waiting_owner = drain::retained(&f, &owner).remove(0);
                let waiting_reservations = reservations(&f, &owner);
                let (owners, command, _) = prepare(&f, &waiting_owner, true, 1, Some(&root));
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish(&section, |stage, point| {
                        if (stage, point) == ("retirement", "before-delete") {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "completion custody boundary",
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .err()
                    .expect("stop after completion release");
                assert_eq!(failure.test_reservation(), Reservation::Released);
                stream_put_terminal::assert_completion_contender(&f, &command, &owners, Some(&old));
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                {
                    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                    let changed = match damage {
                        "selected" => pg
                            .conn
                            .execute(
                                "DELETE FROM payload_staging_references WHERE attempt = ?1",
                                [owners[0].subject.id.attempt.as_str()],
                            )
                            .unwrap(),
                        "omitted" | "waiting" => {
                            let attempt = if damage == "omitted" {
                                &owners[1].subject.id.attempt
                            } else {
                                &waiting_owner.subject.id.attempt
                            };
                            pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = 0", [attempt.as_str()]).unwrap()
                        }
                        "displaced" => pg
                            .conn
                            .execute(
                                "DELETE FROM multipart_reclaims WHERE bucket = ?1 AND key = ?2",
                                rusqlite::params![old.subject.bucket, old.subject.key],
                            )
                            .unwrap(),
                        _ => unreachable!(),
                    };
                    assert_eq!(changed, 1);
                }
                let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .expect("damaged completion custody");
                assert_eq!(failure.test_reservation(), Reservation::Released);
                assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                drop(failure);
                assert_eq!(
                    (observe(&f), reservation::bucket_changes(&f, &owner)),
                    before
                );
                assert_eq!(reservations(&f, &owner), waiting_reservations);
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
