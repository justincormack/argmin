// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Whole-MPU abort metadata custody, not physical payload deletion/readback.
use super::*;
use crate::metadata_command::{AbortMultipartUploadCommand, MetadataCommandEnvelope};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;
use crate::VersionId;

fn setup_abort() -> (Setup, StagingOwnerRecord) {
    let f = stream_put_terminal::setup_segments_with_floor(multipart_target(), 1, Some(10));
    let owner = fresh_capture::template(multipart_target());
    seed_scope_reservations(&f, &owner);
    (f, owner)
}

fn payload(command: &MetadataCommandEnvelope) -> &AbortMultipartUploadCommand {
    let MetadataCommandPayload::AbortMultipartUpload(body) = command.payload() else {
        unreachable!()
    };
    body
}

fn prepare(
    f: &Setup,
    waiting: &StagingOwnerRecord,
    same_upload: bool,
    count: Option<usize>,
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
    let mut owners = count.map_or_else(Vec::new, |count| {
        stream_put_terminal::stage_completion_contender(f, waiting, &template, count)
    });
    if same_upload {
        owners.push(waiting.clone());
    }
    let command = {
        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
        let pg = node.get_pg(waiting.subject.object_pg.get()).unwrap();
        let id = complete_node_startup::next(&pg, f.context.id().cluster_epoch()).id();
        let raw = abort::command(&pg, &template);
        let MetadataCommandPayload::AbortMultipartUpload(mut body) = raw.payload().clone() else {
            unreachable!()
        };
        body.bucket_write_reservation.cluster_epoch = id.cluster_epoch();
        MetadataCommandEnvelope::new(id, MetadataCommandPayload::AbortMultipartUpload(body))
    };
    let body = payload(&command);
    let StagingTarget::UploadPart { upload_id, .. } = &waiting.subject.target else {
        unreachable!()
    };
    assert_eq!(body.upload_id == *upload_id, same_upload);
    assert_eq!(
        body.cleanup.parts.len(),
        if count.is_some() { 3 } else { 0 }
    );
    assert_eq!(
        body.cleanup.streaming_segments.len(),
        count.unwrap_or(0) * 3
    );
    assert_eq!(
        body.cleanup.stream_uploads.len(),
        usize::from(count.is_some()) * 2 + usize::from(same_upload)
    );
    assert_eq!(
        body.cleanup.stream_upload_segments.len(),
        count.unwrap_or(0) + usize::from(same_upload)
    );
    assert_eq!(
        body.cleanup
            .stream_uploads
            .iter()
            .any(|s| s.session_id == waiting.subject.id.attempt),
        same_upload
    );
    assert_eq!(
        body.cleanup.upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    reservation::seed_proof(f, waiting, &body.bucket_write_reservation);
    let context =
        ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
    assert_eq!(
        context.terminal_slot_work(),
        TerminalSlotWork::MultipartAbort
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
        assert!(matches!(
            pg.get_object_version(
                &payload(command).bucket,
                &payload(command).key,
                VersionId::Null
            ),
            Err(crate::MetadataError::ObjectNotFound)
        ));
        read.finish().unwrap();
    }
}

#[test]
fn staging_stream_part_contender_multipart_abort_retains_all_owners_and_only_releases_abort_proof()
{
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (same_upload, count) in [
        (false, None),
        (false, Some(0)),
        (false, Some(2)),
        (true, Some(0)),
        (true, Some(2)),
    ] {
        let (f, owner) = setup_abort();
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
                let waiting = drain::retained(&f, &owner);
                let held = reservations(&f, &owner);
                let (owners, command, context) = prepare(&f, &waiting[0], same_upload, count);
                assert_eq!(reservations(&f, &owner).len(), held.len() + 1);
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish_losing_release_reply(&section)
                    .err()
                    .expect("lost abort release reply");
                assert_eq!(failure.test_reservation(), Reservation::Unconfirmed);
                assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                assert_aborted(&f, &command, &owners);
                assert_eq!(reservations(&f, &owner), held);
                let changes = reservation::bucket_changes(&f, &owner);
                let after = failure
                    .retry_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(reservation::bucket_changes(&f, &owner), changes);
                drain::assert_applied(&f, &context);
                let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                if same_upload {
                    let failure = after
                        .reinspect_embedded(&section)
                        .err()
                        .expect("aborted MPU cannot prepare a part");
                    assert!(
                        failure
                            .error()
                            .to_string()
                            .contains("confirmation owner/frontier differs"),
                        "{}",
                        failure.error()
                    );
                    let failure = failure
                        .retry_embedded(&section)
                        .err()
                        .expect("no stale-session revival");
                    assert!(
                        failure
                            .error()
                            .to_string()
                            .contains("confirmation owner/frontier differs"),
                        "{}",
                        failure.error()
                    );
                    drop(failure);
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
                    assert_eq!(drain::retained(&f, &owner), waiting);
                }
                assert_eq!(
                    (observe(&f), reservation::bucket_changes(&f, &owner)),
                    before
                );
                assert_eq!(reservations(&f, &owner), held);
                assert_aborted(&f, &command, &owners);
            }
        );
        assert_eq!(reservations(&f, &owner), baseline);
    }
}

#[test]
fn staging_stream_part_contender_multipart_abort_retries_partial_apply_and_lost_retirement() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for same_upload in [false, true] {
        for loss in ["application", "retirement"] {
            let (f, owner) = setup_abort();
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let waiting = drain::retained(&f, &owner);
                    let held = reservations(&f, &owner);
                    let (owners, command, context) = prepare(&f, &waiting[0], same_upload, Some(2));
                    let seeded = reservations(&f, &owner);
                    let mut reached = false;
                    let failure = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish(&section, |stage, point| {
                            if (stage, point) == (loss, "after-commit") {
                                assert!(!reached);
                                reached = true;
                                Err(StoreError::OperationDeadlineExceeded {
                                    context: "UploadPart MPU abort reply lost",
                                })
                            } else {
                                Ok(())
                            }
                        })
                        .err()
                        .expect("lost reply");
                    assert!(reached);
                    assert!(failure
                        .error()
                        .to_string()
                        .contains("UploadPart MPU abort reply lost"));
                    if loss == "application" {
                        assert_eq!(reservations(&f, &owner), seeded);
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
                                for retained in &owners {
                                    assert_eq!(append::load(&pg, retained), *retained);
                                }
                            }
                            read.finish().unwrap();
                        }
                    } else {
                        assert_eq!(failure.test_reservation(), Reservation::Released);
                        assert_eq!(reservations(&f, &owner), held);
                        assert_aborted(&f, &command, &owners);
                    }
                    let after = failure
                        .retry_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    drain::assert_applied(&f, &context);
                    assert_aborted(&f, &command, &owners);
                    assert_eq!(reservations(&f, &owner), held);
                    let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                    drop(after);
                    assert_eq!(
                        (observe(&f), reservation::bucket_changes(&f, &owner)),
                        before
                    );
                }
            );
        }
    }
}

#[test]
fn staging_stream_part_contender_multipart_abort_damaged_owner_blocks_retirement_after_release() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for damage in ["published", "active", "waiting"] {
        let (f, owner) = setup_abort();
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
                let waiting = drain::retained(&f, &owner).remove(0);
                let held = reservations(&f, &owner);
                let (owners, command, _) = prepare(&f, &waiting, true, Some(2));
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .test_finish(&section, |stage, point| {
                        if (stage, point) == ("retirement", "before-delete") {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "MPU abort custody boundary",
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .err()
                    .expect("stop before retirement");
                assert_eq!(failure.test_reservation(), Reservation::Released);
                assert_aborted(&f, &command, &owners);
                let damaged = match damage {
                    "published" => owners
                        .iter()
                        .find(|o| o.lifecycle == StagingLifecycle::Published)
                        .unwrap(),
                    "active" => owners
                        .iter()
                        .find(|o| {
                            o.lifecycle == StagingLifecycle::Active
                                && o.subject.id != waiting.subject.id
                        })
                        .unwrap(),
                    "waiting" => &waiting,
                    _ => unreachable!(),
                };
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                {
                    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
                    assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![damaged.subject.id.attempt, damaged.windows.last().unwrap().index]).unwrap(), 1);
                }
                let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .expect("missing retained abort window");
                assert_eq!(failure.test_reservation(), Reservation::Released);
                assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                drop(failure);
                assert_eq!(
                    (observe(&f), reservation::bucket_changes(&f, &owner)),
                    before
                );
                assert_eq!(reservations(&f, &owner), held);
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
