// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only source-bound cleanup beside an exclusively owned finalizer.
//! Neither command retirement nor these fixtures perform physical cleanup.
use super::*;
use crate::metadata_command::{CommitStreamPartCommand, MetadataCommandEnvelope};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

struct Cleanup {
    before: StagingOwnerRecord,
    source: MetadataCommandEnvelope,
    id: MetadataCommandId,
}

fn setup_finalizer() -> (Setup, StagingOwnerRecord) {
    let f = stream_put_terminal::setup_segments_with_floor(multipart_target(), 1, Some(10));
    let owner = fresh_capture::template(multipart_target());
    seed_scope_reservations(&f, &owner);
    (f, owner)
}

fn source(command: &MetadataCommandEnvelope) -> &CommitStreamPartCommand {
    let MetadataCommandPayload::CommitStreamPart(part) = command.payload() else {
        unreachable!()
    };
    part
}

fn prepare(
    f: &Setup,
    admission: &crate::StorageClusterRouteAdmission,
    section: &crate::cluster::EmbeddedPublicationSection<'_>,
    waiting: &StagingOwnerRecord,
    target: &str,
    count: usize,
    published: bool,
) -> Cleanup {
    let owner = if target == "waiting" {
        assert!(!published);
        assert_eq!(count, 1);
        waiting.clone()
    } else {
        let mut template = if target == "same-mpu" {
            waiting.clone()
        } else {
            assert_eq!(target, "independent");
            stream_put_terminal::completion_contender_template(f, waiting)
        };
        template.subject.id.attempt = crate::tests::stream_session_id("lost-finalizer");
        let StagingTarget::UploadPart { part_number, .. } = &mut template.subject.target else {
            unreachable!()
        };
        *part_number = 17;
        stream_put_terminal::stage_object_contender(f, template, count)
    };
    let mut command = stream_put_terminal::part_contender_command(f, &owner);
    if published {
        for member in 0..5 {
            let pg = f
                .map
                .node(NodeId::new(member))
                .unwrap()
                .test_node()
                .get_pg(command.id().pg_id().get())
                .unwrap();
            apply(&pg, &abandonment::source_context(&command));
        }
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(part) = &mut payload else {
            unreachable!()
        };
        part.bucket_write_reservation
            .reservation_id
            .push_str("-abandoned");
        let pg = f
            .map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(command.id().pg_id().get())
            .unwrap();
        command = MetadataCommandEnvelope::new(
            complete_node_startup::next(&pg, command.id().cluster_epoch()).id(),
            payload,
        );
    }
    let before = drain::retained(f, &owner).remove(0);
    assert_eq!(
        source(&command).upload.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    reservation::seed_proof(f, waiting, &source(&command).bucket_write_reservation);
    let abandoned = abandonment_preparation::handoff(
        &f.map,
        admission,
        section,
        &abandonment::source_context(&command),
        "installed",
        deadline(),
    );
    let mut prepared = abandoned
        .prepare_part_cleanup(section)
        .unwrap_or_else(|e| panic!("{}", e.error()));
    let id = prepared.cleanup_id();
    prepared.install_cleanup(section).unwrap();
    drop(prepared);
    Cleanup {
        before,
        source: command,
        id,
    }
}

fn expected(cleanup: &Cleanup) -> StagingOwnerRecord {
    let proof = StagingBucketResource::capture(
        &source(&cleanup.source).bucket_write_reservation,
        PgId::new(topology().bucket_pg_for(&cleanup.before.subject.bucket)),
    );
    let mut owner = cleanup.before.clone();
    if owner.lifecycle == StagingLifecycle::Active {
        owner = close::expected_closed(&owner);
        owner.resources.finalization = ResourceResponsibility::ReleaseDue(proof);
    } else {
        assert_eq!(owner.lifecycle, StagingLifecycle::Published);
        assert!(owner.resources.abandoned_finalizations.is_empty());
        owner.resources.abandoned_finalizations.push(proof);
    }
    owner
}

fn assert_custody(f: &Setup, cleanup: &Cleanup, waiting: &StagingOwnerRecord) {
    let command = source(&cleanup.source);
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(cleanup.id.pg_id().get())
            .unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            cleanup.id.log_index().get()
        );
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, &cleanup.before), expected(cleanup));
        if cleanup.before.subject.id != waiting.subject.id {
            assert_eq!(append::load(&pg, waiting), *waiting);
            assert_eq!(
                pg.get_object_generation_reservation(
                    &waiting.subject.bucket,
                    &waiting.subject.key,
                    &waiting.subject.id.attempt
                )
                .unwrap(),
                waiting.subject.payload_generation
            );
            assert_eq!(
                pg.get_stream_upload(&waiting.subject.id.attempt)
                    .unwrap()
                    .state,
                crate::StreamUploadState::InProgress
            );
        }
        assert!(matches!(
            pg.get_stream_upload(&cleanup.before.subject.id.attempt),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ));
        assert!(pg
            .list_stream_segments(&cleanup.before.subject.id.attempt)
            .unwrap()
            .is_empty());
        assert!(matches!(
            pg.get_object_generation_reservation(
                &cleanup.before.subject.bucket,
                &cleanup.before.subject.key,
                &cleanup.before.subject.id.attempt
            ),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        assert_eq!(
            pg.get_multipart_upload(&command.upload.upload_id).unwrap(),
            command.upload
        );
        if cleanup.before.lifecycle == StagingLifecycle::Published {
            assert_eq!(
                pg.get_multipart_part(&command.upload.upload_id, command.part.part_number)
                    .unwrap(),
                command.part
            );
            assert_eq!(
                pg.get_multipart_part_segments_for_upload_part(
                    &command.bucket,
                    &command.key,
                    &command.upload.upload_id,
                    command.part.part_number
                )
                .unwrap(),
                command.segments
            );
        } else {
            assert!(matches!(
                pg.get_multipart_part(&command.upload.upload_id, command.part.part_number),
                Err(crate::MetadataError::PartNotFound { .. })
            ));
        }
        read.finish().unwrap();
    }
}

#[test]
fn staging_stream_part_contender_finalizer_releases_only_source_proof_then_reinspects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for target in ["independent", "same-mpu", "waiting"] {
        for published in [false, true] {
            for count in [0, 1, 2] {
                if (target == "waiting" && (published || count != 1))
                    || (target != "waiting" && count == 1)
                {
                    continue;
                }
                let (f, owner) = setup_finalizer();
                let baseline = reservations(&f, &owner);
                scoped!(
                    f,
                    owner,
                    Duration::from_secs(10),
                    |admission, scope, section, window| {
                        let terminal = prepared!(f, owner, scope, &section, window);
                        let original = terminal.test_command();
                        let proof = source(&original).bucket_write_reservation.clone();
                        let bounds = terminal.test_binding_state();
                        let waiting = drain::retained(&f, &owner).remove(0);
                        let held = reservations(&f, &owner);
                        let cleanup =
                            prepare(&f, &admission, &section, &waiting, target, count, published);
                        assert!(!source(&cleanup.source)
                            .bucket_write_reservation
                            .has_same_stable_identity(&proof));
                        assert_eq!(reservations(&f, &owner).len(), held.len() + 1);
                        let failure = terminal
                            .into_reinspection()
                            .ok()
                            .unwrap()
                            .inspect_contender_embedded(&section)
                            .unwrap_or_else(|e| panic!("{}", e.error()))
                            .test_finish_losing_release_reply(&section)
                            .err()
                            .expect("lost source release reply");
                        assert_eq!(failure.test_reservation(), Reservation::Unconfirmed);
                        assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                        assert_custody(&f, &cleanup, &waiting);
                        assert_eq!(reservations(&f, &owner), held);
                        let changes = reservation::bucket_changes(&f, &owner);
                        let after = failure
                            .retry_embedded(&section)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(reservation::bucket_changes(&f, &owner), changes);
                        for member in 0..5 {
                            let pg = f
                                .map
                                .node(NodeId::new(member))
                                .unwrap()
                                .test_node()
                                .get_pg(cleanup.id.pg_id().get())
                                .unwrap();
                            assert!(pg
                                .pending_metadata_command_route_references(member)
                                .unwrap()
                                .is_none());
                        }
                        let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                        if target == "waiting" {
                            let failure = after
                                .reinspect_embedded(&section)
                                .err()
                                .expect("closed waiting session");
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
                                .expect("no session revival");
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
                            assert_eq!(source(&rebuilt.test_command()), source(&original));
                            assert_eq!(
                                rebuilt.id().log_index().get(),
                                cleanup.id.log_index().get() + 1
                            );
                        }
                        assert_eq!(
                            (observe(&f), reservation::bucket_changes(&f, &owner)),
                            before
                        );
                        assert_eq!(reservations(&f, &owner), held);
                        assert_custody(&f, &cleanup, &waiting);
                    }
                );
                assert_eq!(reservations(&f, &owner), baseline);
            }
        }
    }
}

#[test]
fn staging_stream_part_contender_finalizer_partial_apply_release_and_retirement_retry_exact_phase()
{
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for published in [false, true] {
        for loss in ["application", "release", "retirement"] {
            let (f, owner) = setup_finalizer();
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |admission, scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let waiting = drain::retained(&f, &owner).remove(0);
                    let held = reservations(&f, &owner);
                    let cleanup =
                        prepare(&f, &admission, &section, &waiting, "same-mpu", 2, published);
                    let seeded = reservations(&f, &owner);
                    let mut reached = false;
                    let failure = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish(&section, |stage, point| {
                            if (stage, point)
                                == (
                                    loss,
                                    if loss == "release" {
                                        "before-dispatch"
                                    } else {
                                        "after-commit"
                                    },
                                )
                            {
                                assert!(!reached);
                                reached = true;
                                Err(StoreError::OperationDeadlineExceeded {
                                    context: "UploadPart source cleanup reply lost",
                                })
                            } else {
                                Ok(())
                            }
                        })
                        .err()
                        .expect("injected failure");
                    assert!(reached);
                    if loss == "release" {
                        assert!(matches!(
                            std::error::Error::source(failure.error())
                                .unwrap()
                                .downcast_ref::<crate::BucketSnapshotLoadError>(),
                            Some(crate::BucketSnapshotLoadError::Store(
                                StoreError::OperationDeadlineExceeded {
                                    context: "UploadPart source cleanup reply lost"
                                }
                            ))
                        ));
                    } else {
                        assert!(
                            failure
                                .error()
                                .to_string()
                                .contains("UploadPart source cleanup reply lost"),
                            "{}",
                            failure.error()
                        );
                    }
                    if loss != "retirement" {
                        assert_eq!(reservations(&f, &owner), seeded);
                    }
                    if loss == "application" {
                        for member in 0..5 {
                            let pg = f
                                .map
                                .node(NodeId::new(member))
                                .unwrap()
                                .test_node()
                                .get_pg(cleanup.id.pg_id().get())
                                .unwrap();
                            let read = pg.command_build_snapshot().unwrap();
                            assert_eq!(
                                append::load(&pg, &cleanup.before),
                                if member == 0 {
                                    expected(&cleanup)
                                } else {
                                    cleanup.before.clone()
                                }
                            );
                            assert_eq!(append::load(&pg, &waiting), waiting);
                            read.finish().unwrap();
                        }
                    } else {
                        assert_eq!(
                            failure.test_reservation(),
                            if loss == "release" {
                                Reservation::NoAttemptObserved
                            } else {
                                Reservation::Released
                            }
                        );
                        assert_custody(&f, &cleanup, &waiting);
                    }
                    let changes = reservation::bucket_changes(&f, &owner);
                    let after = failure
                        .retry_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    if loss == "retirement" {
                        assert_eq!(reservation::bucket_changes(&f, &owner), changes);
                    }
                    assert_eq!(reservations(&f, &owner), held);
                    assert_custody(&f, &cleanup, &waiting);
                    let fresh = after
                        .reinspect_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                    drop(fresh);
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
fn staging_stream_part_contender_finalizer_retirement_requires_exact_source_custody() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for published in [false, true] {
        for (count, damage) in [(0, "window"), (2, "window"), (2, "proof"), (2, "identity")] {
            let (f, owner) = setup_finalizer();
            scoped!(
                f,
                owner,
                Duration::from_secs(10),
                |admission, scope, section, window| {
                    let terminal = prepared!(f, owner, scope, &section, window);
                    let bounds = terminal.test_binding_state();
                    let proof = source(&terminal.test_command())
                        .bucket_write_reservation
                        .clone();
                    let waiting = drain::retained(&f, &owner).remove(0);
                    let held = reservations(&f, &owner);
                    let cleanup = prepare(
                        &f, &admission, &section, &waiting, "same-mpu", count, published,
                    );
                    let failure = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish(&section, |stage, point| {
                            if (stage, point) == ("retirement", "before-delete") {
                                Err(StoreError::OperationDeadlineExceeded {
                                    context: "source custody boundary",
                                })
                            } else {
                                Ok(())
                            }
                        })
                        .err()
                        .expect("stop before retirement");
                    assert_eq!(failure.test_reservation(), Reservation::Released);
                    assert_custody(&f, &cleanup, &waiting);
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    {
                        let pg = node.get_pg(cleanup.id.pg_id().get()).unwrap();
                        let attempt = &cleanup.before.subject.id.attempt;
                        match damage {
                            "window" => {
                                assert_eq!(pg.conn.execute("DELETE FROM payload_staging_windows WHERE attempt = ?1 AND window_index = ?2", rusqlite::params![attempt, count]).unwrap(), 1);
                            }
                            "proof" => {
                                assert_eq!(pg.conn.execute("DELETE FROM payload_staging_resources WHERE attempt = ?1 AND reservation_id = ?2", rusqlite::params![attempt, source(&cleanup.source).bucket_write_reservation.reservation_id]).unwrap(), 1);
                            }
                            "identity" => {
                                assert_eq!(pg.conn.execute("UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE attempt = ?1 AND window_index = 0", [attempt]).unwrap(), 1);
                                if published {
                                    assert_eq!(pg.conn.execute("UPDATE payload_staging_references SET segment_hash = zeroblob(16) WHERE attempt = ?1 AND window_index = 0", [attempt]).unwrap(), 1);
                                }
                            }
                            _ => unreachable!(),
                        }
                    }
                    let before = (observe(&f), reservation::bucket_changes(&f, &owner));
                    let failure = failure
                        .retry_embedded(&section)
                        .err()
                        .expect("damaged source custody");
                    assert_eq!(failure.test_reservation(), Reservation::Released);
                    assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                    drop(failure);
                    assert_eq!(
                        (observe(&f), reservation::bucket_changes(&f, &owner)),
                        before
                    );
                    assert_eq!(reservations(&f, &owner), held);
                    assert!(node
                        .get_pg(cleanup.id.pg_id().get())
                        .unwrap()
                        .pending_metadata_command_route_references(4)
                        .unwrap()
                        .is_some());
                }
            );
        }
    }
}
