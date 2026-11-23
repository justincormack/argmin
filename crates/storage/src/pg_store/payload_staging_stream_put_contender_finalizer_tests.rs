// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only authenticated cleanup contenders, not abandonment of a newly
//! captured command or physical payload deletion.
use super::*;
use crate::metadata_command::{CommitStreamPartCommand, MetadataCommandEnvelope};
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

struct Cleanup {
    before: StagingOwnerRecord,
    source: MetadataCommandEnvelope,
    id: MetadataCommandId,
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
    count: usize,
    published: bool,
) -> Cleanup {
    let mut template = part_publication::seed_upload(f, waiting);
    template.subject.id.attempt = crate::tests::stream_session_id("lost-finalizer");
    let part = object_publication::stage(f, template, count);
    let mut command = part_publication::command(f, &part);
    if published {
        object_publication::apply_all(f, &abandonment::source_context(&command));
        // Another finalizer already published these exact selected bytes. This
        // distinct attempt has its own reservation and is abandoned, not applied.
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(part) = &mut payload else {
            unreachable!()
        };
        part.bucket_write_reservation
            .reservation_id
            .push_str("-abandoned");
        command = MetadataCommandEnvelope::new(next(f).id(), payload);
    }
    let before = object_publication::load(f, &part);
    reservation::seed(f, waiting, &command);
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
fn staging_stream_put_contender_finalizer_releases_only_retained_proof_and_reinspects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for published in [false, true] {
        for count in [0, 2] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            allocation::with_confirmed_admission(
                &f,
                "installed",
                1,
                Duration::from_secs(10),
                |admission, section, mut windows| {
                    let section = &section;
                    let (owner, _, binding) = allocation::inputs(&f, StagingTarget::StreamPut);
                    let waiting = windows
                        .pop()
                        .unwrap()
                        .prepare_stream_put_embedded(section, &binding)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .into_reinspection();
                    let cleanup = prepare(&f, admission, section, &owner, count, published);
                    let proof = &source(&cleanup.source).bucket_write_reservation;
                    let retained: Vec<_> = reservation::reservations(&f, &cleanup.source)
                        .1
                        .into_iter()
                        .filter(|r| !proof.matches_record(r))
                        .collect();
                    assert_eq!(retained.len(), 2);
                    let failure = waiting
                        .inspect_contender_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish_losing_release_reply(section)
                        .err()
                        .expect("lost finalizer release reply");
                    assert_eq!(failure.test_reservation(), Reservation::Unconfirmed);
                    assert_custody(&f, &cleanup, &owner);
                    let released = reservation::reservations(&f, &cleanup.source);
                    assert_eq!(released.1, retained);
                    let after = failure
                        .retry_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(reservation::reservations(&f, &cleanup.source), released);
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
                    assert_custody(&f, &cleanup, &owner);
                },
            );
        }
    }
}

#[test]
fn staging_stream_put_contender_finalizer_stops_before_release_and_retries_lost_retirement() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for published in [false, true] {
        for loss in ["application", "release", "retirement"] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            allocation::with_confirmed_admission(
                &f,
                "installed",
                1,
                Duration::from_secs(10),
                |admission, section, mut windows| {
                    let section = &section;
                    let (owner, _, binding) = allocation::inputs(&f, StagingTarget::StreamPut);
                    let waiting = windows
                        .pop()
                        .unwrap()
                        .prepare_stream_put_embedded(section, &binding)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .into_reinspection();
                    let cleanup = prepare(&f, admission, section, &owner, 2, published);
                    let original = reservation::reservations(&f, &cleanup.source);
                    let mut reached = false;
                    let failure = waiting
                        .inspect_contender_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish(section, |stage, point| {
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
                                    context: "finalizer contender interrupted",
                                })
                            } else {
                                Ok(())
                            }
                        })
                        .err()
                        .expect("injected finalizer failure");
                    assert!(reached);
                    let before_retry = reservation::reservations(&f, &cleanup.source);
                    if loss != "retirement" {
                        assert_eq!(before_retry, original);
                    }
                    if loss == "release" {
                        assert_eq!(failure.test_reservation(), Reservation::NoAttemptObserved);
                        assert_custody(&f, &cleanup, &owner);
                    } else if loss == "retirement" {
                        assert_eq!(failure.test_reservation(), Reservation::Released);
                        assert_custody(&f, &cleanup, &owner);
                    } else {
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
                            assert_eq!(append::load(&pg, &owner), owner);
                            read.finish().unwrap();
                        }
                    }
                    let after = failure
                        .retry_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    if loss == "retirement" {
                        assert_eq!(reservation::reservations(&f, &cleanup.source), before_retry);
                    }
                    assert_custody(&f, &cleanup, &owner);
                    let fresh = after
                        .reinspect_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(fresh.existing_etag(), None);
                },
            );
        }
    }
}

#[test]
fn staging_stream_put_contender_finalizer_retirement_requires_source_bound_owner() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for published in [false, true] {
        for (count, damage) in [(0, "window"), (2, "window"), (2, "proof"), (2, "identity")] {
            let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
            allocation::with_confirmed_admission(
                &f,
                "installed",
                1,
                Duration::from_secs(10),
                |admission, section, mut windows| {
                    let section = &section;
                    let (owner, _, binding) = allocation::inputs(&f, StagingTarget::StreamPut);
                    let waiting = windows
                        .pop()
                        .unwrap()
                        .prepare_stream_put_embedded(section, &binding)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .into_reinspection();
                    let cleanup = prepare(&f, admission, section, &owner, count, published);
                    let failure = waiting
                        .inspect_contender_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()))
                        .test_finish(section, |stage, point| {
                            if (stage, point) == ("retirement", "before-delete") {
                                Err(StoreError::OperationDeadlineExceeded {
                                    context: "finalizer before retirement",
                                })
                            } else {
                                Ok(())
                            }
                        })
                        .err()
                        .expect("stop after finalizer release");
                    assert_eq!(failure.test_reservation(), Reservation::Released);
                    assert_custody(&f, &cleanup, &owner);
                    let pg = f
                        .map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(cleanup.id.pg_id().get())
                        .unwrap();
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
                    drop(pg);
                    let before = (observe(&f), reservation::reservations(&f, &cleanup.source));
                    let failure = failure
                        .retry_embedded(section)
                        .err()
                        .expect("damaged finalizer custody");
                    assert_eq!(failure.test_reservation(), Reservation::Released);
                    drop(failure);
                    assert_eq!(
                        (observe(&f), reservation::reservations(&f, &cleanup.source)),
                        before
                    );
                    let pg = f
                        .map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(cleanup.id.pg_id().get())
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
                },
            );
        }
    }
}
