// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real bucket reservation ownership and metadata-only terminal preparation.
use super::*;
use crate::metadata_command::MetadataCommandPayload;
use crate::node_runtime::traits::PgMetadataStore;
use crate::MetadataError;

#[path = "payload_staging_stream_part_install_tests.rs"]
mod installation;

fn setup() -> (Setup, StagingOwnerRecord) {
    setup_count(1)
}

fn setup_count(count: usize) -> (Setup, StagingOwnerRecord) {
    let f = stream_put_terminal::setup_segments_for(multipart_target(), count);
    let owner = fresh_capture::template(multipart_target());
    seed_scope_reservations(&f, &owner);
    (f, owner)
}

fn seed_scope_reservations(f: &Setup, owner: &StagingOwnerRecord) {
    let proof = proof(&owner.subject, owner.subject.creation_operation());
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        terminal_release::seed_pg_reservations(
            &node
                .get_pg(topology().bucket_pg_for(&proof.bucket))
                .unwrap(),
            &proof,
            None,
        );
    }
}

fn input(owner: &StagingOwnerRecord) -> crate::StreamPartFinalizeInput<'_> {
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &owner.subject.target
    else {
        unreachable!()
    };
    crate::StreamPartFinalizeInput {
        upload_id,
        session_id: &owner.subject.id.attempt,
        part_number: *part_number,
        total_size: 4,
        payload_crc64: checksum::crc64::checksum(&[1; 4]),
    }
}

fn reservations(f: &Setup, owner: &StagingOwnerRecord) -> Vec<crate::BucketWriteReservationRecord> {
    f.map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
        .unwrap()
        .durable_bucket_write_reservations(&owner.subject.bucket)
        .unwrap()
}

#[test]
fn staging_stream_part_scope_owns_exact_proof_until_return_error_or_unwind() {
    for exit in ["ok", "error", "unwind"] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        let admission = f.handle.admit_current_route().unwrap();
        let route = admission
            .active_multipart_object_route(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            route.with_stream_part_finalization_scope(&input(&owner), |scope| {
                let held = reservations(&f, &owner);
                assert_eq!(held.len(), before.len() + 1);
                allocation::with_confirmed_on_admission(
                    &f,
                    "installed",
                    1,
                    Duration::from_secs(10),
                    &admission,
                    |_, section, mut windows| {
                        let (_, _, expected) = allocation::inputs(&f, multipart_target());
                        let snapshot = windows
                            .pop()
                            .unwrap()
                            .prepare_stream_part_embedded(&section, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let observe = || {
                            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                            (
                                complete_node_startup::snapshot(&pg),
                                pg.conn.total_changes(),
                            )
                        };
                        let before_preparation = observe();
                        let terminal = snapshot
                            .prepare_terminal_in_scope(&section, &input(&owner), None, scope)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let envelope = terminal.test_command();
                        assert_eq!(envelope.id(), terminal.id());
                        let MetadataCommandPayload::CommitStreamPart(command) = envelope.payload()
                        else {
                            unreachable!()
                        };
                        let acquired = held.iter().find(|r| !before.contains(r)).unwrap();
                        assert!(command.bucket_write_reservation.matches_record(acquired));
                        assert_eq!(
                            acquired.operation_kind,
                            UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND
                        );
                        if exit == "unwind" {
                            panic!("intentional request unwind with preparation held");
                        }
                        drop(terminal);
                        assert_eq!(
                            observe(),
                            before_preparation,
                            "preparation/Drop mutated object PG"
                        );
                    },
                );
                assert_eq!(
                    reservations(&f, &owner),
                    held,
                    "prepared holder released the scope's proof"
                );
                match exit {
                    "unwind" => panic!("intentional request unwind"),
                    "error" => Err("preparation rejected"),
                    _ => Ok(()),
                }
            })
        }));
        match exit {
            "unwind" => assert!(result.is_err()),
            "error" => assert_eq!(result.unwrap().unwrap(), Err("preparation rejected")),
            _ => assert_eq!(result.unwrap().unwrap(), Ok(())),
        }
        assert_eq!(
            reservations(&f, &owner),
            before,
            "scope must release exactly its own proof"
        );
    }
}

#[test]
fn staging_stream_part_scope_rejects_crossed_target_and_admission_before_preparation() {
    for crossed in ["upload", "session", "part", "admission"] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let (f, owner) = setup();
        let before = reservations(&f, &owner);
        let admission = f.handle.admit_current_route().unwrap();
        let other_admission = f.handle.admit_current_route().unwrap();
        let route = admission
            .active_multipart_object_route(&owner.subject.bucket, &owner.subject.key)
            .unwrap();
        let mut other_owner = owner.clone();
        if crossed == "session" {
            other_owner.subject.id.attempt = crate::tests::stream_session_id("other-session");
        }
        if let StagingTarget::UploadPart {
            upload_id,
            part_number,
            ..
        } = &mut other_owner.subject.target
        {
            if crossed == "upload" {
                *upload_id = crate::tests::multipart_upload_id("other-upload");
            }
            if crossed == "part" {
                *part_number += 1;
            }
        }
        route
            .with_stream_part_finalization_scope(&input(&other_owner), |scope| {
                let selected = if crossed == "admission" {
                    &other_admission
                } else {
                    &admission
                };
                allocation::with_confirmed_on_admission(
                    &f,
                    "installed",
                    1,
                    Duration::from_secs(10),
                    selected,
                    |_, section, mut windows| {
                        let (_, _, expected) = allocation::inputs(&f, multipart_target());
                        let snapshot = windows
                            .pop()
                            .unwrap()
                            .prepare_stream_part_embedded(&section, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let bounds = snapshot.test_binding_state();
                        let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                        let observe = || {
                            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                            (
                                complete_node_startup::snapshot(&pg),
                                pg.conn.total_changes(),
                            )
                        };
                        let before_preparation = observe();
                        let failure = snapshot
                            .prepare_terminal_in_scope(&section, &input(&owner), None, scope)
                            .err()
                            .expect("crossed scope");
                        let reason = failure.error().to_string();
                        assert!(
                            reason.contains(if crossed == "admission" {
                                "original admitted primary section"
                            } else {
                                "finalization reservation target"
                            }),
                            "{reason}"
                        );
                        assert_eq!(failure.into_snapshot().test_binding_state(), bounds);
                        assert_eq!(observe(), before_preparation);
                    },
                );
                Ok::<_, ()>(())
            })
            .unwrap()
            .unwrap();
        assert_eq!(reservations(&f, &owner), before);
    }
}

#[test]
fn staging_stream_part_scope_reports_release_failure_instead_of_request_error() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    let before = reservations(&f, &owner);
    let admission = f.handle.admit_current_route().unwrap();
    let route = admission
        .active_multipart_object_route(&owner.subject.bucket, &owner.subject.key)
        .unwrap();
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let error = route.with_stream_part_finalization_scope(&input(&owner), |_| {
        let pg = node.get_pg(topology().bucket_pg_for(&owner.subject.bucket)).unwrap();
        pg.conn.execute_batch("CREATE TEMP TRIGGER fail_scope_release BEFORE DELETE ON bucket_write_reservations BEGIN SELECT RAISE(ABORT, 'injected finalization release failure'); END;").unwrap();
        Err::<(), _>("original request error")
    }).unwrap_err();
    let crate::error::BucketSnapshotLoadError::Metadata(MetadataError::Db { context, source }) =
        error
    else {
        panic!("expected database release failure, got {error:?}");
    };
    assert_eq!(
        context,
        "release metadata command durable bucket write reservation"
    );
    assert!(
        source
            .to_string()
            .contains("injected finalization release failure"),
        "{source}"
    );
    let after = reservations(&f, &owner);
    assert_eq!(after.len(), before.len() + 1);
    for record in before {
        assert!(after.contains(&record));
    }
}
