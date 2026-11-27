// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0
use super::*;

pub(super) fn input(
    snapshot: &crate::StreamUploadPartStorageSnapshot,
) -> crate::StreamPartFinalizeInput<'_> {
    let crate::StreamUploadTarget::UploadPart { part_number, .. } =
        snapshot.auth_snapshot.session.target
    else {
        unreachable!()
    };
    crate::StreamPartFinalizeInput {
        upload_id: &snapshot.auth_snapshot.upload.upload_id,
        session_id: &snapshot.auth_snapshot.session.session_id,
        part_number,
        total_size: snapshot
            .auth_snapshot
            .staging_segments
            .iter()
            .map(|s| s.size)
            .sum(),
        payload_crc64: snapshot
            .auth_snapshot
            .staging_segments
            .iter()
            .fold(0, |crc, s| {
                checksum::crc64::combine(crc, s.payload_crc64, s.size)
            }),
    }
}

#[test]
fn staging_remote_stream_part_reinspection_refreshes_prefix_and_reuses_exact_proof() {
    for tls in [false, true] {
        for appended in [false, true] {
            with_submission!(
                tls,
                appended,
                "uncertain",
                false,
                |f, client, session, submission| {
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    let winner = {
                        let node = f.node(NodeId::new(4));
                        let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                        complete_node_startup::next(&pg, original.id().cluster_epoch())
                    };
                    for n in 0..5 {
                        let node = f.node(NodeId::new(n));
                        apply(&node.get_pg(original.id().pg_id().get()).unwrap(), &winner);
                    }
                    let before = (f.observe(), f.shadows());
                    // Only a proven pre-dispatch failure permits discarding the
                    // old command. A remote rejection retains uncertain custody.
                    session.test_stream_part_install_before_dispatch(false);
                    assert!(submission.install_remote(client, session).is_err());
                    assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
                    let ready = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .reinspect_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let proof = part::payload(&original).bucket_write_reservation.clone();
                    assert_eq!(
                        ready.test_binding_state(),
                        (bounds.0, bounds.1, proof.clone())
                    );
                    let snapshot = ready.test_snapshot().clone();
                    let mut crossed = input(&snapshot);
                    crossed.part_number += 1;
                    let failure = ready
                        .bind_remote_terminal(&crossed, None)
                        .err()
                        .expect("crossed input");
                    assert!(failure.error().to_string().contains("input correspondence"));
                    let ready = failure
                        .into_reinspection()
                        .reinspect_remote(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let prepared = ready
                        .bind_remote_terminal(&input(&snapshot), None)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let rebuilt = prepared
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        rebuilt.id().log_index().get(),
                        winner.id().log_index().get() + 1
                    );
                    assert_eq!(
                        part::payload(&rebuilt.test_command()).bucket_write_reservation,
                        proof
                    );
                    assert_eq!(rebuilt.test_binding_state(), bounds);
                    assert_eq!((f.observe(), f.shadows()), before);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_reinspection_rejects_changed_authority_and_pending() {
    for tls in [false, true] {
        for fault in ["session", "upload", "pending"] {
            with_submission!(
                tls,
                true,
                "installed",
                false,
                |f, client, session, submission| {
                    let original = submission.test_command();
                    let bounds = submission.test_binding_state();
                    for n in 0..5 {
                        let node = f.node(NodeId::new(n));
                        let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                        if fault == "pending" {
                            if n == 4 {
                                let next =
                                    complete_node_startup::next(&pg, original.id().cluster_epoch());
                                complete_node_startup::install(&pg, &next);
                            }
                        } else {
                            pg.conn
                                .execute_batch(if fault == "session" {
                                    "UPDATE stream_uploads SET created_at = created_at + 1"
                                } else {
                                    "UPDATE multipart_uploads SET initiated_at = initiated_at + 1"
                                })
                                .unwrap();
                            complete_application::anchor(&pg, f.context.id());
                            pg.recover_complete_command_state(
                                PgStoreRecoveryContext::for_node(NodeId::new(n)),
                                &topology(),
                            )
                            .unwrap();
                        }
                    }
                    let before = (f.observe(), f.shadows());
                    let failure = submission
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .reinspect_remote(client, session)
                        .err()
                        .expect("changed authority");
                    let expected_operation = if fault == "pending" {
                        "metadata command replica state"
                    } else {
                        "staging stream UploadPart snapshot"
                    };
                    // Both RPC boundaries intentionally redact private server
                    // diagnostics. Pin the failure class and failing stage.
                    assert!(
                        matches!(failure.error(),
                            StagingWindowConfirmationError::Store(StoreError::StorageRpc { failure, operation, .. })
                                if *failure == rpc::StorageRpcErrorCode::MetadataCommandContention
                                    && *operation == expected_operation
                        ),
                        "{fault}: {:?}",
                        failure.error()
                    );
                    assert_eq!(
                        failure.test_binding_state(),
                        (
                            bounds.0,
                            bounds.1,
                            part::payload(&original).bucket_write_reservation.clone()
                        )
                    );
                    let failure = failure
                        .retry_remote(client, session)
                        .err()
                        .expect("same rejection");
                    drop(failure);
                    assert_eq!((f.observe(), f.shadows()), before);
                }
            );
        }
    }
}

#[test]
fn staging_remote_stream_part_reinspection_never_renews_or_reconnects() {
    for tls in [false, true] {
        with_submission!(
            tls,
            true,
            "installed",
            false,
            |f, client, session, submission| {
                let original = submission.test_command();
                let bounds = submission.test_binding_state();
                let before = (f.observe(), f.shadows());
                let foreign = &f.remote(NodeId::new(0)).unwrap().client;
                let failure = submission
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .reinspect_remote(foreign, session)
                    .err()
                    .expect("crossed client");
                let failure = crate::clock::with_time_override(u64::MAX, || {
                    failure.retry_remote(client, session)
                })
                .err()
                .expect("expiry");
                assert!(
                    failure.error().to_string().contains("deadline")
                        || failure.error().to_string().contains("expired"),
                    "{}",
                    failure.error()
                );
                session.test_close_primary_section();
                let failure = failure.retry_remote(client, session).err().expect("closed");
                let replacement = client
                    .open_metadata_command_critical_section_until(original.id().pg_id(), deadline())
                    .unwrap();
                let failure = failure
                    .retry_remote(client, &replacement)
                    .err()
                    .expect("reopened");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("original remote primary session"),
                    "{}",
                    failure.error()
                );
                assert_eq!(
                    failure.test_binding_state(),
                    (
                        bounds.0,
                        bounds.1,
                        part::payload(&original).bucket_write_reservation.clone()
                    )
                );
                drop(failure);
                assert_eq!((f.observe(), f.shadows()), before);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_reinspection_does_not_discard_accepted_command() {
    for tls in [false, true] {
        for outcome in ["confirmed", "lost", "stale"] {
            with_submission!(
                tls,
                true,
                "installed",
                true,
                |f, client, session, submission| {
                    let original = submission.test_command();
                    if outcome == "stale" {
                        let winner = {
                            let node = f.node(NodeId::new(4));
                            let pg = node.get_pg(original.id().pg_id().get()).unwrap();
                            complete_node_startup::next(&pg, original.id().cluster_epoch())
                        };
                        for n in 0..5 {
                            let node = f.node(NodeId::new(n));
                            apply(&node.get_pg(original.id().pg_id().get()).unwrap(), &winner);
                        }
                        let before = (f.observe(), f.shadows());
                        assert!(submission.install_remote(client, session).is_err());
                        assert_eq!((f.observe(), f.shadows()), before);
                    } else if outcome == "lost" {
                        f.remote(NodeId::new(4))
                            .unwrap()
                            .server
                            .set_response_frame_test_hook(Arc::new(|kind, frame| {
                                if kind == rpc::StorageRpcMessageKind::StagingStreamPartInstall {
                                    frame.payload = rpc::encode_storage_rpc_success_response(&[]);
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        true,
                                    )
                                    .unwrap();
                                }
                            }));
                        assert!(submission.install_remote(client, session).is_err());
                    } else {
                        submission.install_remote(client, session).unwrap();
                    }
                    let observed = submission.installation();
                    assert_eq!(
                        observed,
                        if outcome != "confirmed" {
                            Observed::Unconfirmed
                        } else {
                            Observed::Installed
                        }
                    );
                    let before = (f.observe(), f.shadows());
                    let submission = submission
                        .into_reinspection()
                        .err()
                        .expect("must keep command");
                    assert_eq!(submission.installation(), observed);
                    assert_eq!(submission.test_command(), original);
                    drop(submission);
                    assert_eq!((f.observe(), f.shadows()), before);
                }
            );
        }
    }
}
