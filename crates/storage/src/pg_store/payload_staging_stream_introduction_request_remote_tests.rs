// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real bucket reservations with remote introduction custody; no terminal release.
use super::*;
use crate::node_runtime::pg_store::StreamIntroductionInstallation as Installed;
const INSTALL: Kind = Kind::StagingStreamIntroductionInstall;
#[path = "payload_staging_stream_introduction_remote_creation_drain_tests.rs"]
mod creation_drain;
#[path = "payload_staging_stream_introduction_remote_decision_tests.rs"]
mod decision;
#[path = "payload_staging_stream_introduction_remote_terminal_tests.rs"]
mod terminal;

#[test]
fn staging_stream_introduction_remote_contender_captures_exact_held_pending() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let i = fixture_with_remotes(target.clone(), [(4, tls), (0, !tls)]);
            seed(&i);
            let id = i.f.context.id();
            let encoded = i.f.context.encode_command().unwrap();
            with_pg(&i, |pg| {
                let context = ContextualCommand::decode_command(
                    encoded.bytes(),
                    encoded.checksum_crc64(),
                    &topology(),
                )
                .unwrap();
                complete_pending::install(&mut context.into_submission(), pg).unwrap();
            });
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let witness = i.f.remote(NodeId::new(0)).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let hit = Arc::clone(&calls);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if kind == Kind::StagingStreamIntroductionContender {
                        hit.fetch_add(1, Ordering::SeqCst);
                    }
                }));
            let _running = serve(primary);
            let admission = i.f.handle.admit_current_route().unwrap();
            let foreign = i.f.handle.admit_current_route().unwrap();
            let baseline = reservations(&i);
            with_scope(&i, &admission, |scope| {
                let route = admission
                    .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                    .unwrap();
                let foreign_route = foreign
                    .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                    .unwrap();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let held = reservations(&i);
                assert_eq!(held.len(), baseline.len() + 1);
                let before = i.f.observe();
                let shadows = i.f.shadows();
                assert!(foreign_route
                    .inspect_request_stream_introduction_contender_remote(
                        scope,
                        &primary.client,
                        &session
                    )
                    .is_err());
                assert!(route
                    .inspect_request_stream_introduction_contender_remote(
                        scope,
                        &witness.client,
                        &session
                    )
                    .is_err());
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                let mut captured = route
                    .inspect_request_stream_introduction_contender_remote(
                        scope,
                        &primary.client,
                        &session,
                    )
                    .unwrap();
                assert_eq!(captured.id(), id);
                assert_eq!(captured.test_bytes(), encoded.bytes());
                assert!(!captured.publication_started());
                captured.require_valid().unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                session.test_close_primary_section();
                assert!(captured.require_valid().is_err());
                drop(captured);
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert!(i.f.observe() == before);
                assert!(i.f.shadows() == shadows);
                assert_eq!(reservations(&i), held);
                Ok(())
            })
            .unwrap()
            .unwrap();
            assert_eq!(reservations(&i), baseline);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_contender_rejects_absence_and_keeps_scope_budget() {
    for tls in [false, true] {
        let i = fixture(StagingTarget::StreamPut, tls);
        seed(&i);
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let _running = serve(primary);
        let admission = i.f.handle.admit_current_route().unwrap();
        let baseline = reservations(&i);
        with_scope(&i, &admission, |scope| {
            let id = i.f.context.id();
            let route = admission
                .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let held = reservations(&i);
            let before = i.f.observe();
            let error = route
                .inspect_request_stream_introduction_contender_remote(
                    scope,
                    &primary.client,
                    &session,
                )
                .err()
                .unwrap();
            assert!(
                error
                    .to_string()
                    .contains("requires an occupied current slot"),
                "{error}"
            );
            assert_eq!(scope.test_contender_attempts(), 1);
            let cutoff = scope.contender_bounds().1.portable_wall_valid_until_ms;
            let _clock = crate::clock::test_time_override_guard(cutoff);
            let error = route
                .inspect_request_stream_introduction_contender_remote(
                    scope,
                    &primary.client,
                    &session,
                )
                .err()
                .unwrap();
            assert!(
                matches!(
                    error,
                    crate::node_runtime::pg_store::StreamIntroductionError::Store(
                        StoreError::OperationDeadlineExceeded { .. }
                    )
                ),
                "{error}"
            );
            assert_eq!(scope.test_contender_attempts(), 1);
            assert!(i.f.observe() == before);
            assert_eq!(reservations(&i), held);
            Ok(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(reservations(&i), baseline);
    }
}

fn seed(i: &RemoteInputs) {
    let finalizer = i.upload.as_ref().map(|_| {
        let mut proof = i.proof.clone();
        proof.reservation_id = "independent-part-finalizer".into();
        proof.operation_kind =
            crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND.into();
        proof
    });
    for id in 0..5 {
        let node = i.f.node(NodeId::new(id));
        let pg = node
            .get_pg(topology().bucket_pg_for(&i.request.bucket))
            .unwrap();
        terminal_release::seed_pg_reservations(&pg, &i.proof, finalizer.as_ref());
    }
}
fn reservations(i: &RemoteInputs) -> Vec<crate::BucketWriteReservationRecord> {
    i.f.node(NodeId::new(4))
        .get_pg(topology().bucket_pg_for(&i.request.bucket))
        .unwrap()
        .durable_bucket_write_reservations(&i.request.bucket)
        .unwrap()
}
fn with_scope<T>(
    i: &RemoteInputs,
    admission: &crate::StorageClusterRouteAdmission,
    action: impl FnOnce(&mut crate::cluster::StreamIntroductionScope<'_>) -> Result<T, String>,
) -> Result<Result<T, String>, crate::BucketSnapshotLoadError> {
    match i.request.target {
        crate::StreamUploadTarget::PutObject => admission
            .active_put_object_route(&i.request.bucket, &i.request.key)
            .unwrap()
            .with_stream_introduction_scope(&i.request, action),
        crate::StreamUploadTarget::UploadPart { .. } => admission
            .active_multipart_object_route(&i.request.bucket, &i.request.key)
            .unwrap()
            .with_stream_introduction_scope(&i.request, action),
    }
}
fn serve(peer: &fanout_mixed::Remote) -> application_sender::RunningReplica {
    // Reservation RPCs use pooled connections, independent of the held session.
    application_sender::RunningReplica::start_concurrent(Arc::clone(&peer.server), peer.tls)
}
fn with_pg<T>(i: &RemoteInputs, f: impl FnOnce(&PgStore) -> T) -> T {
    let node = i.f.node(NodeId::new(4));
    let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
    f(&pg)
}
fn fault_reply(peer: &fanout_mixed::Remote, kind: Kind, lost: bool) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let hit = Arc::clone(&count);
    peer.server.set_response_frame_test_hook(Arc::new(move |actual, frame| {
        if actual == kind && hit.fetch_add(1, Ordering::SeqCst) == 0 {
            if lost { crate::node_runtime::server::StorageNodeServer::test_lose_stream_introduction_reply(); }
            else {
                frame.payload = rpc::encode_storage_rpc_success_response(b"bad reply");
                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
            }
        }
    }));
    count
}

fn release_case(target: StagingTarget, tls: bool, case: &str) {
    let i = fixture(target, tls);
    seed(&i);
    let before = reservations(&i);
    let primary = i.f.remote(NodeId::new(4)).unwrap();
    let _running = serve(primary);
    let admission = i.f.handle.admit_current_route().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        with_scope(&i, &admission, |scope| {
            let held = reservations(&i);
            assert_eq!(held.len(), before.len() + 1);
            if case == "unprepared" {
                return Ok(());
            }
            let route = admission
                .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let mut owner = route
                .prepare_request_stream_introduction_remote(
                    scope,
                    &primary.client,
                    &session,
                    i.precondition(),
                    Some(50_000),
                    deadline(),
                )
                .unwrap();
            if case == "unwind" {
                panic!("request unwind before installation");
            }
            if case == "not-sent" {
                session.test_stream_introduction_install_before_dispatch(false);
                assert!(owner.install().is_err());
                assert_eq!(owner.installation(), Installed::NoAcceptanceObserved);
            }
            if case == "expired" {
                let _clock = crate::clock::test_time_override_guard(owner.test_bounds().1);
                assert!(owner.install().is_err());
                assert_eq!(owner.installation(), Installed::NoAcceptanceObserved);
            }
            let failed = owner.into_publication().err().expect("uninstalled owner");
            assert!(failed
                .error()
                .to_string()
                .contains("confirmed installation"));
            let owner = failed.into_introduction();
            assert_eq!(owner.installation(), Installed::NoAcceptanceObserved);
            drop(owner);
            assert!(
                route
                    .prepare_request_stream_introduction_remote(
                        scope,
                        &primary.client,
                        &session,
                        i.precondition(),
                        None,
                        deadline()
                    )
                    .is_err(),
                "duplicate request custody"
            );
            assert_eq!(reservations(&i), held);
            if case == "callback-error" {
                Err("request error".into())
            } else {
                Ok(())
            }
        })
    }));
    if case == "unwind" {
        assert!(result.is_err());
    } else if case == "callback-error" {
        assert_eq!(result.unwrap().unwrap(), Err("request error".into()));
    } else {
        result.unwrap().unwrap().unwrap();
    }
    assert_eq!(
        reservations(&i),
        before,
        "{case}: release leaked or crossed proof"
    );
    with_pg(&i, |pg| {
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            0
        )
    });
}
#[test]
fn staging_stream_introduction_remote_request_definitive_no_acceptance_releases_put() {
    for tls in [false, true] {
        for case in [
            "unprepared",
            "prepared",
            "callback-error",
            "unwind",
            "not-sent",
            "expired",
        ] {
            release_case(StagingTarget::StreamPut, tls, case);
        }
    }
}
#[test]
fn staging_stream_introduction_remote_request_definitive_no_acceptance_releases_part() {
    for tls in [false, true] {
        for case in [
            "unprepared",
            "prepared",
            "callback-error",
            "unwind",
            "not-sent",
            "expired",
        ] {
            release_case(multipart_target(), tls, case);
        }
    }
}

fn retain_case(target: StagingTarget, tls: bool, case: &str) {
    let i = fixture(target, tls);
    seed(&i);
    let before = reservations(&i);
    let primary = i.f.remote(NodeId::new(4)).unwrap();
    let _running = serve(primary);
    let admission = i.f.handle.admit_current_route().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        with_scope(&i, &admission, |scope| {
            let route = admission
                .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let mut owner = route
                .prepare_request_stream_introduction_remote(
                    scope,
                    &primary.client,
                    &session,
                    i.precondition(),
                    Some(50_000),
                    deadline(),
                )
                .unwrap();
            let id = owner.id();
            let bounds = owner.test_bounds();
            if case == "unwind" {
                session.test_stream_introduction_install_before_dispatch(true);
                owner.install().unwrap();
                unreachable!("dispatch did not unwind");
            }
            if case == "remote-rejection" {
                with_pg(&i, |pg| {
                    pg.conn.execute_batch("CREATE TEMP TRIGGER reject_request_install BEFORE INSERT ON metadata_command_pending_slot BEGIN SELECT RAISE(ABORT, 'request install rejected'); END;").unwrap()
                });
                let error = owner.install().unwrap_err();
                assert!(matches!(error,
                    crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                        StoreError::StorageRpc { detail, .. }
                    ) if detail.as_str().contains("request install rejected")));
            } else if case != "installed" {
                let count = fault_reply(primary, INSTALL, case == "lost-reply");
                assert!(owner.install().is_err());
                assert_eq!(count.load(Ordering::SeqCst), 1);
            } else {
                owner.install().unwrap();
            }
            if case == "installed" {
                assert_eq!(owner.installation(), Installed::Installed);
                // Dropping a publication owner cannot rearm frontend release.
                drop(
                    owner
                        .into_publication()
                        .unwrap_or_else(|e| panic!("{}", e.error())),
                );
            } else {
                assert_eq!(owner.installation(), Installed::Unconfirmed);
                let failure = owner
                    .into_publication()
                    .err()
                    .expect("unconfirmed publication");
                assert!(failure
                    .error()
                    .to_string()
                    .contains("confirmed installation"));
                let mut owner = failure.into_introduction();
                assert_eq!(owner.id(), id);
                assert_eq!(owner.test_bounds(), bounds);
                if case == "retry-not-sent" {
                    session.test_stream_introduction_install_before_dispatch(false);
                    assert!(owner.install().is_err());
                    assert_eq!(owner.installation(), Installed::Unconfirmed);
                }
                if case == "retry-confirmed" {
                    owner.install().unwrap();
                    assert_eq!(owner.installation(), Installed::Installed);
                    let _clock = crate::clock::test_time_override_guard(bounds.1);
                    assert!(owner.install().is_err());
                    assert_eq!(owner.installation(), Installed::Installed);
                }
                drop(owner);
            }
            assert!(route
                .prepare_request_stream_introduction_remote(
                    scope,
                    &primary.client,
                    &session,
                    i.precondition(),
                    None,
                    deadline()
                )
                .is_err());
            Err("request exits with retained custody".into())
        })
    }));
    if case == "unwind" {
        assert!(result.is_err());
    } else {
        assert_eq!(
            result.unwrap().unwrap(),
            Err::<(), _>("request exits with retained custody".into())
        );
    }
    let after = reservations(&i);
    assert_eq!(
        after.len(),
        before.len() + 1,
        "{case}: released uncertain/accepted proof"
    );
    assert!(before.iter().all(|r| after.contains(r)));
}
#[test]
fn staging_stream_introduction_remote_request_uncertain_and_installed_put_proofs_remain() {
    for tls in [false, true] {
        for case in [
            "unwind",
            "remote-rejection",
            "bad-reply",
            "lost-reply",
            "retry-not-sent",
            "retry-confirmed",
            "installed",
        ] {
            retain_case(StagingTarget::StreamPut, tls, case);
        }
    }
}
#[test]
fn staging_stream_introduction_remote_request_uncertain_and_installed_part_proofs_remain() {
    for tls in [false, true] {
        for case in [
            "unwind",
            "remote-rejection",
            "bad-reply",
            "lost-reply",
            "retry-not-sent",
            "retry-confirmed",
            "installed",
        ] {
            retain_case(multipart_target(), tls, case);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_request_preparation_failures_release_unclaimed_proof() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for lost in [false, true] {
                let i = fixture(target.clone(), tls);
                seed(&i);
                let before = reservations(&i);
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let _running = serve(primary);
                let admission = i.f.handle.admit_current_route().unwrap();
                let count = fault_reply(primary, KIND, lost);
                with_scope(&i, &admission, |scope| {
                    let route = admission
                        .complete_fanout_route(
                            i.f.context.id().pg_id(),
                            i.f.context.id().cluster_epoch(),
                        )
                        .unwrap();
                    let session = primary
                        .client
                        .open_complete_fanout_primary(&route, deadline())
                        .unwrap();
                    assert!(route
                        .prepare_request_stream_introduction_remote(
                            scope,
                            &primary.client,
                            &session,
                            i.precondition(),
                            None,
                            deadline()
                        )
                        .is_err());
                    assert!(session
                        .borrow_complete_primary(
                            &primary.client,
                            route.pg_id(),
                            route.epoch(),
                            deadline()
                        )
                        .is_err());
                    assert_eq!(count.load(Ordering::SeqCst), 1);
                    Ok(())
                })
                .unwrap()
                .unwrap();
                assert_eq!(reservations(&i), before);
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_request_foreign_admission_rejects_before_claim_or_rpc() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = fixture(target, false);
        seed(&i);
        let before = reservations(&i);
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let hit = Arc::clone(&count);
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, _| {
                if kind == KIND {
                    hit.fetch_add(1, Ordering::SeqCst);
                }
            }));
        let _running = serve(primary);
        let admission = i.f.handle.admit_current_route().unwrap();
        let foreign = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let foreign_route = foreign
                .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
                .unwrap();
            let foreign_session = primary
                .client
                .open_complete_fanout_primary(&foreign_route, deadline())
                .unwrap();
            let error = foreign_route
                .prepare_request_stream_introduction_remote(
                    scope,
                    &primary.client,
                    &foreign_session,
                    i.precondition(),
                    None,
                    deadline(),
                )
                .err()
                .expect("crossed admission");
            assert!(
                error
                    .to_string()
                    .contains("original admitted primary route"),
                "{error}"
            );
            assert_eq!(count.load(Ordering::SeqCst), 0);
            drop(foreign_session);
            let route = admission
                .complete_fanout_route(i.f.context.id().pg_id(), i.f.context.id().cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let owner = route
                .prepare_request_stream_introduction_remote(
                    scope,
                    &primary.client,
                    &session,
                    i.precondition(),
                    None,
                    deadline(),
                )
                .unwrap();
            assert_eq!(owner.installation(), Installed::NoAcceptanceObserved);
            assert_eq!(
                count.load(Ordering::SeqCst),
                1,
                "failed binding claimed scope"
            );
            Ok(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(reservations(&i), before);
    }
}

#[test]
fn staging_stream_introduction_remote_request_publication_transfers_exact_creation_proof() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let i = fixture_with_remotes(target.clone(), [(4, tls), (0, !tls)]);
            seed(&i);
            let before = reservations(&i);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let held = reservations(&i);
                assert_eq!(held.len(), before.len() + 1);
                let proof = BucketWriteReservationProof::from(
                    held.iter().find(|r| !before.contains(r)).unwrap(),
                );
                assert_eq!(
                    proof.target_context.as_deref(),
                    Some(i.request.key.as_str())
                );
                let route = admission
                    .complete_fanout_route(
                        i.f.context.id().pg_id(),
                        i.f.context.id().cluster_epoch(),
                    )
                    .unwrap();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let mut owner = route
                    .prepare_request_stream_introduction_remote(
                        scope,
                        &primary.client,
                        &session,
                        i.precondition(),
                        Some(50_000),
                        deadline(),
                    )
                    .unwrap();
                owner.install().unwrap();
                let id = owner.id();
                let mut p = owner
                    .into_publication()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                p.publish().unwrap();
                for member in [0, 4, 2, 3, 1] {
                    let member = NodeId::new(member);
                    if let Some(peer) = i.f.remote(member) {
                        p.apply_remote(&peer.client).unwrap();
                    } else {
                        p.apply_embedded_replica(member).unwrap();
                    }
                }
                assert_eq!(p.confirmed_members().unwrap(), 5);
                for member in 0..5 {
                    let node = i.f.node(NodeId::new(member));
                    let pg = node.get_pg(id.pg_id().get()).unwrap();
                    let snapshot = pg.command_build_snapshot().unwrap();
                    let retained = sql::load(&pg.conn, id.pg_id(), &i.request.session_id)
                        .unwrap()
                        .unwrap();
                    let session = pg.get_stream_upload(&i.request.session_id).unwrap();
                    snapshot.finish().unwrap();
                    assert_eq!(retained.subject.id.introduction, id);
                    let resource = StagingBucketResource::capture(
                        &proof,
                        PgId::new(topology().bucket_pg_for(&proof.bucket)),
                    );
                    assert_eq!(
                        retained.resources.creation,
                        if i.upload.is_some() {
                            ResourceResponsibility::ReleaseDue(resource)
                        } else {
                            ResourceResponsibility::Live(resource)
                        }
                    );
                    assert_eq!(
                        retained.resources.finalization,
                        ResourceResponsibility::NoResource
                    );
                    assert_eq!(session.target, i.request.target);
                    assert_eq!(session.encryption, i.request.encryption);
                }
                assert_eq!(
                    reservations(&i),
                    held,
                    "cohort confirmation released creation proof"
                );
                drop(p);
                assert_eq!(
                    reservations(&i),
                    held,
                    "publication Drop released creation proof"
                );
                assert!(route
                    .prepare_request_stream_introduction_remote(
                        scope,
                        &primary.client,
                        &session,
                        i.precondition(),
                        None,
                        deadline()
                    )
                    .is_err());
                Ok(())
            })
            .unwrap()
            .unwrap();
            let after = reservations(&i);
            assert_eq!(
                after.len(),
                before.len() + 1,
                "frontend scope released command-owned proof"
            );
            assert!(
                before.iter().all(|r| after.contains(r)),
                "independent finalizer changed"
            );
        }
    }
}
