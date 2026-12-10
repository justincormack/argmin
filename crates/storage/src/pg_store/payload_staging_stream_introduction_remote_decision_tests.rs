// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Combined read/preparation on real authenticated sockets. Metadata-only
//! specimens: the callback and custody boundaries, not shard encryption.
use super::*;
use crate::node_runtime::pg_store::{
    ApplicationObservation, CompleteTerminalHandoff, PublicationObservation,
    RemoteIntroductionRunError, StreamIntroductionInstallation,
    StreamIntroductionRequestSnapshot as Snapshot, TerminalReservationObservation,
    TerminalSlotRetirementObservation,
};
use std::cell::Cell;
const DECISION: Kind = Kind::StagingStreamIntroductionDecision;

fn put_current(i: &RemoteInputs, marker: bool) -> crate::StoredObject {
    with_pg(i, |pg| {
        if marker {
            pg.put_object_meta(&crate::PutObjectReq::DeleteMarker(
                crate::PutDeleteMarkerReq {
                    bucket: i.request.bucket.clone(),
                    key: i.request.key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("decision-owner"),
                },
            ))
            .unwrap();
        } else {
            pg.put_object_with_segments(
                &crate::PutLiveObjectReq {
                    bucket: i.request.bucket.clone(),
                    key: i.request.key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("decision-owner"),
                    acl_grants: crate::AclGrants::default(),
                    public_read: false,
                    generation_id: crate::GenerationId::MIN,
                    size: 0,
                    etag: crate::ObjectEtag::single_part(42),
                    ec: fresh_capture::template(StagingTarget::StreamPut).windows[0]
                        .geometry
                        .ec,
                    layout: crate::ObjectLayout::Standard,
                    tags: None,
                    metadata_blob: None,
                    system_metadata_blob: None,
                    object_lock: crate::ObjectLockState::default(),
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                &[],
            )
            .unwrap();
        }
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(4)),
            &topology(),
        )
        .unwrap();
        pg.get_object_meta(&i.request.bucket, &i.request.key)
            .unwrap()
    })
}

#[test]
fn staging_stream_introduction_remote_decision_validates_cold_prefix_without_repair() {
    for tls in [false, true] {
        for corrupt in [false, true] {
            let i = fixture(StagingTarget::StreamPut, tls);
            let current = put_current(&i, false);
            seed(&i);
            let id = i.f.context.id();
            with_pg(&i, |pg| {
                if corrupt {
                    assert_eq!(pg.conn.execute(
                        "UPDATE objects SET last_modified = last_modified + 1 WHERE bucket = ?1 AND key = ?2",
                        rusqlite::params![i.request.bucket, i.request.key],
                    ).unwrap(), 1);
                }
                pg.complete_prefix_validation.invalidate();
                assert!(matches!(
                    pg.inspect_complete_settled_prefix(4, id.cluster_epoch(), &topology()),
                    Err(crate::node_runtime::pg_store::CompleteSettledPrefixError::ValidationRequired)
                ));
            });
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let receiver_error = Arc::new(std::sync::Mutex::new(None));
            let recorded = Arc::clone(&receiver_error);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == DECISION {
                        *recorded.lock().unwrap() =
                            rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .err();
                    }
                }));
            let _running = serve(primary);
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                let before = i.f.observe();
                let held = reservations(&i);
                let mut decisions = 0;
                let result = route.prepare_request_stream_introduction_remote_if(scope, &primary.client, &session, None, deadline(), |snapshot| {
                    decisions += 1;
                    assert!(matches!(snapshot, Snapshot::PutObject { current: Some(actual) } if actual == &current));
                    Err::<(), _>("decline cold-prefix decision")
                });
                if corrupt {
                    assert!(result.is_err());
                    let error = receiver_error.lock().unwrap().take().expect("receiver must reject the corrupt prefix");
                    assert!(error.message.contains("metadata state digest mismatch"), "{error:?}");
                    assert_eq!(decisions, 0);
                } else {
                    assert!(matches!(result.unwrap(), Err("decline cold-prefix decision")));
                    assert_eq!(decisions, 1);
                }
                assert!(i.f.observe() == before);
                assert_eq!(reservations(&i), held);
                Ok(())
            }).unwrap().unwrap();
        }
    }
}

#[test]
fn staging_stream_introduction_remote_decision_returns_exact_facts_and_closes_rejected_session() {
    for tls in [false, true] {
        for case in ["absent", "live", "marker", "part"] {
            let i = fixture(
                if case == "part" {
                    multipart_target()
                } else {
                    StagingTarget::StreamPut
                },
                tls,
            );
            let current = match case {
                "live" => Some(put_current(&i, false)),
                "marker" => Some(put_current(&i, true)),
                _ => None,
            };
            seed(&i);
            let before = reservations(&i);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let _running = serve(primary);
            let admission = i.f.handle.admit_current_route().unwrap();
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
                let state = i.f.observe();
                let calls = Cell::new(0);
                let rejected = route
                    .prepare_request_stream_introduction_remote_if(
                        scope,
                        &primary.client,
                        &session,
                        None,
                        deadline(),
                        |snapshot| {
                            calls.set(calls.get() + 1);
                            with_pg(&i, |pg| assert!(pg.conn.is_autocommit()));
                            match snapshot {
                                Snapshot::PutObject { current: actual } => {
                                    assert_eq!(actual, current.as_ref())
                                }
                                Snapshot::UploadPart {
                                    upload,
                                    part_number,
                                } => {
                                    assert_eq!(Some(upload), i.upload.as_ref());
                                    let crate::StreamUploadTarget::UploadPart {
                                        part_number: expected,
                                        ..
                                    } = i.request.target
                                    else {
                                        panic!("part target")
                                    };
                                    assert_eq!(part_number, expected);
                                }
                            }
                            Err::<(), _>("logical rejection")
                        },
                    )
                    .unwrap();
                assert!(matches!(rejected, Err("logical rejection")));
                assert_eq!(calls.get(), 1);
                assert!(
                    session
                        .borrow_complete_primary(
                            &primary.client,
                            route.pg_id(),
                            route.epoch(),
                            deadline()
                        )
                        .is_err(),
                    "rejection retained a reusable parked session"
                );
                assert_eq!(i.f.observe(), state);
                // No accepted custody exists: a new attempt can use the same
                // request scope, but cannot reuse the poisoned connection.
                let retry = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let (owner, value) = route
                    .prepare_request_stream_introduction_remote_if(
                        scope,
                        &primary.client,
                        &retry,
                        None,
                        deadline(),
                        |_| Ok::<_, &str>(17),
                    )
                    .unwrap()
                    .unwrap();
                assert_eq!(value, 17);
                assert_eq!(owner.installation(), Installed::NoAcceptanceObserved);
                drop(owner);
                assert_eq!(i.f.observe(), state);
                Ok(())
            })
            .unwrap()
            .unwrap();
            assert_eq!(reservations(&i), before);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_decision_finish_retries_without_another_decision() {
    finish_retry_matrix(FinishPhase::Witness, FinishRetryCase::Resume);
}

#[test]
fn staging_stream_introduction_remote_decision_finish_classifies_installation() {
    for case in [FinishRetryCase::Resume, FinishRetryCase::Integrity] {
        finish_retry_matrix(FinishPhase::Installation, case);
    }
}

#[test]
fn staging_stream_introduction_remote_decision_finish_classifies_publication() {
    for case in [FinishRetryCase::Resume, FinishRetryCase::Integrity] {
        finish_retry_matrix(FinishPhase::Publication, case);
    }
}

#[test]
fn staging_stream_introduction_remote_decision_finish_classifies_retirement() {
    for case in [FinishRetryCase::Resume, FinishRetryCase::Integrity] {
        finish_retry_matrix(FinishPhase::Retirement, case);
    }
}

#[test]
fn staging_stream_introduction_remote_decision_finish_stops_on_apply_integrity_failure() {
    finish_retry_matrix(FinishPhase::Witness, FinishRetryCase::Integrity);
    finish_retry_matrix(FinishPhase::Primary, FinishRetryCase::Integrity);
}

#[test]
fn staging_stream_introduction_remote_decision_finish_stops_on_window_confirmation() {
    finish_retry_matrix(FinishPhase::Confirmation, FinishRetryCase::Integrity);
}

#[test]
fn staging_stream_introduction_remote_decision_finish_stops_after_two_retries() {
    finish_retry_matrix(FinishPhase::Retirement, FinishRetryCase::Exhaust);
}

#[test]
fn staging_stream_introduction_remote_decision_finish_rechecks_cutoff_after_backoff() {
    finish_retry_matrix(FinishPhase::Installation, FinishRetryCase::Expire);
}

#[test]
fn staging_stream_introduction_remote_decision_finish_classifies_release() {
    for case in [
        FinishRetryCase::Resume,
        FinishRetryCase::Integrity,
        FinishRetryCase::Exhaust,
    ] {
        finish_retry_matrix(FinishPhase::Release, case);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FinishPhase {
    Installation,
    Publication,
    Witness,
    Primary,
    Release,
    Retirement,
    Confirmation,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FinishRetryCase {
    Resume,
    Integrity,
    Exhaust,
    Expire,
}

fn finish_retry_matrix(fault: FinishPhase, case: FinishRetryCase) {
    use FinishPhase as Phase;
    struct DecisionValue(u8);
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let part = target != StagingTarget::StreamPut;
        if fault == Phase::Release && !part {
            continue;
        }
        for tls in [false, true] {
            let i = fixture_with_remotes(target.clone(), [(4, tls), (0, !tls)]);
            for peer in &i.f.remote {
                peer.server.test_install_window_receiver_peers(
                    i.f.remote.iter().map(|p| (p.node, p.client.test_execution_endpoint().clone())).collect(),
                    crate::node_runtime::pg_store::payload_staging::tests::complete_log_rpc::window_receiver_auth_for(i.f.context.id().cluster_epoch(), peer.node.as_u32()),
                );
            }
            seed(&i);
            let before = reservations(&i);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let witness = i.f.remote(NodeId::new(0)).unwrap();
            let dispatches = Arc::new(std::array::from_fn::<
                _,
                { Phase::Confirmation as usize + 1 },
                _,
            >(|_| AtomicUsize::new(0)));
            let code = if case == FinishRetryCase::Integrity {
                rpc::StorageRpcErrorCode::MetadataCommandIntegrity
            } else {
                rpc::StorageRpcErrorCode::MetadataCommandMutationUncertain
            };
            let selected = fault as usize;
            let requires_phase = |phase| part || phase != Phase::Release as usize;
            let captured_command = Arc::new(std::sync::Mutex::new(None));
            for (peer, is_primary) in [(primary, true), (witness, false)] {
                let dispatches = Arc::clone(&dispatches);
                let captured_command = Arc::clone(&captured_command);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        let phase = match kind {
                            DECISION if is_primary => {
                                let bytes = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                                let command = rpc::complete_stream_introduction_decision::test_prepared_command(&bytes);
                                assert!(captured_command.lock().unwrap().replace(checksum::sha256::digest(command.command)).is_none());
                                return;
                            }
                            Kind::StagingStreamIntroductionInstall => Phase::Installation,
                            Kind::MetadataCommandPublicationStart => Phase::Publication,
                            Kind::MetadataCommandApplyAndRecord if !is_primary => Phase::Witness,
                            Kind::MetadataCommandApplyAndRecord => Phase::Primary,
                            Kind::MetadataCommandPendingSlotRemove => Phase::Retirement,
                            Kind::MetadataCommandReplicaState if is_primary
                                && dispatches[Phase::Retirement as usize].load(Ordering::SeqCst) != 0 => Phase::Confirmation,
                            _ => return,
                        } as usize;
                        let attempt = dispatches[phase].fetch_add(1, Ordering::SeqCst);
                        if phase == selected && (attempt == 0 || case == FinishRetryCase::Exhaust) {
                            assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .is_ok());
                            frame.payload = rpc::encode_storage_rpc_error_response(
                                &rpc::StorageRpcErrorResponse {
                                    code,
                                    message: "typed waiting introduction reply fault".into(),
                                },
                            )
                            .unwrap();
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
            }
            let counts = || dispatches.each_ref().map(|n| n.load(Ordering::SeqCst));
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let mut stopped_subject = None;
            let recovery = with_scope(&i, &admission, |scope| {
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
                let calls = Cell::new(0);
                let replicas = vec![i.f.remote(NodeId::new(0)).unwrap().client.as_ref()];
                let before_iteration = i.f.observe();
                let rejected = route
                    .prepare_remote_stream_introduction_iteration(
                        scope,
                        (&primary.client, &session),
                        &[],
                        None,
                        |_| -> Result<(), &str> {
                            panic!("a missing replica must not run the decision")
                        },
                    )
                    .err()
                    .expect("missing replica");
                assert!(rejected
                    .into_retry()
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("exactly its remote replica clients"));
                assert!(i.f.observe() == before_iteration);
                assert_eq!(scope.test_contender_attempts(), 0);
                let owner = route
                    .prepare_remote_stream_introduction_iteration(
                        scope,
                        (&primary.client, &session),
                        &replicas,
                        None,
                        |_| {
                            calls.set(calls.get() + 1);
                            Ok::<_, &str>(DecisionValue(23))
                        },
                    )
                    .unwrap_or_else(|failure| match failure.into_retry() {
                        Ok(retry) => panic!("{}", retry.error()),
                        Err(error) => panic!("{error}"),
                    })
                    .unwrap();
                assert!(i.f.observe() == before_iteration);
                let id = owner.id();
                let (_, cutoff) = owner.test_bounds();
                let held = reservations(&i);
                let exact_proof = held.iter().find(|record| !before.contains(record)).unwrap().clone();
                let finish_with_fault = || {
                    let failed = owner.finish().err().expect("failed introduction reply");
                    let scoped: RemoteIntroductionRunError<'_, '_, '_, (), _> =
                        RemoteIntroductionRunError::Finish(failed);
                    let Err(scoped) = scoped.into_request_failure() else {
                        panic!("retryable owner must not detach before policy stops");
                    };
                    let RemoteIntroductionRunError::Finish(failed) = *scoped else { unreachable!() };
                    if fault == Phase::Confirmation {
                        assert!(failed.test_retry_cause().is_none());
                        assert!(failed.error().to_string().starts_with("remote stream introduction confirmation:"));
                    } else {
                        assert!(matches!(failed.test_retry_cause(), Some(StoreError::StorageRpc { failure, detail, .. })
                            if *failure == code && detail.as_str() == "typed waiting introduction reply fault"), "{:?}", failed.error());
                    }
                    assert_eq!(
                        counts(),
                        std::array::from_fn(|phase| usize::from(phase <= selected && requires_phase(phase)))
                    );
                    assert_eq!(calls.get(), 1);
                    let retained_owners = || {
                        (0..5).map(|member| {
                            let node = i.f.node(NodeId::new(member));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            let snapshot = pg.command_build_snapshot().unwrap();
                            let retained = crate::node_runtime::pg_store::payload_staging::sql::load(
                                &pg.conn, id.pg_id(), &i.request.session_id,
                            ).unwrap().expect("applied replica must retain the waiting owner");
                            assert_eq!(retained.subject.id.introduction, id);
                            assert_eq!(pg.get_stream_upload(&i.request.session_id).unwrap().target, i.request.target);
                            snapshot.finish().unwrap();
                            retained
                        }).collect::<Vec<_>>()
                    };
                    let release_owners = (fault == Phase::Release).then(|| {
                        assert!(failed.error().to_string().starts_with("remote stream introduction creation release:"));
                        assert_eq!(held.len(), before.len() + 1);
                        assert_eq!(reservations(&i), before, "only the creation proof is released");
                        with_pg(&i, |pg| {
                            let pending = complete_pending::observe(pg);
                            let [slot] = pending[0].as_slice() else { panic!("one retained pending slot") };
                            assert!(slot.starts_with(&format!("{}:{}:{}:", id.cluster_epoch().get(), id.pg_id().get(), id.log_index().get())));
                        });
                        let owners = retained_owners();
                        assert!(owners.iter().all(|owner| owner == &owners[0]));
                        owners
                    });
                    if case != FinishRetryCase::Resume {
                        let before_stop = i.f.observe();
                        let before_proofs = reservations(&i);
                        let mut expected = counts();
                        let (failed, reason) = match case {
                            FinishRetryCase::Integrity => (
                                failed.test_retry_with_wait(|_| panic!("integrity failure cannot wait"))
                                    .err().expect("integrity failure stops"),
                                "not an exact transient failure",
                            ),
                            FinishRetryCase::Exhaust => {
                                let mut failed = failed;
                                for millis in [2, 4] {
                                    failed = failed.test_retry_with_wait(|delay| assert_eq!(delay.as_millis(), millis))
                                        .err().expect("phase remains unconfirmed");
                                    assert!(failed.retry_stop().is_none());
                                    expected[selected] += 1;
                                    assert_eq!(counts(), expected);
                                }
                                (failed.test_retry_with_wait(|_| panic!("exhausted retry cannot wait"))
                                    .err().expect("retry budget stops"), "retry budget exhausted")
                            }
                            FinishRetryCase::Expire => {
                                let mut clock = None;
                                let failed = failed.test_retry_with_wait(|delay| {
                                    assert_eq!(delay.as_millis(), 2);
                                    clock = Some(crate::clock::test_time_override_guard(cutoff));
                                }).err().expect("cutoff elapsed");
                                drop(clock);
                                (failed, "lost its original authority")
                            }
                            FinishRetryCase::Resume => unreachable!(),
                        };
                        assert!(failed.retry_stop().unwrap().to_string().contains(reason));
                        let failed = failed
                            .test_retry_with_wait(|_| panic!("stopped retry cannot wait"))
                            .err()
                            .expect("stop is sticky");
                        assert!(failed.retry_stop().is_some());
                        let recovery = failed.into_recovery().ok().expect("stopped introduction must retain recovery");
                        assert_eq!(calls.get(), 1);
                        assert_eq!(counts(), expected);
                        assert!(i.f.observe() == before_stop);
                        assert_eq!(reservations(&i), before_proofs);
                        stopped_subject = Some((id, exact_proof));
                        return Ok(Some(recovery));
                    }
                    let (window, DecisionValue(value)) = failed
                        .test_retry_with_wait(|delay| assert_eq!(delay.as_millis(), 2))
                        .unwrap_or_else(|e| panic!("{}; stop {:?}", e.error(), e.retry_stop()));
                    assert_eq!(value, 23);
                    assert_eq!(window.id(), id);
                    assert_eq!(
                        window.observation().prefix.applied_log_index,
                        id.log_index().get()
                    );
                    assert_eq!(calls.get(), 1);
                    assert_eq!(
                        counts(),
                        std::array::from_fn(|phase| usize::from(requires_phase(phase)) + usize::from(phase == selected))
                    );
                    if let Some(release_owners) = release_owners {
                        assert_eq!(retained_owners(), release_owners);
                    }
                    assert_eq!(
                        reservations(&i),
                        if i.upload.is_some() {
                            before.clone()
                        } else {
                            held
                        }
                    );
                    with_pg(&i, |pg| {
                        assert_eq!(
                            pg.conn
                                .query_row(
                                    "SELECT COUNT(*) FROM metadata_command_pending_slot",
                                    [],
                                    |r| r.get::<_, u64>(0)
                                )
                                .unwrap(),
                            0
                        )
                    });
                    Ok(None)
                };
                let release_dispatches = Arc::clone(&dispatches);
                CompleteTerminalHandoff::test_with_after_reservation_release(
                    move |actual| {
                        assert_eq!(actual, id);
                        let attempt = release_dispatches[Phase::Release as usize]
                            .fetch_add(1, Ordering::SeqCst);
                        if fault == Phase::Release && (attempt == 0 || case == FinishRetryCase::Exhaust) {
                            return Err(StoreError::StorageRpc {
                                node_id: 4,
                                operation: "bucket write reservation release",
                                failure: code,
                                detail: crate::StorageNodeFailureDetail::new(
                                    "typed waiting introduction reply fault",
                                ),
                            });
                        }
                        Ok(())
                    },
                    finish_with_fault,
                )
            })
            .unwrap()
            .unwrap();
            drop(admission);
            let Some(recovery) = recovery else {
                continue;
            };
            let (id, exact_proof) = stopped_subject.unwrap();
            let digest = captured_command.lock().unwrap().unwrap();
            assert!(recovery.matches_command(id, digest));
            assert!(recovery.matches_reservation(&exact_proof));
            assert!(before
                .iter()
                .all(|record| !recovery.matches_reservation(record)));
            assert_eq!(
                recovery.installation(),
                if fault == Phase::Installation {
                    StreamIntroductionInstallation::Unconfirmed
                } else {
                    StreamIntroductionInstallation::Installed
                }
            );
            assert_eq!(
                recovery.publication(),
                match fault {
                    Phase::Installation => None,
                    Phase::Publication => Some(PublicationObservation::Unconfirmed),
                    _ => Some(PublicationObservation::MarkerConfirmed),
                }
            );
            for node in 0..5 {
                let expected = match fault {
                    Phase::Publication => Some(ApplicationObservation::NoAttemptObserved),
                    Phase::Witness if node == 0 => Some(ApplicationObservation::Unconfirmed),
                    Phase::Primary if node == 0 => Some(ApplicationObservation::Applied),
                    Phase::Primary if node == 4 => Some(ApplicationObservation::Unconfirmed),
                    Phase::Witness | Phase::Primary => {
                        Some(ApplicationObservation::NoAttemptObserved)
                    }
                    _ => None,
                };
                assert_eq!(
                    recovery.application(NodeId::new(node)),
                    expected,
                    "node {node}"
                );
            }
            assert_eq!(recovery.application(NodeId::new(99)), None);
            let release = if part {
                TerminalReservationObservation::Released
            } else {
                TerminalReservationObservation::NotRequired
            };
            assert_eq!(
                recovery.terminal_progress(),
                match fault {
                    Phase::Release => Some((
                        TerminalReservationObservation::Unconfirmed,
                        TerminalSlotRetirementObservation::NoAttemptObserved,
                    )),
                    Phase::Retirement =>
                        Some((release, TerminalSlotRetirementObservation::Unconfirmed)),
                    Phase::Confirmation =>
                        Some((release, TerminalSlotRetirementObservation::Retired)),
                    _ => None,
                }
            );
            if fault as usize >= Phase::Release as usize && part {
                assert!(reservations(&i)
                    .iter()
                    .all(|record| !recovery.matches_reservation(record)));
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_decision_bad_or_lost_reply_never_claims_scope() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for field in ["lost", "outer", "facts", "command", "expired"] {
                let i = fixture(target.clone(), tls);
                seed(&i);
                let before = reservations(&i);
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&calls);
                primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind != DECISION { return; }
                    count.fetch_add(1, Ordering::SeqCst);
                    if field == "lost" {
                        crate::node_runtime::server::StorageNodeServer::test_lose_stream_introduction_reply();
                        return;
                    }
                    let mut bytes = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                    let snapshot_len = u32::from_le_bytes(bytes[38..42].try_into().unwrap()) as usize;
                    let inner = 42 + snapshot_len + 4;
                    match field {
                        "outer" => bytes[6] ^= 1,
                        "facts" => bytes[42] = 0, // forbidden unchecked facts
                        "command" => *bytes.last_mut().unwrap() ^= 1,
                        "expired" => bytes[inner + 70..inner + 78].copy_from_slice(&1u64.to_le_bytes()),
                        _ => unreachable!(),
                    }
                    frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                }));
                let _running = serve(primary);
                let admission = i.f.handle.admit_current_route().unwrap();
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
                    let state = i.f.observe();
                    for _ in 0..2 {
                        assert!(route
                            .prepare_request_stream_introduction_remote_if(
                                scope,
                                &primary.client,
                                &session,
                                None,
                                deadline(),
                                |_| -> Result<(), &str> {
                                    panic!("invalid reply reached decision")
                                }
                            )
                            .is_err());
                    }
                    assert_eq!(
                        calls.load(Ordering::SeqCst),
                        1,
                        "{field}: reusable failed preparation"
                    );
                    assert_eq!(i.f.observe(), state);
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
fn staging_stream_introduction_remote_decision_expiry_or_unwind_closes_session_before_claim() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for unwind in [false, true] {
                let i = fixture(target.clone(), tls);
                seed(&i);
                let before = reservations(&i);
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let _running = serve(primary);
                let admission = i.f.handle.admit_current_route().unwrap();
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
                    let state = i.f.observe();
                    let calls = Cell::new(0);
                    let mut clock = None;
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        route
                            .prepare_request_stream_introduction_remote_if(
                                scope,
                                &primary.client,
                                &session,
                                None,
                                deadline(),
                                |_| {
                                    calls.set(calls.get() + 1);
                                    if unwind {
                                        panic!("decision unwind");
                                    }
                                    clock = Some(crate::clock::test_time_override_guard(u64::MAX));
                                    Ok::<_, &str>(())
                                },
                            )
                            .map(|_| ())
                    }));
                    if unwind {
                        assert!(result.is_err());
                    } else {
                        assert!(result.unwrap().is_err());
                    }
                    drop(clock);
                    assert_eq!(calls.get(), 1);
                    assert!(session
                        .borrow_complete_primary(
                            &primary.client,
                            route.pg_id(),
                            route.epoch(),
                            deadline()
                        )
                        .is_err());
                    assert_eq!(i.f.observe(), state);
                    Ok(())
                })
                .unwrap()
                .unwrap();
                assert_eq!(reservations(&i), before);
            }
        }
    }
}
