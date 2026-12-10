// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Continue a successful waiting introduction after a remote payload contender.
use super::*;
use crate::cluster::StreamIntroductionScopeExit;
use crate::node_runtime::pg_store::payload_staging::RemoteIntroductionRequestFailure as RequestFailure;
use crate::node_runtime::pg_store::{
    RemoteIntroductionRunError as RunError, StreamIntroductionRequestSnapshot as Snapshot,
};
use crate::storage_rpc::StorageRpcMessageKind as Kind;

#[path = "payload_staging_stream_introduction_remote_retry_phase_tests.rs"]
mod retry_phases;

#[derive(Clone, Copy, PartialEq, Eq)]
enum RetryCase {
    Converge,
    Exhaust,
    ExpireDuringWait,
    NonTransient,
    Drive,
    DriveContenderExhaust,
    DriveWaitingStop,
    DriveDecline,
}

#[test]
fn staging_stream_introduction_remote_handoff_put_after_multipart_overwrite() {
    run(false, RetryCase::Converge);
}

#[test]
fn staging_stream_introduction_remote_handoff_part_after_same_upload_replacement() {
    run(true, RetryCase::Converge);
}

#[test]
fn staging_stream_introduction_remote_handoff_stops_retry_without_losing_custody() {
    for case in [
        RetryCase::Exhaust,
        RetryCase::ExpireDuringWait,
        RetryCase::NonTransient,
    ] {
        run(false, case);
    }
}

#[test]
fn staging_stream_introduction_remote_handoff_driver_runs_both_retries_then_allocates() {
    for part in [false, true] {
        run(part, RetryCase::Drive);
    }
}

#[test]
fn staging_stream_introduction_remote_handoff_driver_returns_stopped_owner() {
    run(false, RetryCase::DriveContenderExhaust);
    run(true, RetryCase::DriveContenderExhaust);
    run(true, RetryCase::DriveWaitingStop);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WaitingReleaseFault {
    None,
    BeforeDelete,
    LostReply,
}

#[test]
fn staging_stream_introduction_remote_handoff_keeps_unconfirmed_waiting_release() {
    for fault in [
        WaitingReleaseFault::BeforeDelete,
        WaitingReleaseFault::LostReply,
    ] {
        run_with_waiting_release_fault(true, RetryCase::DriveContenderExhaust, fault);
    }
}

#[test]
fn staging_stream_introduction_remote_handoff_driver_preserves_logical_rejection() {
    run(false, RetryCase::DriveDecline);
}

fn run(part: bool, case: RetryCase) {
    run_with_waiting_release_fault(part, case, WaitingReleaseFault::None);
}

fn run_with_waiting_release_fault(part: bool, case: RetryCase, release_fault: WaitingReleaseFault) {
    for tls in [false, true] {
        let target = if part {
            multipart_target()
        } else {
            StagingTarget::StreamPut
        };
        let fixture = if part {
            PhysicalSource::PartReplacement
        } else {
            PhysicalSource::CompletionMultipartOverwrite
        };
        let (mut i, contender) =
            physical_inputs_with_endpoints(target, [(4, tls), (0, !tls)], fixture, true);
        let unrelated_upload = i.upload.clone();
        let (command, contender_proof, winner) = match &contender {
            Physical::Completion(source) => {
                (source.command(), source.proof(), Some(source.expected()))
            }
            Physical::PartPublication(source) => {
                let upload = source.bind_waiter(&mut i.request, true);
                assert_ne!(
                    unrelated_upload.as_ref().unwrap().upload_id,
                    upload.upload_id
                );
                i.upload = Some(upload);
                let MetadataCommandPayload::CommitStreamPart(part) = source.command().payload()
                else {
                    unreachable!()
                };
                assert!(
                    matches!(&i.request.target, crate::StreamUploadTarget::UploadPart { upload_id, part_number }
                    if upload_id == &part.upload.upload_id && *part_number == part.part.part_number + 1)
                );
                (source.command(), source.proof(), None)
            }
            _ => unreachable!(),
        };
        let contender_id = command.id();
        let previous = with_pg(&i, |pg| {
            pg.get_object_meta(&i.request.bucket, &i.request.key).ok()
        });
        if let Some(winner) = &winner {
            assert!(previous.is_some());
            assert_ne!(previous.as_ref(), Some(winner));
        }
        remote_reservation::acquire_contender_proof(&i, &contender_proof);
        let contender_digest = with_pg(&i, |pg| {
            let context =
                ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
            let digest = checksum::sha256::digest(context.encode_command().unwrap().bytes());
            complete_pending::install(&mut context.into_submission(), pg).unwrap();
            digest
        });
        for peer in &i.f.remote {
            peer.server.test_install_window_receiver_peers(
                i.f.remote.iter().map(|p| (p.node, p.client.test_execution_endpoint().clone())).collect(),
                crate::node_runtime::pg_store::payload_staging::tests::complete_log_rpc::window_receiver_auth_for(contender_id.cluster_epoch(), peer.node.as_u32()),
            );
        }
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let witness = i.f.remote(NodeId::new(0)).unwrap();
        let retirement = Arc::new(AtomicUsize::new(0));
        let replies = Arc::clone(&retirement);
        let precursor_rpcs = Arc::new([
            AtomicUsize::new(0),
            AtomicUsize::new(0),
            AtomicUsize::new(0),
        ]);
        let observed = Arc::clone(&precursor_rpcs);
        let precursor_counts =
            || std::array::from_fn::<_, 3, _>(|index| precursor_rpcs[index].load(Ordering::SeqCst));
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                let index = match kind {
                    Kind::StagingStreamIntroductionContender => Some(0),
                    Kind::MetadataCommandPublicationStart => Some(1),
                    Kind::MetadataCommandApplyAndRecord => Some(2),
                    _ => None,
                };
                if let Some(index) = index {
                    observed[index].fetch_add(1, Ordering::SeqCst);
                }
                if kind == Kind::MetadataCommandPendingSlotRemove {
                    let attempt = replies.fetch_add(1, Ordering::SeqCst);
                    if attempt != 0
                        && !matches!(case, RetryCase::Exhaust | RetryCase::DriveContenderExhaust)
                    {
                        return;
                    }
                    assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                        .unwrap()
                        .is_ok());
                    frame.payload =
                        rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                            code: if case == RetryCase::NonTransient {
                                rpc::StorageRpcErrorCode::MetadataCommandIntegrity
                            } else {
                                rpc::StorageRpcErrorCode::MetadataCommandMutationUncertain
                            },
                            message: "retirement reply fault".into(),
                        })
                        .unwrap();
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                        .unwrap();
                }
            }));
        let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
        let admission = i.f.handle.admit_current_route().unwrap();
        let shadows = i.f.shadows();
        let mut waiting_record = None;
        let bucket_pg = PgId::new(topology().bucket_pg_for(&i.request.bucket));
        let bucket_primary = i.f.map.pg_route(bucket_pg).unwrap().primary_node_id();
        let bucket_node = i.f.node(bucket_primary);
        let release_calls = Arc::new(AtomicUsize::new(0));
        let action =
            |scope: &mut crate::cluster::StreamIntroductionScope<'_>| -> Result<_, String> {
                let route = admission
                    .complete_fanout_route(contender_id.pg_id(), contender_id.cluster_epoch())
                    .unwrap();
                let waiting_proof = scope.introduction_subject_remote(&route).unwrap().1.clone();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let replicas = [&*witness.client];
                let require_contender = |member, applied| match &contender {
                    Physical::Completion(source) => source.require(&i.f, member, applied),
                    Physical::PartPublication(source) => source.require(&i.f, member, applied),
                    _ => unreachable!(),
                };
                for member in 0..5 {
                    require_contender(member, false);
                }
                let held = reservations(&i);
                let drained: Vec<_> = held
                    .iter()
                    .filter(|r| !contender_proof.matches_record(r))
                    .cloned()
                    .collect();
                assert_eq!(drained.len() + 1, held.len());
                assert!(drained.iter().any(|r| waiting_proof.matches_record(r)));
                let (deadline, cutoff) = scope.contender_bounds();
                let decisions = std::cell::Cell::new(0);
                let cleanup_after = Some(crate::clock::current_time_millis() + 50_000);
                let check_decision = |snapshot: Snapshot<'_>| {
                    decisions.set(decisions.get() + 1);
                    match snapshot {
                        Snapshot::PutObject { current } => {
                            assert!(!part);
                            assert_eq!(current, winner.as_ref());
                        }
                        Snapshot::UploadPart {
                            upload,
                            part_number,
                        } => {
                            assert!(part);
                            assert_eq!(Some(upload), i.upload.as_ref());
                            assert!(
                                matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if part_number == expected)
                            );
                        }
                    }
                    Ok::<_, &str>(cleanup_after)
                };
                let (window, value, apply) = if matches!(
                    case,
                    RetryCase::Drive
                        | RetryCase::DriveContenderExhaust
                        | RetryCase::DriveWaitingStop
                        | RetryCase::DriveDecline
                ) {
                    let apply = std::cell::OnceCell::new();
                    let result = route.run_remote_stream_introduction_iteration(
                        scope,
                        (&primary.client, &session),
                        &replicas,
                        cleanup_after,
                        |snapshot| {
                            let value = check_decision(snapshot)?;
                            assert_eq!(precursor_counts(), [1, 1, 1]);
                            assert_eq!(retirement.load(Ordering::SeqCst), 2);
                            assert_eq!(slot_count(&i), 0);
                            assert_eq!(reservations(&i), drained);
                            if case == RetryCase::DriveDecline {
                                return Err("waiting request declines the winner");
                            }
                            assert!(apply
                                .set(fault_apply(witness, case == RetryCase::Drive))
                                .is_ok());
                            Ok::<_, &str>(value)
                        },
                    );
                    match result {
                        Ok(Ok((window, value))) => {
                            assert!(case == RetryCase::Drive);
                            (
                                window,
                                value,
                                Arc::clone(apply.get().expect("waiting apply counter")),
                            )
                        }
                        Ok(Err(error)) => {
                            assert!(case == RetryCase::DriveDecline);
                            assert_eq!(error, "waiting request declines the winner");
                            assert_eq!(decisions.get(), 1);
                            assert!(apply.get().is_none());
                            assert_eq!(precursor_counts(), [1, 1, 1]);
                            assert_eq!(retirement.load(Ordering::SeqCst), 2);
                            assert_eq!(slot_count(&i), 0);
                            assert_eq!(reservations(&i), drained);
                            assert!(session
                                .borrow_complete_primary(
                                    &primary.client,
                                    route.pg_id(),
                                    route.epoch(),
                                    deadline
                                )
                                .is_err());
                            for member in 0..5 {
                                require_contender(member, true);
                                let node = i.f.node(NodeId::new(member));
                                let pg = node.get_pg(contender_id.pg_id().get()).unwrap();
                                assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                            }
                            return Ok((
                                drained
                                    .into_iter()
                                    .filter(|row| !waiting_proof.matches_record(row))
                                    .collect::<Vec<_>>(),
                                None,
                            ));
                        }
                        Err(run_error @ RunError::Preparation(_)) => {
                            assert!(case == RetryCase::DriveContenderExhaust);
                            let RequestFailure::Contender(detached) = run_error
                                .into_request_failure()
                                .ok()
                                .expect("policy-stopped contender can detach")
                            else {
                                panic!("must retain the older contender");
                            };
                            assert!(detached
                                .retry_stop()
                                .to_string()
                                .contains("budget exhausted"));
                            assert!(apply.get().is_none());
                            assert_eq!(decisions.get(), 0);
                            assert_eq!(precursor_counts(), [1, 1, 1]);
                            assert_eq!(retirement.load(Ordering::SeqCst), 3);
                            assert_eq!(slot_count(&i), 0);
                            assert_eq!(reservations(&i), drained);
                            for member in 0..5 {
                                require_contender(member, true);
                            }
                            if release_fault != WaitingReleaseFault::None {
                                waiting_record = Some(
                                    drained
                                        .iter()
                                        .find(|row| waiting_proof.matches_record(row))
                                        .unwrap()
                                        .clone(),
                                );
                                if release_fault == WaitingReleaseFault::BeforeDelete {
                                    bucket_node.get_pg(bucket_pg.get()).unwrap().conn.execute_batch(
                                    "CREATE TEMP TRIGGER reject_waiting_release BEFORE DELETE ON bucket_write_reservations
                                     BEGIN SELECT RAISE(ABORT, 'waiting creation release blocked'); END;"
                                ).unwrap();
                                }
                                let replies = Arc::clone(&release_calls);
                                i.f.remote(bucket_primary).unwrap().server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                if kind != Kind::ProofRelease { return; }
                                let attempt = replies.fetch_add(1, Ordering::SeqCst);
                                if release_fault == WaitingReleaseFault::LostReply && attempt == 0 {
                                    assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                    crate::node_runtime::server::StorageNodeServer::test_lose_proof_release_reply();
                                }
                            }));
                            }
                            return Ok((
                                drained
                                    .into_iter()
                                    .filter(|row| !waiting_proof.matches_record(row))
                                    .collect(),
                                Some(detached),
                            ));
                        }
                        Err(RunError::Finish(stopped)) => {
                            assert!(case == RetryCase::DriveWaitingStop);
                            assert!(stopped
                                .retry_stop()
                                .unwrap()
                                .to_string()
                                .contains("not an exact transient failure"));
                            assert_eq!(decisions.get(), 1);
                            assert_eq!(apply.get().unwrap().load(Ordering::SeqCst), 1);
                            assert_eq!(precursor_counts(), [1, 2, 1]);
                            assert_eq!(retirement.load(Ordering::SeqCst), 2);
                            assert_eq!(slot_count(&i), 1);
                            assert_eq!(reservations(&i), drained);
                            for member in 0..5 {
                                require_contender(member, true);
                                let node = i.f.node(NodeId::new(member));
                                let pg = node.get_pg(contender_id.pg_id().get()).unwrap();
                                assert_eq!(
                                    pg.get_stream_upload(&i.request.session_id).is_ok(),
                                    member == 0
                                );
                            }
                            let retained = i.f.observe();
                            drop(stopped);
                            assert!(i.f.observe() == retained);
                            return Ok((drained, None));
                        }
                    }
                } else {
                    let failure = route
                        .prepare_remote_stream_introduction_iteration(
                            scope,
                            (&primary.client, &session),
                            &replicas,
                            cleanup_after,
                            check_decision,
                        )
                        .err()
                        .expect("lost contender retirement reply");
                    let retry = failure
                        .into_retry()
                        .unwrap_or_else(|error| panic!("{error}"))
                        .into_recovery()
                        .err()
                        .expect("contender still owns its retry");
                    assert!(retry
                        .error()
                        .to_string()
                        .contains("complete retirement unconfirmed"));
                    assert_eq!(decisions.get(), 0);
                    assert_eq!(precursor_counts(), [1, 1, 1]);
                    assert_eq!(retirement.load(Ordering::SeqCst), 1);
                    assert_eq!(slot_count(&i), 0);
                    assert_eq!(reservations(&i), drained);
                    let before_retry = i.f.observe();
                    if case != RetryCase::Converge {
                        let retry = match case {
                            RetryCase::Exhaust => {
                                let mut retry = retry;
                                for millis in [2, 4] {
                                    retry = retry
                                        .test_retry_with_wait(|delay| {
                                            assert_eq!(
                                                delay,
                                                std::time::Duration::from_millis(millis)
                                            )
                                        })
                                        .err()
                                        .expect("retirement remains unconfirmed")
                                        .into_retry()
                                        .ok()
                                        .unwrap();
                                    assert!(retry.retry_stop().is_none());
                                }
                                retry
                                    .test_retry_with_wait(|_| panic!("budget is exhausted"))
                                    .err()
                                    .expect("retry cap")
                                    .into_retry()
                                    .ok()
                                    .unwrap()
                            }
                            RetryCase::ExpireDuringWait => {
                                let mut clock = None;
                                let retry = retry
                                    .test_retry_with_wait(|delay| {
                                        assert_eq!(delay, std::time::Duration::from_millis(2));
                                        clock = Some(crate::clock::test_time_override_guard(
                                            cutoff.portable_wall_valid_until_ms,
                                        ));
                                    })
                                    .err()
                                    .expect("expired during backoff")
                                    .into_retry()
                                    .ok()
                                    .unwrap();
                                drop(clock);
                                retry
                            }
                            RetryCase::NonTransient => retry
                                .test_retry_with_wait(|_| {
                                    panic!("integrity failure is not transient")
                                })
                                .err()
                                .expect("retirement integrity failure")
                                .into_retry()
                                .ok()
                                .unwrap(),
                            _ => unreachable!(),
                        };
                        let reason = match case {
                            RetryCase::Exhaust => "retry budget exhausted",
                            RetryCase::ExpireDuringWait => "lost its original authority",
                            RetryCase::NonTransient => "not an exact transient failure",
                            _ => unreachable!(),
                        };
                        assert!(retry.retry_stop().unwrap().to_string().contains(reason));
                        let stopped = retry
                            .test_retry_with_wait(|_| panic!("a stopped retry cannot wait again"))
                            .err()
                            .unwrap()
                            .into_retry()
                            .ok()
                            .unwrap();
                        assert!(stopped.retry_stop().unwrap().to_string().contains(reason));
                        assert_eq!(
                            retirement.load(Ordering::SeqCst),
                            if case == RetryCase::Exhaust { 3 } else { 1 }
                        );
                        assert_eq!(precursor_counts(), [1, 1, 1]);
                        assert_eq!(decisions.get(), 0);
                        assert!(i.f.observe() == before_retry);
                        assert_eq!(reservations(&i), drained);
                        let detached = stopped
                            .into_recovery()
                            .ok()
                            .expect("policy-stopped contender can detach");
                        return Ok((
                            drained
                                .into_iter()
                                .filter(|row| !waiting_proof.matches_record(row))
                                .collect(),
                            Some(detached),
                        ));
                    }
                    let waiting = retry
                        .retry()
                        .unwrap_or_else(|failure| match failure.into_retry() {
                            Ok(retry) => panic!("{}", retry.error()),
                            Err(error) => panic!("{error}"),
                        })
                        .unwrap();
                    assert_eq!(retirement.load(Ordering::SeqCst), 2);
                    assert_eq!(precursor_counts(), [1, 1, 1]);
                    assert_eq!(decisions.get(), 1);
                    assert!(
                        i.f.observe() == before_retry,
                        "decision preparation must be read-only"
                    );
                    let waiting_id = waiting.id();
                    assert_eq!(
                        waiting_id.log_index().get(),
                        contender_id.log_index().get() + 1
                    );
                    assert_eq!(waiting_id.cluster_epoch(), contender_id.cluster_epoch());
                    let (new_deadline, new_cutoff) = waiting.test_bounds();
                    assert!(
                        new_deadline <= deadline
                            && new_cutoff <= cutoff.portable_wall_valid_until_ms
                    );
                    let apply = fault_apply(witness, true);
                    let failure = waiting
                        .finish()
                        .err()
                        .expect("lost waiting introduction apply reply");
                    assert_eq!(apply.load(Ordering::SeqCst), 1);
                    assert_eq!(slot_count(&i), 1);
                    assert_eq!(reservations(&i), drained);
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(waiting_id.pg_id().get()).unwrap();
                        assert_eq!(
                            pg.get_stream_upload(&i.request.session_id).is_ok(),
                            member == 0
                        );
                    }
                    let (window, value) =
                        failure.retry().unwrap_or_else(|e| panic!("{}", e.error()));
                    (window, value, apply)
                };
                let waiting_id = window.id();
                assert_eq!(
                    waiting_id.log_index().get(),
                    contender_id.log_index().get() + 1
                );
                assert_eq!(waiting_id.cluster_epoch(), contender_id.cluster_epoch());
                assert_eq!(value, cleanup_after);
                assert_eq!(apply.load(Ordering::SeqCst), 2);
                assert_eq!(decisions.get(), 1);
                assert_eq!(window.id(), waiting_id);
                assert_eq!(
                    window.observation().prefix.applied_log_index,
                    waiting_id.log_index().get()
                );
                assert_eq!(window.observation().witness, Some(NodeId::new(0)));
                assert_eq!(precursor_counts(), [1, 2, 2]);
                assert_eq!(slot_count(&i), 0);
                assert_eq!(retirement.load(Ordering::SeqCst), 3);
                let expected_proofs: Vec<_> = drained
                    .into_iter()
                    .filter(|r| !part || !waiting_proof.matches_record(r))
                    .collect();
                assert_eq!(reservations(&i), expected_proofs);
                let mut first = None;
                for member in 0..5 {
                    require_contender(member, true);
                    let node = i.f.node(NodeId::new(member));
                    let pg = node.get_pg(waiting_id.pg_id().get()).unwrap();
                    let snapshot = pg.command_build_snapshot().unwrap();
                    let owner = sql::load(&pg.conn, waiting_id.pg_id(), &i.request.session_id)
                        .unwrap()
                        .unwrap();
                    let resource = StagingBucketResource::capture(
                        &waiting_proof,
                        PgId::new(topology().bucket_pg_for(&waiting_proof.bucket)),
                    );
                    assert_eq!(owner.subject.id.introduction, waiting_id);
                    assert_eq!(
                        owner.resources.creation,
                        if part {
                            ResourceResponsibility::ReleaseDue(resource)
                        } else {
                            ResourceResponsibility::Live(resource)
                        }
                    );
                    assert_eq!(owner.windows.len(), 1);
                    assert!(owner.references.is_empty());
                    let stream = pg.get_stream_upload(&i.request.session_id).unwrap();
                    assert_eq!(stream.target, i.request.target);
                    assert_eq!(stream.cleanup_after, cleanup_after);
                    if let Some(upload) = &unrelated_upload {
                        assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                    }
                    if let Some(first) = &first {
                        assert_eq!(&owner, first);
                    } else {
                        first = Some(owner);
                    }
                    snapshot.finish().unwrap();
                }
                let allocation = window
                    .allocate_first_segment(4, 0x1234, 0x5678)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(allocation.id(), waiting_id);
                assert_eq!(allocation.segment().session_id, i.request.session_id);
                assert_eq!(allocation.segment().segment_index, 0);
                assert_eq!(allocation.segment().size, 4);
                assert_eq!(allocation.segment().segment_crc64, 0x1234);
                assert_eq!(allocation.segment().payload_crc64, 0x5678);
                assert_eq!(
                    allocation.segment().segment_vid,
                    first.unwrap().windows[0].start
                );
                assert_eq!(slot_count(&i), 0);
                Ok((expected_proofs, None))
            };
        let exit = if part {
            let crate::StreamUploadTarget::UploadPart { part_number, .. } = &i.request.target
            else {
                unreachable!()
            };
            let authorized =
                crate::MultipartUploadPartCandidate::from_record(i.upload.clone().unwrap())
                    .into_authorized_part(*part_number);
            admission
                .active_multipart_object_route(&i.request.bucket, &i.request.key)
                .unwrap()
                .with_authorized_upload_part_introduction_scope(
                    authorized,
                    &i.request.session_id,
                    action,
                )
        } else {
            admission.test_with_stream_introduction_recovery_scope(&i.request, action)
        }
        .unwrap();
        drop(admission);
        let (proofs, detached) = match exit {
            StreamIntroductionScopeExit::Finished(proofs) => {
                assert!(release_fault == WaitingReleaseFault::None);
                proofs.unwrap()
            }
            StreamIntroductionScopeExit::ReleaseUnconfirmed {
                output,
                mut release,
            } => {
                let (proofs, detached) = output.unwrap().unwrap();
                let record = waiting_record.as_ref().unwrap();
                let still_present = release_fault == WaitingReleaseFault::BeforeDelete;
                assert!(release_fault != WaitingReleaseFault::None);
                assert!(detached.is_some());
                assert_eq!(release_calls.load(Ordering::SeqCst), 1);
                assert!(release.matches_reservation(record));
                assert!(proofs
                    .iter()
                    .all(|other| !release.matches_reservation(other)));
                assert_eq!(reservations(&i).contains(record), still_present);
                assert!(!release.error().diagnostic_cause_label().is_empty());
                if still_present {
                    release = release
                        .reconcile()
                        .expect_err("failed exact retry retains custody");
                    assert!(release.matches_reservation(record));
                    assert!(reservations(&i).contains(record));
                    bucket_node
                        .get_pg(bucket_pg.get())
                        .unwrap()
                        .conn
                        .execute_batch("DROP TRIGGER reject_waiting_release")
                        .unwrap();
                }
                assert!(release.reconcile().is_ok());
                assert_eq!(
                    release_calls.load(Ordering::SeqCst),
                    if still_present { 3 } else { 2 }
                );
                (proofs, detached)
            }
        };
        assert_eq!(reservations(&i), proofs);
        assert!(i.f.shadows() == shadows);
        if let Some(recovery) = detached {
            assert!(recovery.matches_command(contender_id, contender_digest));
            let mut crossed_digest = contender_digest;
            crossed_digest[0] ^= 1;
            assert!(!recovery.matches_command(contender_id, crossed_digest));
            let successor = MetadataCommandId::new(
                contender_id.cluster_epoch(),
                contender_id.pg_id(),
                crate::metadata_command::MetadataCommandLogIndex::new(
                    contender_id.log_index().get() + 1,
                )
                .unwrap(),
            );
            assert!(!recovery.matches_command(successor, contender_digest));
            assert!(recovery
                .error()
                .to_string()
                .contains("retirement unconfirmed"));
            let reason = match case {
                RetryCase::Exhaust | RetryCase::DriveContenderExhaust => "retry budget exhausted",
                RetryCase::ExpireDuringWait => "lost its original authority",
                RetryCase::NonTransient => "not an exact transient failure",
                _ => unreachable!(),
            };
            assert!(recovery.retry_stop().to_string().contains(reason));
            assert_eq!(
                slot_count(&i),
                0,
                "lost retirement reply left the command only in history"
            );
            for member in 0..5 {
                let node = i.f.node(NodeId::new(member));
                let pg = node.get_pg(contender_id.pg_id().get()).unwrap();
                assert!(pg.get_stream_upload(&i.request.session_id).is_err());
            }
        } else {
            assert!(!matches!(
                case,
                RetryCase::Exhaust
                    | RetryCase::ExpireDuringWait
                    | RetryCase::NonTransient
                    | RetryCase::DriveContenderExhaust
            ));
        }
    }
}
