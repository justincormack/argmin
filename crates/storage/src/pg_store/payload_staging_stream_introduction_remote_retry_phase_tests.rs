// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exercise typed retry causes through each phase of the owning request loop.
use super::*;
use crate::node_runtime::pg_store::CompleteTerminalHandoff;
use crate::storage_rpc::{StorageRpcErrorCode, StorageRpcErrorResponse, StorageRpcFrame};

const INSPECT: usize = 0;
const MARKER: usize = 1;
const WITNESS: usize = 2;
const PRIMARY: usize = 3;
const RELEASE: usize = 4;
const RETIRE: usize = 5;
const DECISION: usize = 6;
type Dispatches = [AtomicUsize; 7];

#[test]
fn staging_stream_introduction_remote_retry_classifies_publication() {
    run(MARKER);
}

#[test]
fn staging_stream_introduction_remote_retry_classifies_replica_apply() {
    run(WITNESS);
}

#[test]
fn staging_stream_introduction_remote_retry_classifies_reservation_release() {
    run(RELEASE);
}

fn record_reply(
    frame: &mut StorageRpcFrame,
    counts: &Dispatches,
    phase: usize,
    fault: usize,
    code: StorageRpcErrorCode,
) {
    if counts[phase].fetch_add(1, Ordering::SeqCst) == 0 && phase == fault {
        // The exact effect completed on the peer before the faulty response.
        assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
            .unwrap()
            .is_ok());
        frame.payload = rpc::encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code,
            message: "typed contender phase reply fault".into(),
        })
        .unwrap();
        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
    }
}

fn run(fault: usize) {
    for tls in [false, true] {
        for transient in [false, true] {
            let code = if transient {
                StorageRpcErrorCode::MetadataCommandMutationUncertain
            } else {
                StorageRpcErrorCode::MetadataCommandIntegrity
            };
            // This described UploadPart creation releases its exact creation
            // proof, but leaves the session/owner intact for later allocation.
            let mut i = fixture_with_remotes(multipart_target(), [(4, tls), (0, !tls)]);
            seed(&i);
            let id = i.f.context.id();
            let contender_session = i.request.session_id.clone();
            i.request.session_id = crate::tests::stream_session_id("phase-waiter");
            let command = i.f.context.encode_command().unwrap();
            with_pg(&i, |pg| {
                let context = ContextualCommand::decode_command(
                    command.bytes(),
                    command.checksum_crc64(),
                    &topology(),
                )
                .unwrap();
                complete_pending::install(&mut context.into_submission(), pg).unwrap();
            });
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let witness = i.f.remote(NodeId::new(0)).unwrap();
            let dispatches: Arc<Dispatches> =
                Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
            let counts = Arc::clone(&dispatches);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    let phase = match kind {
                        Kind::StagingStreamIntroductionContender => INSPECT,
                        Kind::MetadataCommandPublicationStart => MARKER,
                        Kind::MetadataCommandApplyAndRecord => PRIMARY,
                        Kind::MetadataCommandPendingSlotRemove => RETIRE,
                        Kind::StagingStreamIntroductionDecision => DECISION,
                        _ => return,
                    };
                    record_reply(frame, &counts, phase, fault, code);
                }));
            let counts = Arc::clone(&dispatches);
            witness
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::MetadataCommandApplyAndRecord {
                        record_reply(frame, &counts, WITNESS, fault, code);
                    }
                }));
            let _running = [serve(primary), serve(witness)];
            let admission = i.f.handle.admit_current_route().unwrap();
            let counts =
                || std::array::from_fn::<_, 7, _>(|at| dispatches[at].load(Ordering::SeqCst));
            let release_counts = Arc::clone(&dispatches);
            let shadows = i.f.shadows();
            CompleteTerminalHandoff::test_with_after_reservation_release(
                move |actual| {
                    assert_eq!(actual, id);
                    if release_counts[RELEASE].fetch_add(1, Ordering::SeqCst) == 0
                        && fault == RELEASE
                    {
                        return Err(StoreError::StorageRpc {
                            node_id: 4,
                            operation: "bucket write reservation release",
                            failure: code,
                            detail: crate::StorageNodeFailureDetail::new(
                                "typed release reply fault",
                            ),
                        });
                    }
                    Ok(())
                },
                || {
                    with_scope(&i, &admission, |scope| {
                let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                let waiting = scope.introduction_subject_remote(&route).unwrap().1.clone();
                let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                let held = reservations(&i);
                let released: Vec<_> = held.iter().filter(|row| !i.proof.matches_record(row)).cloned().collect();
                assert_eq!(held.len(), released.len() + 1);
                assert!(released.iter().any(|row| waiting.matches_record(row)));
                let callbacks = std::cell::Cell::new(0);
                let failure = route.prepare_remote_stream_introduction_iteration(
                    scope, (&primary.client, &session), &[&*witness.client], None, |snapshot| {
                        callbacks.set(callbacks.get() + 1);
                        assert!(matches!(snapshot, Snapshot::UploadPart { upload, part_number }
                            if Some(upload) == i.upload.as_ref()
                                && matches!(&i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if part_number == *expected)));
                        Err::<(), _>("decline after exact retry")
                    },
                ).err().expect("target phase must interrupt");
                let retry = failure.into_retry().unwrap_or_else(|error| panic!("{error}"));
                let assert_failure = |error: &dyn std::fmt::Display, release: Option<&crate::BucketSnapshotLoadError>| {
                    if fault == RELEASE {
                        assert!(matches!(release,
                            Some(crate::BucketSnapshotLoadError::Store(StoreError::StorageRpc { failure, operation: "bucket write reservation release", .. }))
                            if *failure == code), "{error}");
                        return;
                    }
                    let expected_phase = match fault {
                    MARKER => "complete publication unconfirmed",
                    WITNESS => "complete application unconfirmed",
                    _ => unreachable!(),
                    };
                    assert!(error.to_string().contains(expected_phase), "{error}");
                };
                assert_failure(retry.error(), retry.test_release_error());
                let entered = std::array::from_fn(|phase| usize::from(phase <= fault));
                assert_eq!(counts(), entered);
                assert_eq!(callbacks.get(), 0);
                assert_eq!(slot_count(&i), 1);
                assert_eq!(reservations(&i), if fault == RELEASE { &released } else { &held }.clone());
                for member in 0..5 {
                    let applied = fault == RELEASE || (fault == WITNESS && member == 0);
                    assert_eq!(index(&i, member), id.log_index().get() - u64::from(!applied));
                }
                if transient {
                    let resumed = retry.test_retry_with_wait(|delay| {
                        assert_eq!(delay, std::time::Duration::from_millis(2));
                        assert_eq!(callbacks.get(), 0);
                        assert_eq!(counts(), entered);
                    }).unwrap_or_else(|failure| match failure.into_retry() {
                        Ok(retry) => panic!("{}; {:?}", retry.error(), retry.retry_stop()),
                        Err(error) => panic!("{error}"),
                    });
                    assert!(matches!(resumed, Err("decline after exact retry")));
                    let mut expected = [1; 7];
                    expected[fault] = 2;
                    assert_eq!(counts(), expected);
                    assert_eq!(callbacks.get(), 1);
                    assert_eq!(slot_count(&i), 0);
                    assert_eq!(reservations(&i), released);
                    for member in 0..5 {
                        assert_eq!(index(&i, member), id.log_index().get());
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert!(pg.get_stream_upload(&contender_session).is_ok());
                        assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                    }
                } else {
                    let before = i.f.observe();
                    let proofs = reservations(&i);
                    let mut retry = retry;
                    for _ in 0..2 {
                        retry = retry.test_retry_with_wait(|_| panic!("integrity failure cannot back off"))
                            .err().expect("integrity failure must stop").into_retry().ok().unwrap();
                        assert!(retry.retry_stop().unwrap().to_string().contains("not an exact transient failure"));
                        assert_failure(retry.error(), retry.test_release_error());
                        assert_eq!(counts(), entered);
                        assert_eq!(callbacks.get(), 0);
                        assert!(i.f.observe() == before);
                        assert_eq!(reservations(&i), proofs);
                    }
                }
                assert!(i.f.shadows() == shadows);
                Ok(())
            }).unwrap().unwrap()
                },
            );
        }
    }
}
