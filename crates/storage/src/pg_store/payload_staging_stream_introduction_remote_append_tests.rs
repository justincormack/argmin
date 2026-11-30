// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage_rpc::StorageRpcMessageKind;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Interruption {
    None,
    ReplicaApplyReply,
    RetirementReply,
}

#[test]
fn staging_stream_introduction_remote_append_preserves_exact_custody() {
    run(Interruption::None);
}

#[test]
fn staging_stream_introduction_remote_append_resumes_lost_replica_reply() {
    run(Interruption::ReplicaApplyReply);
}

#[test]
fn staging_stream_introduction_remote_append_reconfirms_retirement() {
    run(Interruption::RetirementReply);
}

fn run(interruption: Interruption) {
    for (part, wait_part, bind) in [
        (false, false, "independent"),
        (false, true, "independent"),
        (false, false, "exact"),
        (true, false, "independent"),
        (true, true, "independent"),
        (true, true, "exact"),
        (true, true, "same-part"),
        (true, true, "different-part"),
    ] {
        for tls in [false, true] {
            for remote in [0, 2] {
                let target = if wait_part {
                    multipart_target()
                } else {
                    StagingTarget::StreamPut
                };
                let source = if part {
                    PhysicalSource::PartAppend
                } else {
                    PhysicalSource::PutAppend
                };
                let (mut i, Physical::Append(evidence)) = physical_inputs_with_endpoints(
                    target,
                    [(4, tls), (remote, !tls)],
                    source,
                    remote == 0 || bind != "independent",
                ) else {
                    unreachable!()
                };
                let unrelated_upload = i.upload.clone();
                match bind {
                    "independent" => {}
                    "exact" => evidence.bind_exact_waiter(&mut i.request),
                    "same-part" | "different-part" => {
                        evidence.bind_subject_waiter(&mut i.request, bind == "different-part")
                    }
                    _ => unreachable!(),
                }
                if bind != "independent" {
                    i.upload = evidence.source_upload();
                }
                let id = i.f.context.id();
                with_pg(&i, |pg| {
                    let encoded = i.f.context.encode_command().unwrap();
                    let context = ContextualCommand::decode_command(
                        encoded.bytes(),
                        encoded.checksum_crc64(),
                        &topology(),
                    )
                    .unwrap();
                    complete_pending::install(&mut context.into_submission(), pg).unwrap();
                });
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let peer = i.f.remote(NodeId::new(remote)).unwrap();
                let retirement_replies = Arc::new(AtomicUsize::new(0));
                let occupied_reply = Arc::new(std::sync::Mutex::new(None));
                let count = Arc::clone(&retirement_replies);
                let observed = Arc::clone(&occupied_reply);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == StorageRpcMessageKind::StagingStreamIntroductionDecision
                            && bind == "exact"
                        {
                            // TLS clients intentionally redact receiver diagnostics.
                            *observed.lock().unwrap() =
                                rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .err();
                        }
                        if interruption == Interruption::RetirementReply
                            && kind == StorageRpcMessageKind::MetadataCommandPendingSlotRemove
                            && count.fetch_add(1, Ordering::SeqCst) == 0
                        {
                            frame.payload = rpc::encode_storage_rpc_success_response(
                                b"bad append retirement confirmation",
                            );
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                let calls = match interruption {
                    Interruption::None => None,
                    Interruption::ReplicaApplyReply => Some(fault_apply(peer, true)),
                    Interruption::RetirementReply => Some(retirement_replies),
                };
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let baseline = reservations(&i);
                let shadows = i.f.shadows();
                let original_attempt = i.request.session_id.clone();
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let held = reservations(&i);
                    assert_eq!(held.len(), baseline.len() + 1);
                    let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                    let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                    let drain = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap()
                        .into_remote_drain(&[&*peer.client]).unwrap_or_else(|(_, error)| panic!("{error}"));
                    let result = drain.test_finish_remote(|phase, _| {
                        assert_ne!(phase, "release", "append has no reservation release");
                        Ok(())
                    });
                    let ready = if let Some(calls) = &calls {
                        let failure = result.err().expect("exact RPC fault must retain the drain");
                        assert_eq!(calls.load(Ordering::SeqCst), 1);
                        assert_eq!(reservations(&i), held);
                        assert_eq!(slot_count(&i), u64::from(interruption == Interruption::ReplicaApplyReply));
                        for member in 0..5 {
                            let applied = interruption == Interruption::RetirementReply
                                || member <= remote || (remote == 2 && member == 4);
                            assert_eq!(index(&i, member), id.log_index().get() - u64::from(!applied));
                            evidence.require(&i.f, member, applied);
                        }
                        let before = i.f.observe();
                        let mut actions = Vec::new();
                        let ready = failure.test_retry_remote(|phase, point| {
                            assert!(!matches!(phase, "marker" | "release"), "retry repeated confirmed {phase}");
                            if point == "before" { actions.push(phase); }
                            Ok(())
                        }).unwrap_or_else(|error| panic!("{}", error.error()));
                        assert_eq!(calls.load(Ordering::SeqCst), 2);
                        if interruption == Interruption::RetirementReply {
                            assert_eq!(actions, ["retirement"]);
                            assert!(i.f.observe() == before);
                        } else {
                            // The ambiguous remote application is retried along
                            // with only the members that followed it in order.
                            let pending = if remote == 0 { 5 } else { 2 };
                            assert_eq!(actions, ["application"].repeat(pending).into_iter().chain(["retirement"]).collect::<Vec<_>>());
                        }
                        ready
                    } else {
                        result.unwrap_or_else(|error| panic!("{}", error.error()))
                    };
                    assert_eq!(slot_count(&i), 0);
                    assert_eq!(reservations(&i), held);
                    for member in 0..5 {
                        evidence.require(&i.f, member, true);
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert_eq!(pg.get_stream_upload(&original_attempt).is_ok(), bind == "exact");
                        if let Some(upload) = &unrelated_upload {
                            assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                        }
                    }
                    let before = i.f.observe();
                    let mut decisions = 0;
                    let result = ready.prepare_if(None, |snapshot| {
                        decisions += 1;
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => assert!(current.is_none()),
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert_eq!(Some(upload), i.upload.as_ref());
                                assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if part_number == expected));
                            }
                        }
                        Err::<(), _>("decline after remote append")
                    });
                    if bind == "exact" {
                        assert!(result.is_err(), "occupied attempt must not prepare");
                        let error = occupied_reply.lock().unwrap().take().expect("receiver must reject the decision RPC");
                        assert_eq!(error.code, rpc::StorageRpcErrorCode::MetadataCommandContention);
                        assert_eq!(error.message, "staging window differs from its durable active frontier: fresh staging capture cannot adopt existing attempt responsibility");
                        assert_eq!(decisions, 0);
                    } else {
                        assert!(matches!(result.unwrap(), Err("decline after remote append")));
                        assert_eq!(decisions, 1);
                    }
                    assert!(i.f.observe() == before);
                    assert!(route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).err().unwrap().to_string().contains("reinspect winner"));
                    Ok(())
                }).unwrap().unwrap();
                assert_eq!(reservations(&i), baseline);
                assert!(i.f.shadows() == shadows);
            }
        }
    }
}
