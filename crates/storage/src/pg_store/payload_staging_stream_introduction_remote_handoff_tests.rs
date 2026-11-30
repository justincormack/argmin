// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Continue a successful waiting introduction after a remote payload contender.
use super::*;
use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot as Snapshot;
use crate::storage_rpc::StorageRpcMessageKind as Kind;

#[test]
fn staging_stream_introduction_remote_handoff_put_after_multipart_overwrite() {
    run(false);
}

#[test]
fn staging_stream_introduction_remote_handoff_part_after_same_upload_replacement() {
    run(true);
}

fn run(part: bool) {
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
        with_pg(&i, |pg| {
            let context =
                ContextualCommand::decode_field(command.clone(), &[1, 0, 0], &topology()).unwrap();
            complete_pending::install(&mut context.into_submission(), pg).unwrap();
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
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if kind == Kind::MetadataCommandPendingSlotRemove
                    && replies.fetch_add(1, Ordering::SeqCst) == 0
                {
                    assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                        .unwrap()
                        .is_ok());
                    frame.payload = rpc::encode_storage_rpc_success_response(
                        b"lost contender retirement confirmation",
                    );
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                        .unwrap();
                }
            }));
        let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
        let admission = i.f.handle.admit_current_route().unwrap();
        let shadows = i.f.shadows();
        let proofs = with_scope(&i, &admission, |scope| {
            let route = admission.complete_fanout_route(contender_id.pg_id(), contender_id.cluster_epoch()).unwrap();
            let waiting_proof = scope.introduction_subject_remote(&route).unwrap().1.clone();
            let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
            let replicas = [&*witness.client];
            let require_contender = |member, applied| {
                match &contender {
                    Physical::Completion(source) => source.require(&i.f, member, applied),
                    Physical::PartPublication(source) => source.require(&i.f, member, applied),
                    _ => unreachable!(),
                }
            };
            for member in 0..5 { require_contender(member, false); }
            let held = reservations(&i);
            let drained: Vec<_> = held.iter().filter(|r| !contender_proof.matches_record(r)).cloned().collect();
            assert_eq!(drained.len() + 1, held.len());
            assert!(drained.iter().any(|r| waiting_proof.matches_record(r)));
            let failure = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap()
                .into_remote_drain(&replicas).unwrap_or_else(|(_, error)| panic!("{error}"))
                .finish_remote().err().expect("lost contender retirement reply");
            assert_eq!(retirement.load(Ordering::SeqCst), 1);
            assert_eq!(slot_count(&i), 0);
            assert_eq!(reservations(&i), drained);
            let before_retry = i.f.observe();
            let ready = failure.test_retry_remote(|phase, _| {
                assert_eq!(phase, "retirement");
                Ok(())
            }).unwrap_or_else(|failure| panic!("{}", failure.error()));
            assert_eq!(retirement.load(Ordering::SeqCst), 2);
            assert!(i.f.observe() == before_retry);
            let (deadline, cutoff) = ready.test_bounds();
            let mut decisions = 0;
            let (waiting, ()) = ready.prepare_if(None, |snapshot| {
                decisions += 1;
                match snapshot {
                    Snapshot::PutObject { current } => {
                        assert!(!part);
                        assert_eq!(current, winner.as_ref());
                    }
                    Snapshot::UploadPart { upload, part_number } => {
                        assert!(part);
                        assert_eq!(Some(upload), i.upload.as_ref());
                        assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if part_number == expected));
                    }
                }
                Ok::<_, &str>(())
            }).unwrap().unwrap();
            assert_eq!(decisions, 1);
            assert!(i.f.observe() == before_retry, "decision preparation must be read-only");
            let waiting_id = waiting.id();
            assert_eq!(waiting_id.log_index().get(), contender_id.log_index().get() + 1);
            assert_eq!(waiting_id.cluster_epoch(), contender_id.cluster_epoch());
            let (new_deadline, new_cutoff) = waiting.test_bounds();
            assert!(new_deadline <= deadline && new_cutoff <= cutoff);
            let apply = fault_apply(witness, true);
            let failure = waiting.finish_remote(&replicas).err().expect("lost waiting introduction apply reply");
            assert_eq!(apply.load(Ordering::SeqCst), 1);
            assert_eq!(slot_count(&i), 1);
            assert_eq!(reservations(&i), drained);
            for member in 0..5 {
                let node = i.f.node(NodeId::new(member));
                let pg = node.get_pg(waiting_id.pg_id().get()).unwrap();
                assert_eq!(pg.get_stream_upload(&i.request.session_id).is_ok(), member == 0);
            }
            let window = failure.retry_remote().unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(apply.load(Ordering::SeqCst), 2);
            assert_eq!(decisions, 1);
            assert_eq!(window.id(), waiting_id);
            assert_eq!(window.observation().prefix.applied_log_index, waiting_id.log_index().get());
            assert_eq!(window.observation().witness, Some(NodeId::new(0)));
            assert_eq!(slot_count(&i), 0);
            assert_eq!(retirement.load(Ordering::SeqCst), 3);
            let expected_proofs: Vec<_> = drained.into_iter().filter(|r| !part || !waiting_proof.matches_record(r)).collect();
            assert_eq!(reservations(&i), expected_proofs);
            let mut first = None;
            for member in 0..5 {
                require_contender(member, true);
                let node = i.f.node(NodeId::new(member));
                let pg = node.get_pg(waiting_id.pg_id().get()).unwrap();
                let snapshot = pg.command_build_snapshot().unwrap();
                let owner = sql::load(&pg.conn, waiting_id.pg_id(), &i.request.session_id).unwrap().unwrap();
                let resource = StagingBucketResource::capture(&waiting_proof, PgId::new(topology().bucket_pg_for(&waiting_proof.bucket)));
                assert_eq!(owner.subject.id.introduction, waiting_id);
                assert_eq!(owner.resources.creation, if part {
                    ResourceResponsibility::ReleaseDue(resource)
                } else {
                    ResourceResponsibility::Live(resource)
                });
                assert_eq!(owner.windows.len(), 1);
                assert!(owner.references.is_empty());
                assert_eq!(pg.get_stream_upload(&i.request.session_id).unwrap().target, i.request.target);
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
            let (request, expected) = with_pg(&i, |pg| {
                let snapshot = pg.command_build_snapshot().unwrap();
                let owner = first.as_ref().unwrap();
                let expected = preparation::expected(pg, owner);
                let request = crate::PrepareStreamUploadSegmentAppendReq {
                    session_id: i.request.session_id.clone(),
                    segment_index: owner.windows[0].index,
                    size: 4, segment_crc64: 0, payload_crc64: 0,
                };
                snapshot.finish().unwrap();
                (request, expected)
            });
            let allocation = window.allocate_stream(&request, &expected).unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(allocation.id(), waiting_id);
            assert_eq!(allocation.segment().session_id, i.request.session_id);
            assert_eq!(allocation.segment().segment_vid, first.unwrap().windows[0].start);
            assert_eq!(slot_count(&i), 0);
            Ok(expected_proofs)
        }).unwrap().unwrap();
        assert_eq!(reservations(&i), proofs);
        assert!(i.f.shadows() == shadows);
    }
}
