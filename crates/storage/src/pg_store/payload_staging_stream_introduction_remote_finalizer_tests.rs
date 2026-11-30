// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Source-bound introduction contenders under a held Unix/TLS primary.
use super::*;
use crate::node_runtime::pg_store::{CompletePendingRequest, CompleteTerminalHandoff};
use crate::storage_rpc::StorageRpcMessageKind as Kind;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Waiter {
    Put,
    OtherKeyPut,
    IndependentPart,
    SameUploadOtherPart,
    ExactAttempt,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    Marker,
    Apply,
    Release,
    Retirement,
    DamagedRetirement,
}

#[test]
fn staging_stream_introduction_remote_finalizer_rejects_missing_source_and_crossed_owner() {
    for (tls, count) in [(false, 0), (true, 1)] {
        let (mut i, source) = physical_inputs_with_endpoints(
            multipart_target(),
            [(4, tls), (0, !tls)],
            PhysicalSource::PublishedFinalizer(false, count),
            true,
        );
        i.upload = Some(source.finalizer_bind_waiter(&mut i.request, false, true));
        let id = i.f.context.id();
        let cleanup = i.f.context.encode_command().unwrap();
        let source_index = id.log_index().get() - 1;
        let tombstone_where =
            "WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3 AND abandoned = 1";
        let original_introduction = with_pg(&i, |pg| {
            let context = ContextualCommand::decode_command(
                cleanup.bytes(),
                cleanup.checksum_crc64(),
                &topology(),
            )
            .unwrap();
            complete_pending::install(&mut context.into_submission(), pg).unwrap();
            let read = pg.command_build_snapshot().unwrap();
            i.f.context.inspect_mixed_contender_subject(pg).unwrap();
            let owner = sql::load(&pg.conn, id.pg_id(), &i.request.session_id)
                .unwrap()
                .unwrap();
            assert!(owner.subject.id.introduction.log_index().get() < source_index);
            read.finish().unwrap();
            let position =
                rusqlite::params![id.cluster_epoch().get(), id.pg_id().get(), source_index];
            pg.conn.execute(&format!("CREATE TEMP TABLE saved_introduction_source AS SELECT * FROM metadata_command_log {tombstone_where}"), position).unwrap();
            assert_eq!(
                pg.conn
                    .execute(
                        &format!("DELETE FROM metadata_command_log {tombstone_where}"),
                        position
                    )
                    .unwrap(),
                1
            );
            owner.subject.id.introduction.log_index().get()
        });
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let peer = i.f.remote(NodeId::new(0)).unwrap();
        let rejection = Arc::new(std::sync::Mutex::new(None));
        let recorded = Arc::clone(&rejection);
        primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                assert_ne!(kind, Kind::MetadataCommandPublicationStart);
                if kind == Kind::StagingStreamIntroductionContender {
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
            let reject = |scope: &mut crate::cluster::StreamIntroductionScope<'_>, diagnostic: &str| {
                let before = (i.f.observe(), reservations(&i), i.f.shadows());
                let error = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).err();
                assert!(error.is_some());
                let error = rejection.lock().unwrap().take().expect("receiver must reject the contender");
                assert!(error.message.contains(diagnostic), "{error:?}");
                assert!(before == (i.f.observe(), reservations(&i), i.f.shadows()));
                assert_eq!(slot_count(&i), 1);
            };
            reject(scope, "requires exact durable terminal abandonment");
            with_pg(&i, |pg| {
                assert_eq!(pg.conn.execute("INSERT INTO metadata_command_log SELECT * FROM saved_introduction_source", []).unwrap(), 1);
                pg.conn.execute_batch("DROP TABLE saved_introduction_source").unwrap();
                assert_eq!(pg.conn.execute("UPDATE payload_staging_owners SET introduction_index = ?1 WHERE attempt = ?2",
                    rusqlite::params![source_index, i.request.session_id]).unwrap(), 1);
                let read = pg.command_build_snapshot().unwrap();
                let crossed = sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().unwrap();
                crossed.validate(&topology()).unwrap();
                let error = i.f.context.inspect_mixed_contender_subject(pg).err().expect("source ordering must be checked");
                assert!(error.to_string().contains("staging abandonment cleanup does not bind its source, owner and follow-up"), "{error}");
                read.finish().unwrap();
            });
            reject(scope, "stream introduction contender requires validated retained subject");
            with_pg(&i, |pg| {
                assert_eq!(pg.conn.execute("UPDATE payload_staging_owners SET introduction_index = ?1 WHERE attempt = ?2",
                    rusqlite::params![original_introduction, i.request.session_id]).unwrap(), 1);
            });
            for member in 0..5 { source.require_finalizer(&i.f, member, false); }
            let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
            assert_eq!(captured.test_bytes(), cleanup.bytes());
            assert!(captured.into_remote_drain(&[&*peer.client]).is_ok());
            Ok(())
        }).unwrap().unwrap();
    }
}

#[test]
fn staging_stream_introduction_remote_finalizer_closes_unpublished_attempts() {
    run(
        PhysicalSource::EmptyFinalizerCleanup(false),
        Waiter::OtherKeyPut,
        Stop::Marker,
    );
    run(
        PhysicalSource::FinalizerCleanup(true),
        Waiter::ExactAttempt,
        Stop::Apply,
    );
}

#[test]
fn staging_stream_introduction_remote_finalizer_preserves_selected_and_displaced_parts() {
    run(
        PhysicalSource::PublishedFinalizer(false, 0),
        Waiter::IndependentPart,
        Stop::Retirement,
    );
    run(
        PhysicalSource::PublishedFinalizer(true, 1),
        Waiter::SameUploadOtherPart,
        Stop::Release,
    );
    run(
        PhysicalSource::DisplacedFinalizer(1),
        Waiter::ExactAttempt,
        Stop::Apply,
    );
}

#[test]
fn staging_stream_introduction_remote_finalizer_preserves_completed_and_reclaimed_parts() {
    run(
        PhysicalSource::CompletedFinalizer(1),
        Waiter::Put,
        Stop::Release,
    );
    run(
        PhysicalSource::NoncurrentFinalizer(1),
        Waiter::SameUploadOtherPart,
        Stop::Apply,
    );
    run(
        PhysicalSource::ReclaimedFinalizer(0),
        Waiter::ExactAttempt,
        Stop::Retirement,
    );
}

#[test]
fn staging_stream_introduction_remote_finalizer_requires_exact_retained_proof_at_retirement() {
    run(
        PhysicalSource::ReclaimedFinalizer(1),
        Waiter::ExactAttempt,
        Stop::DamagedRetirement,
    );
}

fn run(fixture: PhysicalSource, waiter: Waiter, stop: Stop) {
    let completed = matches!(
        fixture,
        PhysicalSource::CompletedFinalizer(_)
            | PhysicalSource::NoncurrentFinalizer(_)
            | PhysicalSource::ReclaimedFinalizer(_)
    );
    let put = matches!(waiter, Waiter::Put | Waiter::OtherKeyPut);
    let same_upload = matches!(waiter, Waiter::ExactAttempt | Waiter::SameUploadOtherPart);
    for tls in [false, true] {
        for peer_id in [0, 2] {
            let target = if put {
                StagingTarget::StreamPut
            } else {
                multipart_target()
            };
            let (mut i, source) = physical_inputs_with_endpoints(
                target,
                [(4, tls), (peer_id, !tls)],
                fixture,
                waiter != Waiter::OtherKeyPut,
            );
            let independent = i.upload.clone();
            if same_upload {
                let upload = source.finalizer_bind_waiter(
                    &mut i.request,
                    waiter == Waiter::SameUploadOtherPart,
                    waiter == Waiter::ExactAttempt,
                );
                assert_ne!(independent.as_ref().unwrap().upload_id, upload.upload_id);
                i.upload = Some(upload);
            }
            let finalizer = source.finalizer_proof();
            super::super::remote_reservation::acquire_contender_proof(&i, &finalizer);
            let id = i.f.context.id();
            let encoded = i.f.context.encode_command().unwrap();
            assert!(i
                .f
                .context
                .permits_remote_stream_introduction_contender(&i.proof));
            assert!(!i
                .f
                .context
                .permits_remote_stream_introduction_contender(&finalizer));
            let mut renewed = finalizer.clone();
            renewed.lease_deadline += 1;
            assert!(!i
                .f
                .context
                .permits_remote_stream_introduction_contender(&renewed));
            with_pg(&i, |pg| {
                let context = ContextualCommand::decode_command(
                    encoded.bytes(),
                    encoded.checksum_crc64(),
                    &topology(),
                )
                .unwrap();
                complete_pending::install(&mut context.into_submission(), pg).unwrap();
                let topology = topology();
                let query =
                    CompletePendingRequest::new(id.pg_id(), id.cluster_epoch(), &topology).unwrap();
                let generic = query.read_response(pg, 4).unwrap();
                assert!(query
                    .decode_response(&generic)
                    .unwrap()
                    .require_remote_stream_introduction_contender(&i.proof)
                    .is_err());
            });
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let peer = i.f.remote(NodeId::new(peer_id)).unwrap();
            let lost_kind = match stop {
                Stop::Marker => Some(Kind::MetadataCommandPublicationStart),
                Stop::Retirement => Some(Kind::MetadataCommandPendingSlotRemove),
                _ => None,
            };
            let replies = Arc::new(AtomicUsize::new(0));
            let calls = Arc::clone(&replies);
            let decision_reply = Arc::new(std::sync::Mutex::new(None));
            let decision_observed = Arc::clone(&decision_reply);
            let retirement_rejection = Arc::new(std::sync::Mutex::new(None));
            let rejected = Arc::clone(&retirement_rejection);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if Some(kind) == lost_kind && calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .is_ok());
                        frame.payload = rpc::encode_storage_rpc_success_response(
                            b"lost finalizer confirmation",
                        );
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    } else if kind == Kind::MetadataCommandPendingSlotRemove
                        && stop == Stop::DamagedRetirement
                        && calls.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        *rejected.lock().unwrap() =
                            rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .err();
                    } else if kind == Kind::StagingStreamIntroductionDecision {
                        *decision_observed.lock().unwrap() =
                            rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .err();
                    }
                }));
            let apply_replies = (stop == Stop::Apply).then(|| fault_apply(peer, true));
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let shadows = i.f.shadows();
            let require_members = |applied: &dyn Fn(u32) -> bool| {
                for member in 0..5 {
                    let applied = applied(member);
                    assert_eq!(
                        index(&i, member),
                        id.log_index().get() - u64::from(!applied)
                    );
                    source.require_finalizer(&i.f, member, applied);
                    let node = i.f.node(NodeId::new(member));
                    let pg = node.get_pg(id.pg_id().get()).unwrap();
                    let snapshot = pg.command_build_snapshot().unwrap();
                    if let Some(upload) = &independent {
                        assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                    }
                    if waiter != Waiter::ExactAttempt {
                        assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id)
                            .unwrap()
                            .is_none());
                        assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                    }
                    snapshot.finish().unwrap();
                }
                assert!(i.f.shadows() == shadows);
            };
            with_scope(&i, &admission, |scope| {
                let held = reservations(&i);
                let expected: Vec<_> = held.iter().filter(|r| !finalizer.matches_record(r)).cloned().collect();
                assert_eq!(held.len() - expected.len(), 1);
                let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
                assert_eq!(captured.test_bytes(), encoded.bytes());
                let drain = captured.into_remote_drain(&[&*peer.client]).unwrap_or_else(|(_, error)| panic!("{error}"));
                let crossed_token = format!("{}-crossed", finalizer.owner_token);
                let change_resource = |from: &str, to: &str| {
                    with_pg(&i, |pg| {
                        assert_eq!(pg.conn.execute(
                            "UPDATE payload_staging_resources SET owner_token = ?1 WHERE role = 2 AND reservation_id = ?2 AND owner_token = ?3",
                            rusqlite::params![to, finalizer.reservation_id, from],
                        ).unwrap(), 1);
                    });
                };
                let mut damaged = None;
                let result = if stop == Stop::Release {
                    CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_remote())
                } else if stop == Stop::DamagedRetirement {
                    drain.test_finish_remote(|phase, point| {
                        if (phase, point) == ("retirement", "before") {
                            assert_eq!(reservations(&i), expected);
                            require_members(&|_| true);
                            change_resource(&finalizer.owner_token, &crossed_token);
                            damaged = Some(i.f.observe());
                        }
                        Ok(())
                    })
                } else { drain.finish_remote() };
                let failure = result.err().expect("interrupted finalizer must retain the drain");
                assert_eq!(slot_count(&i), u64::from(stop != Stop::Retirement));
                match stop {
                    Stop::Marker => require_members(&|_| false),
                    Stop::Apply => require_members(&|member| member <= peer_id || (peer_id == 2 && member == 4)),
                    Stop::Release | Stop::Retirement => require_members(&|_| true),
                    Stop::DamagedRetirement => {
                        let rejection = retirement_rejection.lock().unwrap().take().expect("receiver must validate retained proof");
                        assert!(rejection.message.contains("staging abandonment cleanup found conflicting terminal responsibility"), "{rejection:?}");
                        assert_eq!(replies.load(Ordering::SeqCst), 1);
                        assert!(i.f.observe() == damaged.take().unwrap());
                        change_resource(&crossed_token, &finalizer.owner_token);
                        require_members(&|_| true);
                    }
                }
                if stop == Stop::Release { assert!(failure.error().test_is_lost_release_reply(), "{}", failure.error()); }
                if let Some(calls) = &apply_replies { assert_eq!(calls.load(Ordering::SeqCst), 1); }
                if lost_kind.is_some() { assert_eq!(replies.load(Ordering::SeqCst), 1); }
                assert_eq!(reservations(&i), if matches!(stop, Stop::Marker | Stop::Apply) { &held } else { &expected }.clone());
                let mut phases = Vec::new();
                let ready = failure.test_retry_remote(|phase, point| {
                    if point == "before" { phases.push(phase); }
                    Ok(())
                }).unwrap_or_else(|failure| panic!("{}", failure.error()));
                let mut wanted = if stop == Stop::Marker { vec!["marker"] } else { Vec::new() };
                wanted.extend(["application"].repeat(match stop {
                    Stop::Marker => 5,
                    Stop::Apply if peer_id == 0 => 5,
                    Stop::Apply => 2,
                    _ => 0,
                }));
                if !matches!(stop, Stop::Retirement | Stop::DamagedRetirement) { wanted.push("release"); }
                wanted.push("retirement");
                assert_eq!(phases, wanted);
                if lost_kind.is_some() { assert_eq!(replies.load(Ordering::SeqCst), 2); }
                if stop == Stop::DamagedRetirement { assert_eq!(replies.load(Ordering::SeqCst), 2); }
                if let Some(calls) = &apply_replies { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                assert_eq!(slot_count(&i), 0);
                assert_eq!(reservations(&i), expected);
                require_members(&|_| true);
                let before = i.f.observe();
                let mut callbacks = 0;
                let decision = ready.prepare_if(None, |snapshot| {
                    callbacks += 1;
                    use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot as Snapshot;
                    match snapshot {
                        Snapshot::PutObject { current } => {
                            let expected = match &source {
                                Physical::CompletedFinalizer(source) if waiter == Waiter::Put => Some(source.expected()),
                                _ => None,
                            };
                            assert_eq!(current, expected.as_ref());
                        }
                        Snapshot::UploadPart { upload, part_number } => {
                            assert_eq!(Some(upload), i.upload.as_ref());
                            assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart {part_number: expected, ..} if expected == part_number));
                        }
                    }
                    Err::<(), _>("decline after source-bound cleanup")
                });
                if completed && same_upload {
                    assert!(matches!(decision, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { upload_id })) if upload_id == i.upload.as_ref().unwrap().upload_id.as_str()));
                    assert_eq!(callbacks, 0);
                } else if waiter == Waiter::ExactAttempt {
                    assert!(decision.is_err());
                    let error = decision_reply.lock().unwrap().take().expect("receiver rejected reused attempt");
                    assert!(error.message.contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error:?}");
                    assert_eq!(callbacks, 0);
                } else {
                    assert!(matches!(decision.unwrap(), Err("decline after source-bound cleanup")));
                    assert_eq!(callbacks, 1);
                }
                assert!(i.f.observe() == before);
                assert_eq!(reservations(&i), expected);
                assert!(route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).err().unwrap().to_string().contains("reinspect winner"));
                Ok(())
            }).unwrap().unwrap();
        }
    }
}
