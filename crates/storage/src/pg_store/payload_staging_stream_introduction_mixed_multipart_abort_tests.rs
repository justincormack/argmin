// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Whole-upload abort across mixed cohorts; retained payload is never deleted.
use super::*;

#[test]
fn staging_stream_introduction_mixed_multipart_abort_crossed_proofs_are_rejected() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let (i, Physical::MultipartAbort(source)) =
                physical_inputs(target.clone(), 0, tls, PhysicalSource::MultipartAbort(2))
            else {
                unreachable!()
            };
            let valid =
                ContextualCommand::decode_field(source.command().clone(), &[1, 0, 0], &topology())
                    .unwrap();
            assert!(valid.has_mixed_stream_introduction_contender_shape(&i.proof));
            for damage in 0..4 {
                let MetadataCommandPayload::AbortMultipartUpload(mut abort) =
                    source.command().payload().clone()
                else {
                    unreachable!()
                };
                let proof = &mut abort.bucket_write_reservation;
                match damage {
                    0 => proof.operation_kind = crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND.into(),
                    1 => proof.cluster_epoch = crate::ClusterEpoch::new(proof.cluster_epoch.get() + 1).unwrap(),
                    2 => proof.bucket = crate::BucketName::try_from("crossed-abort-bucket").unwrap(),
                    3 => proof.target_context = Some("crossed-abort-key".into()),
                    _ => unreachable!(),
                }
                let context = ContextualCommand::decode_field(
                    MetadataCommandEnvelope::new(
                        source.command().id(),
                        MetadataCommandPayload::AbortMultipartUpload(abort),
                    ),
                    &[1, 0, 0],
                    &topology(),
                )
                .unwrap();
                assert!(!context.has_mixed_stream_introduction_contender_shape(&i.proof));
                with_pg(&i, |pg| {
                    pg.conn
                        .execute_batch("DELETE FROM metadata_command_pending_slot")
                        .unwrap();
                    complete_pending::install(&mut context.into_submission(), pg).unwrap();
                });
                // Deliberately no servers: this must fail before publication,
                // transport or any release, not merely at replica application.
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let id = i.f.context.id();
                    let route = admission
                        .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let replicas: Vec<_> =
                        i.f.remote.iter().map(|peer| peer.client.as_ref()).collect();
                    let before = i.f.observe();
                    let held = reservations(&i);
                    let shadows = i.f.shadows();
                    let failure = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap()
                        .into_mixed_drain(&replicas)
                        .err()
                        .expect("crossed abort proof");
                    assert!(
                        failure.error().to_string().contains(
                            "stream introduction contender requires integrated work and independent custody"
                        ),
                        "{}",
                        failure.error()
                    );
                    drop(failure);
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(reservations(&i), held);
                    assert_eq!(i.f.shadows(), shadows);
                    for member in 0..5 {
                        source.require(&i.f, member, false);
                    }
                    Ok(())
                })
                .unwrap()
                .unwrap();
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    None,
    MarkerReply,
    ApplyReply,
    ReleaseReply,
    BeforeRetirement,
    RetirementReply,
    Reinspection,
}

macro_rules! cases {
    ($empty:ident, $payload:ident, $stop:ident) => {
        #[test]
        fn $empty() {
            run(0, Stop::$stop);
        }
        #[test]
        fn $payload() {
            run(2, Stop::$stop);
        }
    };
}
cases!(
    staging_stream_introduction_mixed_multipart_abort_empty,
    staging_stream_introduction_mixed_multipart_abort_payload,
    None
);
cases!(
    staging_stream_introduction_mixed_multipart_abort_empty_marker,
    staging_stream_introduction_mixed_multipart_abort_payload_marker,
    MarkerReply
);
cases!(
    staging_stream_introduction_mixed_multipart_abort_empty_apply,
    staging_stream_introduction_mixed_multipart_abort_payload_apply,
    ApplyReply
);
cases!(
    staging_stream_introduction_mixed_multipart_abort_empty_release,
    staging_stream_introduction_mixed_multipart_abort_payload_release,
    ReleaseReply
);
cases!(
    staging_stream_introduction_mixed_multipart_abort_empty_retirement,
    staging_stream_introduction_mixed_multipart_abort_payload_retirement,
    BeforeRetirement
);
cases!(
    staging_stream_introduction_mixed_multipart_abort_empty_retirement_reply,
    staging_stream_introduction_mixed_multipart_abort_payload_retirement_reply,
    RetirementReply
);
cases!(
    staging_stream_introduction_mixed_multipart_abort_empty_reinspection,
    staging_stream_introduction_mixed_multipart_abort_payload_reinspection,
    Reinspection
);

fn run(count: usize, stop: Stop) {
    for relationship in 0..6 {
        for first in [0, 2] {
            for tls in [false, true] {
                let target = if matches!(relationship, 0 | 4) {
                    StagingTarget::StreamPut
                } else {
                    multipart_target()
                };
                let (mut i, Physical::MultipartAbort(source)) = physical_inputs_with_key(
                    target,
                    first,
                    tls,
                    PhysicalSource::MultipartAbort(count),
                    relationship < 4,
                ) else {
                    unreachable!()
                };
                let independent = i.upload.clone();
                let matching_upload = matches!(relationship, 2 | 3);
                if matching_upload {
                    i.upload = Some(source.bind_waiter(&mut i.request, relationship == 3));
                }
                let MetadataCommandPayload::AbortMultipartUpload(abort) =
                    source.command().payload()
                else {
                    unreachable!()
                };
                let proof = &abort.bucket_write_reservation;
                let context = ContextualCommand::decode_field(
                    source.command().clone(),
                    &[1, 0, 0],
                    &topology(),
                )
                .unwrap();
                assert!(context.has_mixed_stream_introduction_contender_shape(&i.proof));
                assert!(!context.has_mixed_stream_introduction_contender_shape(proof));
                let mut renewed = proof.clone();
                renewed.lease_deadline += 1;
                assert!(!context.has_mixed_stream_introduction_contender_shape(&renewed));
                with_pg(&i, |pg| {
                    complete_pending::install(&mut context.into_submission(), pg).unwrap()
                });
                let id = i.f.context.id();
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let shadows = i.f.shadows();
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let all_reservations = || (0..5).map(|member| i.f.node(NodeId::new(member))
                        .get_pg(topology().bucket_pg_for(&i.request.bucket)).unwrap()
                        .durable_bucket_write_reservations(&i.request.bucket).unwrap()).collect::<Vec<_>>();
                    let held = all_reservations();
                    let release_primary = i.f.map.pg_route(PgId::new(topology().bucket_pg_for(&i.request.bucket))).unwrap().primary_node_id();
                    let expected = held.iter().enumerate().map(|(member, rows)| {
                        if member == release_primary.as_u32() as usize {
                            assert!(rows.iter().any(|row| proof.matches_record(row)));
                        }
                        // Bucket reservations are primary-local, not replicated
                        // command state. The other fixture copies must not change.
                        rows.iter().filter(|row| member != release_primary.as_u32() as usize || !proof.matches_record(row)).cloned().collect::<Vec<_>>()
                    }).collect::<Vec<_>>();
                    let waiting = scope.introduction_subject(&section).unwrap().1.clone();
                    assert!(expected[release_primary.as_u32() as usize].iter().any(|row| waiting.matches_record(row)));
                    let replicas: Vec<_> = i.f.remote.iter().rev().map(|p| p.client.as_ref()).collect();
                    let calls = (stop == Stop::ApplyReply).then(|| fault_apply(i.f.remote(NodeId::new(first)).unwrap(), true));
                    let require_members = |partial: bool| {
                        for member in 0..5 {
                            let applied = !partial || (stop == Stop::ApplyReply && (member <= first || (first != 0 && member == 4)));
                            source.require(&i.f, member, applied);
                            assert_eq!(index(&i, member), id.log_index().get() - u64::from(!applied));
                            let node = i.f.node(NodeId::new(member));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            let snapshot = pg.command_build_snapshot().unwrap();
                            if let Some(upload) = &independent { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                            assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
                            assert!(matches!(pg.get_stream_upload(&i.request.session_id), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                            snapshot.finish().unwrap();
                        }
                        assert_eq!(i.f.shadows(), shadows);
                    };
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut interrupted = 0;
                    let result = if stop == Stop::ReleaseReply {
                        crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_mixed(&replicas))
                    } else {
                        drain.test_finish_mixed(&replicas, |phase, point| {
                            if (stop == Stop::MarkerReply && (phase, point) == ("marker", "after-commit"))
                                || (stop == Stop::BeforeRetirement && (phase, point) == ("retirement", "before-delete"))
                                || (stop == Stop::RetirementReply && (phase, point) == ("retirement", "after-commit"))
                                || (stop == Stop::Reinspection && (phase, point) == ("reinspection", "before")) {
                                interrupted += 1;
                                return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "mixed multipart abort interruption" });
                            }
                            Ok(())
                        })
                    };
                    let ready = if stop == Stop::None { result.unwrap_or_else(|e| panic!("{}", e.error())) } else {
                        let failure = result.err().expect("injected multipart abort failure");
                        if let Some(calls) = &calls { assert_eq!(calls.load(Ordering::SeqCst), 1); }
                        else if stop == Stop::ReleaseReply { assert!(failure.test_has_lost_release_reply()); }
                        else { assert_eq!(interrupted, 1); assert!(failure.error().to_string().contains("mixed multipart abort interruption")); }
                        let partial = matches!(stop, Stop::MarkerReply | Stop::ApplyReply);
                        require_members(partial);
                        assert_eq!(all_reservations(), if partial { &held } else { &expected }.clone());
                        assert_eq!(slot_count(&i), u64::from(!matches!(stop, Stop::RetirementReply | Stop::Reinspection)));
                        let before = i.f.observe();
                        let mut markers = 0; let mut releases = 0; let mut retirements = 0; let mut reinspections = 0;
                        let ready = failure.test_retry_mixed(&replicas, |phase, point| {
                            if stop != Stop::MarkerReply { assert_ne!(phase, "marker"); }
                            if !partial { assert!(!matches!(phase, "application" | "remote application")); }
                            if (phase, point) == ("marker", "after-commit") { markers += 1; }
                            if (phase, point) == ("release", "before") { releases += 1; }
                            if (phase, point) == ("retirement", "before-delete") { retirements += 1; }
                            if (phase, point) == ("reinspection", "before") { reinspections += 1; }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(markers, usize::from(stop == Stop::MarkerReply));
                        assert_eq!(releases, usize::from(partial || stop == Stop::ReleaseReply));
                        assert_eq!(retirements, usize::from(stop != Stop::Reinspection));
                        assert_eq!(reinspections, 1);
                        if stop == Stop::Reinspection { assert_eq!(i.f.observe(), before); }
                        if let Some(calls) = calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                        ready
                    };
                    require_members(false);
                    assert_eq!(all_reservations(), expected);
                    assert_eq!(slot_count(&i), 0);
                    let before = i.f.observe(); let mut decisions = 0;
                    let result = ready.prepare_if(None, |snapshot| {
                        decisions += 1;
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => { assert!(matches!(relationship, 0 | 4)); assert!(current.is_none()); }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert!(!matching_upload);
                                assert_eq!(Some(upload), i.upload.as_ref());
                                assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if part_number == expected));
                            }
                        }
                        Err::<(), _>("multipart abort waiter declines")
                    });
                    if matching_upload {
                        assert_eq!(decisions, 0);
                        assert!(matches!(result, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { upload_id })) if upload_id == abort.upload_id.as_str()));
                    } else { assert_eq!(decisions, 1); assert!(matches!(result.unwrap(), Err("multipart abort waiter declines"))); }
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(all_reservations(), expected);
                    require_members(false);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok(())
                }).unwrap().unwrap();
            }
        }
    }
}
