// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Proof-free UploadPart abort: exact custody survives mixed fanout and retries.
use super::*;

#[test]
fn staging_stream_introduction_mixed_part_abort_crossed_segment_is_rejected() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let (i, Physical::PartAbort(source)) =
                physical_inputs(target.clone(), 0, tls, PhysicalSource::PartAbort(2, true))
            else {
                unreachable!()
            };
            let valid =
                ContextualCommand::decode_field(source.command().clone(), &[1, 0, 0], &topology())
                    .unwrap();
            assert!(valid.has_mixed_stream_introduction_contender_shape(&i.proof));
            let MetadataCommandPayload::AbortStreamUpload(mut abort) =
                source.command().payload().clone()
            else {
                unreachable!()
            };
            assert!(abort.stream_create_bucket_write_reservation.is_none());
            abort.staged_segments[0].session_id = i.request.session_id.clone();
            assert_ne!(abort.staged_segments[0].session_id, abort.session_id);
            let context = ContextualCommand::decode_field(
                MetadataCommandEnvelope::new(
                    source.command().id(),
                    MetadataCommandPayload::AbortStreamUpload(abort),
                ),
                &[1, 0, 0],
                &topology(),
            )
            .unwrap();
            assert!(!context.has_mixed_stream_introduction_contender_shape(&i.proof));
            let before = i.f.observe();
            let held = reservations(&i);
            let shadows = i.f.shadows();
            let error = with_pg(&i, |pg| {
                complete_pending::install(&mut context.into_submission(), pg).unwrap_err()
            });
            assert!(error
                .to_string()
                .contains("abort segment belongs to another stream session"));
            assert_eq!(i.f.observe(), before);
            assert_eq!(reservations(&i), held);
            assert_eq!(i.f.shadows(), shadows);
            for member in 0..5 {
                source.require(&i.f, member, false);
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    None,
    MarkerReply,
    ApplyReply,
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
    staging_stream_introduction_mixed_part_abort_empty,
    staging_stream_introduction_mixed_part_abort_payload,
    None
);
cases!(
    staging_stream_introduction_mixed_part_abort_empty_marker_retry,
    staging_stream_introduction_mixed_part_abort_payload_marker_retry,
    MarkerReply
);
cases!(
    staging_stream_introduction_mixed_part_abort_empty_apply_retry,
    staging_stream_introduction_mixed_part_abort_payload_apply_retry,
    ApplyReply
);
cases!(
    staging_stream_introduction_mixed_part_abort_empty_retirement_retry,
    staging_stream_introduction_mixed_part_abort_payload_retirement_retry,
    BeforeRetirement
);
cases!(
    staging_stream_introduction_mixed_part_abort_empty_retirement_reply,
    staging_stream_introduction_mixed_part_abort_payload_retirement_reply,
    RetirementReply
);
cases!(
    staging_stream_introduction_mixed_part_abort_empty_reinspection,
    staging_stream_introduction_mixed_part_abort_payload_reinspection,
    Reinspection
);

fn run(count: usize, stop: Stop) {
    // PUT, independent MPU, same MPU/part, same MPU/different part, exact
    // session, unrelated same-PG PUT and unrelated same-PG independent MPU.
    for relationship in 0..7 {
        for first in [0, 2] {
            for tls in [false, true] {
                for committed in [false, true] {
                    // Fault cases keep committed parts; success additionally
                    // pins the absent-part branch independently.
                    if stop != Stop::None && !committed {
                        continue;
                    }
                    let target = if matches!(relationship, 0 | 5) {
                        StagingTarget::StreamPut
                    } else {
                        multipart_target()
                    };
                    let (mut i, Physical::PartAbort(source)) = physical_inputs_with_key(
                        target,
                        first,
                        tls,
                        PhysicalSource::PartAbort(count, committed),
                        relationship < 5,
                    ) else {
                        unreachable!()
                    };
                    let independent_upload = i.upload.clone();
                    if matches!(relationship, 2..=4) {
                        i.upload = Some(source.bind_waiter(
                            &mut i.request,
                            relationship == 3,
                            relationship == 4,
                        ));
                    }
                    let context = ContextualCommand::decode_field(
                        source.command().clone(),
                        &[1, 0, 0],
                        &topology(),
                    )
                    .unwrap();
                    assert!(context.has_mixed_stream_introduction_contender_shape(&i.proof));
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
                        let held = reservations(&i);
                        let all_reservations = || (0..5).map(|member| {
                            i.f.node(NodeId::new(member))
                                .get_pg(topology().bucket_pg_for(&i.request.bucket)).unwrap()
                                .durable_bucket_write_reservations(&i.request.bucket).unwrap()
                        }).collect::<Vec<_>>();
                        let held_by_member = all_reservations();
                        let waiting = scope.introduction_subject(&section).unwrap().1.clone();
                        assert!(held.iter().any(|r| waiting.matches_record(r)));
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
                                for upload in [independent_upload.as_ref(), i.upload.as_ref()].into_iter().flatten() {
                                    assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                                }
                                if relationship != 4 {
                                    assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
                                    assert!(matches!(pg.get_stream_upload(&i.request.session_id), Err(crate::MetadataError::StreamSessionNotFound { .. })));
                                }
                                snapshot.finish().unwrap();
                            }
                            assert_eq!(reservations(&i), held);
                            assert_eq!(all_reservations(), held_by_member);
                            assert_eq!(i.f.shadows(), shadows);
                        };
                        let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
                        let mut interrupted = 0;
                        let result = drain.test_finish_mixed(&replicas, |phase, point| {
                            assert_ne!(phase, "release", "UploadPart creation proof is already released");
                            if (stop == Stop::MarkerReply && (phase, point) == ("marker", "after-commit"))
                                || (stop == Stop::BeforeRetirement && (phase, point) == ("retirement", "before-delete"))
                                || (stop == Stop::RetirementReply && (phase, point) == ("retirement", "after-commit"))
                                || (stop == Stop::Reinspection && (phase, point) == ("reinspection", "before")) {
                                interrupted += 1;
                                return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "mixed part abort interruption" });
                            }
                            Ok(())
                        });
                        let ready = if stop == Stop::None {
                            result.unwrap_or_else(|e| panic!("{}", e.error()))
                        } else {
                            let failure = result.err().expect("injected mixed abort failure");
                            if let Some(calls) = &calls { assert_eq!(calls.load(Ordering::SeqCst), 1); }
                            else { assert_eq!(interrupted, 1); assert!(failure.error().to_string().contains("mixed part abort interruption")); }
                            require_members(matches!(stop, Stop::MarkerReply | Stop::ApplyReply));
                            assert_eq!(slot_count(&i), u64::from(!matches!(stop, Stop::RetirementReply | Stop::Reinspection)));
                            let before = i.f.observe();
                            let mut markers = 0;
                            let mut retirements = 0;
                            let mut reinspections = 0;
                            let ready = failure.test_retry_mixed(&replicas, |phase, point| {
                                assert_ne!(phase, "release");
                                if stop != Stop::MarkerReply { assert_ne!(phase, "marker"); }
                                if !matches!(stop, Stop::MarkerReply | Stop::ApplyReply) { assert!(!matches!(phase, "application" | "remote application")); }
                                if (phase, point) == ("marker", "after-commit") { markers += 1; }
                                if (phase, point) == ("retirement", "before-delete") { retirements += 1; }
                                if (phase, point) == ("reinspection", "before") { reinspections += 1; }
                                Ok(())
                            }).unwrap_or_else(|e| panic!("{}", e.error()));
                            assert_eq!(markers, usize::from(stop == Stop::MarkerReply));
                            assert_eq!(retirements, usize::from(stop != Stop::Reinspection));
                            assert_eq!(reinspections, 1);
                            if stop == Stop::Reinspection { assert_eq!(i.f.observe(), before); }
                            if let Some(calls) = calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                            ready
                        };
                        require_members(false);
                        assert_eq!(slot_count(&i), 0);
                        let before = i.f.observe();
                        let mut decisions = 0;
                        let result = ready.prepare_if(None, |snapshot| {
                            decisions += 1;
                            match snapshot {
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                    assert!(matches!(relationship, 0 | 5));
                                    assert!(current.is_none());
                                }
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                    assert_eq!(Some(upload), i.upload.as_ref());
                                    assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if part_number == expected));
                                }
                            }
                            if relationship == 4 { Ok(()) } else { Err("part abort waiter declines") }
                        });
                        if relationship == 4 {
                            let error = result.err().expect("aborted owner cannot be adopted");
                            assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                        } else { assert!(matches!(result.unwrap(), Err("part abort waiter declines"))); }
                        assert_eq!(decisions, 1);
                        assert_eq!(i.f.observe(), before);
                        require_members(false);
                        assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                        Ok(())
                    }).unwrap().unwrap();
                }
            }
        }
    }
}
