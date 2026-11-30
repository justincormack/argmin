// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Mixed append contenders with exact subject and retained-payload isolation.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    ApplyReply,
    Retirement,
    RetirementReply,
    Reinspection,
}

fn run(fault: Fault) {
    run_relationship(fault, false);
}

fn run_relationship(fault: Fault, exact_session: bool) {
    run_append(
        fault,
        false,
        if exact_session {
            Relationship::ExactSession
        } else {
            Relationship::Independent
        },
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Relationship {
    Independent,
    ExactSession,
    SamePart,
    DifferentPart,
}

fn run_append(fault: Fault, part: bool, relationship: Relationship) {
    let exact_session = relationship == Relationship::ExactSession;
    for target in [StagingTarget::StreamPut, multipart_target()] {
        if relationship != Relationship::Independent
            && (matches!(target, StagingTarget::UploadPart { .. }) != part)
        {
            continue;
        }
        for tls in [false, true] {
            for first in [0, 2] {
                let (mut i, evidence) = initiation::append_inputs(target.clone(), first, tls, part);
                let original_upload = i.upload.clone();
                if exact_session {
                    evidence.bind_exact_waiter(&mut i.request);
                } else if relationship != Relationship::Independent {
                    evidence.bind_subject_waiter(
                        &mut i.request,
                        relationship == Relationship::DifferentPart,
                    );
                }
                if relationship != Relationship::Independent {
                    i.upload = evidence.source_upload();
                }
                if part {
                    let source = evidence.source_upload().unwrap();
                    if relationship == Relationship::Independent {
                        if let Some(waiting) = &i.upload {
                            assert_ne!(waiting.upload_id, source.upload_id);
                        }
                    } else {
                        assert_eq!(i.upload.as_ref(), Some(&source));
                        let crate::StreamUploadTarget::UploadPart { part_number, .. } =
                            i.request.target
                        else {
                            unreachable!()
                        };
                        assert_eq!(
                            part_number,
                            if relationship == Relationship::DifferentPart {
                                4
                            } else {
                                3
                            }
                        );
                    }
                }
                let id = i.f.context.id();
                assert!(i
                    .f
                    .context
                    .has_mixed_stream_introduction_contender_shape(&i.proof));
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
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let baseline = reservations(&i);
                let shadows = i.f.shadows();
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let held = reservations(&i);
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let replicas: Vec<_> = i.f.remote.iter().rev().map(|p| p.client.as_ref()).collect();
                    let calls = (fault == Fault::ApplyReply).then(|| fault_apply(i.f.remote(NodeId::new(first)).unwrap(), true));
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut interrupted = 0;
                    let result = drain.test_finish_mixed(&replicas, |phase, point| {
                        assert_ne!(phase, "release", "append retains creation proof");
                        if (fault == Fault::Retirement && (phase, point) == ("retirement", "before-delete"))
                            || (fault == Fault::RetirementReply && (phase, point) == ("retirement", "after-commit"))
                            || (fault == Fault::Reinspection && (phase, point) == ("reinspection", "before")) {
                            interrupted += 1;
                            return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "mixed append interruption" });
                        }
                        Ok(())
                    });
                    let ready = if fault == Fault::None { result.unwrap_or_else(|e| panic!("{}", e.error())) } else {
                        let failure = result.err().expect("injected failure");
                        if let Some(calls) = &calls { assert_eq!(calls.load(Ordering::SeqCst), 1); }
                        else { assert_eq!(interrupted, 1); assert!(failure.error().to_string().contains("mixed append interruption")); }
                        assert_eq!(reservations(&i), held);
                        for member in 0..5 {
                            let applied = fault != Fault::ApplyReply || member <= first || (first != 0 && member == 4);
                            assert_eq!(index(&i, member), id.log_index().get() - u64::from(!applied));
                            evidence.require(&i.f, member, applied);
                        }
                        assert_eq!(slot_count(&i), u64::from(!matches!(fault, Fault::RetirementReply | Fault::Reinspection)));
                        let before = i.f.observe();
                        let mut retirements = 0;
                        let mut reinspections = 0;
                        let ready = failure.test_retry_mixed(&replicas, |phase, point| {
                            assert!(!matches!(phase, "marker" | "release"));
                            if fault != Fault::ApplyReply { assert!(!matches!(phase, "application" | "remote application")); }
                            if (phase, point) == ("retirement", "before-delete") { retirements += 1; }
                            if (phase, point) == ("reinspection", "before") { reinspections += 1; }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(retirements, usize::from(fault != Fault::Reinspection));
                        assert_eq!(reinspections, 1);
                        if fault == Fault::Reinspection { assert_eq!(i.f.observe(), before); }
                        if let Some(calls) = calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                        ready
                    };
                    assert_eq!(slot_count(&i), 0);
                    assert_eq!(reservations(&i), held);
                    for member in 0..5 {
                        evidence.require(&i.f, member, true);
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert_eq!(pg.get_stream_upload(&i.request.session_id).is_ok(), exact_session);
                        if let Some(upload) = &i.upload { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                        if let Some(upload) = &original_upload { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                    }
                    let before = i.f.observe();
                    let mut decisions = 0;
                    let result = ready.prepare_if(None, |snapshot| {
                        decisions += 1;
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => assert!(current.is_none()),
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                assert_eq!(Some(upload), i.upload.as_ref());
                                assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if expected == part_number));
                            }
                        }
                        if exact_session { Ok(()) } else { Err("waiting append decision declines") }
                    });
                    if exact_session {
                        let error = result.err().expect("occupied session must reject fresh introduction");
                        assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                    } else {
                        assert!(matches!(result.unwrap(), Err("waiting append decision declines")));
                    }
                    assert_eq!(decisions, 1);
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(reservations(&i), held);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok(())
                }).unwrap().unwrap();
                assert_eq!(reservations(&i), baseline);
                assert_eq!(i.f.shadows(), shadows);
                for member in 0..5 {
                    evidence.require(&i.f, member, true);
                }
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_put_append_preserves_ciphertext_and_owner() {
    run(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_put_append_retries_lost_apply() {
    run(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_put_append_retries_retirement() {
    run(Fault::Retirement);
}
#[test]
fn staging_stream_introduction_mixed_put_append_reconfirms_lost_retirement() {
    run(Fault::RetirementReply);
}
#[test]
fn staging_stream_introduction_mixed_put_append_retries_only_reinspection() {
    run(Fault::Reinspection);
}

#[test]
fn staging_stream_introduction_mixed_put_append_exact_session_rejects_new_capture() {
    run_relationship(Fault::None, true);
}
#[test]
fn staging_stream_introduction_mixed_put_append_exact_session_retries_lost_apply() {
    run_relationship(Fault::ApplyReply, true);
}
#[test]
fn staging_stream_introduction_mixed_put_append_exact_session_retries_retirement() {
    run_relationship(Fault::Retirement, true);
}
#[test]
fn staging_stream_introduction_mixed_put_append_exact_session_reconfirms_lost_retirement() {
    run_relationship(Fault::RetirementReply, true);
}
#[test]
fn staging_stream_introduction_mixed_put_append_exact_session_retries_only_reinspection() {
    run_relationship(Fault::Reinspection, true);
}

macro_rules! part_cases {
    ($relationship:ident, $success:ident, $apply:ident, $retire:ident, $lost:ident, $reinspect:ident) => {
        #[test]
        fn $success() {
            run_append(Fault::None, true, Relationship::$relationship);
        }
        #[test]
        fn $apply() {
            run_append(Fault::ApplyReply, true, Relationship::$relationship);
        }
        #[test]
        fn $retire() {
            run_append(Fault::Retirement, true, Relationship::$relationship);
        }
        #[test]
        fn $lost() {
            run_append(Fault::RetirementReply, true, Relationship::$relationship);
        }
        #[test]
        fn $reinspect() {
            run_append(Fault::Reinspection, true, Relationship::$relationship);
        }
    };
}

part_cases!(
    Independent,
    staging_stream_introduction_mixed_part_append_independent_preserves_custody,
    staging_stream_introduction_mixed_part_append_independent_retries_apply,
    staging_stream_introduction_mixed_part_append_independent_retries_retirement,
    staging_stream_introduction_mixed_part_append_independent_reconfirms_retirement,
    staging_stream_introduction_mixed_part_append_independent_retries_reinspection
);
part_cases!(
    SamePart,
    staging_stream_introduction_mixed_part_append_same_part_preserves_custody,
    staging_stream_introduction_mixed_part_append_same_part_retries_apply,
    staging_stream_introduction_mixed_part_append_same_part_retries_retirement,
    staging_stream_introduction_mixed_part_append_same_part_reconfirms_retirement,
    staging_stream_introduction_mixed_part_append_same_part_retries_reinspection
);
part_cases!(
    DifferentPart,
    staging_stream_introduction_mixed_part_append_other_part_preserves_custody,
    staging_stream_introduction_mixed_part_append_other_part_retries_apply,
    staging_stream_introduction_mixed_part_append_other_part_retries_retirement,
    staging_stream_introduction_mixed_part_append_other_part_reconfirms_retirement,
    staging_stream_introduction_mixed_part_append_other_part_retries_reinspection
);
part_cases!(
    ExactSession,
    staging_stream_introduction_mixed_part_append_exact_session_rejects_capture,
    staging_stream_introduction_mixed_part_append_exact_session_retries_apply,
    staging_stream_introduction_mixed_part_append_exact_session_retries_retirement,
    staging_stream_introduction_mixed_part_append_exact_session_reconfirms_retirement,
    staging_stream_introduction_mixed_part_append_exact_session_retries_reinspection
);
