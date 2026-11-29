// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Mixed version reservation: counter effects only, no payload or proof transfer.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    ApplyReply,
    BeforeRetirement,
    RetirementReply,
    Reinspection,
}

fn run(fault: Fault) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                let i = fixture_with_remotes(target.clone(), [(first, tls), (first + 1, !tls)]);
                seed(&i);
                let id = i.f.context.id();
                // Cover both exact-key and unrelated same-PG reservations. The
                // request's decision/proof subject must not follow the contender.
                let key = if first == 0 {
                    i.request.key.clone()
                } else {
                    (0..1000)
                        .map(|n| crate::ObjectKey::new(format!("version-contender-{n}")).unwrap())
                        .find(|key| {
                            key != &i.request.key
                                && topology().object_pg_for(&i.request.bucket, key)
                                    == id.pg_id().get()
                        })
                        .unwrap()
                };
                assert_eq!(
                    topology().object_pg_for(&i.request.bucket, &key),
                    id.pg_id().get()
                );
                let command = MetadataCommandEnvelope::new(
                    id,
                    MetadataCommandPayload::ReserveObjectVersion(
                        crate::metadata_command::ReserveObjectVersionCommand::new(
                            i.request.bucket.clone(),
                            key.clone(),
                            crate::VersionId::from_u64(17),
                        ),
                    ),
                );
                let context =
                    ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
                with_pg(&i, |pg| {
                    complete_pending::install(&mut context.into_submission(), pg).unwrap()
                });
                let original_next = with_pg(&i, |pg| {
                    pg.next_version_id(&i.request.bucket, &i.request.key)
                        .unwrap()
                });
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let shadows = i.f.shadows();
                let baseline_proofs = reservations(&i);
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&i);
                    let waiting = scope.introduction_subject(&section).unwrap().1.clone();
                    let replicas: Vec<_> = i.f.remote.iter().rev().map(|p| p.client.as_ref()).collect();
                    let calls = if fault == Fault::ApplyReply { Some(fault_apply(i.f.remote(NodeId::new(first)).unwrap(), true)) } else { None };
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap()
                        .into_mixed_drain(&replicas).unwrap_or_else(|e| panic!("{}", e.error()));
                    let mut interrupted = 0;
                    let result = drain.test_finish_mixed(&replicas, |phase, point| {
                        assert_ne!(phase, "release", "version reservation owns no bucket proof");
                        if (fault == Fault::BeforeRetirement && (phase, point) == ("retirement", "before-delete"))
                            || (fault == Fault::RetirementReply && (phase, point) == ("retirement", "after-commit"))
                            || (fault == Fault::Reinspection && (phase, point) == ("reinspection", "before")) {
                            interrupted += 1;
                            return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "mixed version terminal interruption" });
                        }
                        Ok(())
                    });
                    let ready = if fault == Fault::None { result.unwrap_or_else(|e| panic!("{}", e.error())) } else {
                        let failure = result.err().expect("injected interruption");
                        assert_eq!(reservations(&i), held);
                        if let Some(calls) = &calls {
                            assert_eq!(calls.load(Ordering::SeqCst), 1);
                            assert_eq!(index(&i, first), id.log_index().get());
                            assert_eq!(index(&i, first + 1), id.log_index().get() - 1);
                            assert_eq!(index(&i, 4), if first == 0 { id.log_index().get() - 1 } else { id.log_index().get() });
                        } else {
                            assert_eq!(interrupted, 1);
                            assert!(failure.error().to_string().contains("mixed version terminal interruption"));
                            for member in 0..5 { assert_eq!(index(&i, member), id.log_index().get()); }
                        }
                        assert_eq!(slot_count(&i), u64::from(!matches!(fault, Fault::RetirementReply | Fault::Reinspection)));
                        let before_retry = i.f.observe();
                        let mut retries = 0;
                        let mut reinspections = 0;
                        let ready = failure.test_retry_mixed(&replicas, |phase, point| {
                            assert!(!matches!(phase, "marker" | "release"));
                            if fault != Fault::ApplyReply { assert!(!matches!(phase, "application" | "remote application")); }
                            if (phase, point) == ("retirement", "before-delete") { retries += 1; }
                            if (phase, point) == ("reinspection", "before") { reinspections += 1; }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(retries, usize::from(fault != Fault::Reinspection));
                        assert_eq!(reinspections, 1, "exactly one winner reinspection on retry");
                        if fault == Fault::Reinspection { assert_eq!(i.f.observe(), before_retry); }
                        if let Some(calls) = calls { assert_eq!(calls.load(Ordering::SeqCst), 2); }
                        ready
                    };
                    assert_eq!(slot_count(&i), 0);
                    assert_eq!(reservations(&i), held);
                    assert!(held.iter().any(|r| waiting.matches_record(r)));
                    assert_eq!(i.f.shadows(), shadows);
                    for member in 0..5 {
                        assert_eq!(index(&i, member), id.log_index().get());
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert_eq!(pg.next_version_id(&i.request.bucket, &key).unwrap(), crate::VersionId::from_u64(18));
                        if key != i.request.key { assert_eq!(pg.next_version_id(&i.request.bucket, &i.request.key).unwrap(), original_next); }
                        let snapshot = pg.command_build_snapshot().unwrap();
                        assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
                        assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                        if let Some(upload) = &i.upload { assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload); }
                        snapshot.finish().unwrap();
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
                        Err::<(), _>("waiting version decision declines")
                    }).unwrap();
                    assert!(matches!(result, Err("waiting version decision declines")));
                    assert_eq!(decisions, 1);
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(reservations(&i), held);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok(())
                }).unwrap().unwrap();
                assert_eq!(reservations(&i), baseline_proofs);
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_version_reservation_reinspects_exact_subject() {
    run(Fault::None);
}
#[test]
fn staging_stream_introduction_mixed_version_reservation_retries_lost_apply() {
    run(Fault::ApplyReply);
}
#[test]
fn staging_stream_introduction_mixed_version_reservation_retries_retirement() {
    run(Fault::BeforeRetirement);
}
#[test]
fn staging_stream_introduction_mixed_version_reservation_reconfirms_lost_retirement() {
    run(Fault::RetirementReply);
}

#[test]
fn staging_stream_introduction_mixed_version_reservation_retries_only_reinspection() {
    run(Fault::Reinspection);
}
