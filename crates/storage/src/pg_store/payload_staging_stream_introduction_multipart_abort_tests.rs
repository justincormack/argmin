// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Whole-upload abort must change only the matching waiting upload's facts.
use super::super::introduction_abort::{
    assert_abort_proof_isolation, change_abort_custody, AbortDamage,
};
use super::*;

#[test]
fn staging_stream_introduction_multipart_abort_preserves_custody_and_reinspects_upload() {
    abort_relationships(&[0, 1, 2, 3]);
}

#[test]
fn staging_stream_introduction_multipart_abort_isolates_unrelated_same_pg_waiters() {
    abort_relationships(&[4, 5]);
}

fn abort_relationships(relationships: &[usize]) {
    abort_scenario(relationships, None);
}

#[test]
fn staging_stream_introduction_multipart_abort_retries_release() {
    for at in ["before", "after", "lost-reply"] {
        abort_scenario(&[0, 1, 2, 3], Some(("release", at)));
    }
}

#[test]
fn staging_stream_introduction_multipart_abort_retries_retirement_and_reinspection() {
    for point in [
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
        ("reinspection", "before"),
    ] {
        abort_scenario(&[0, 1, 2, 3], Some(point));
    }
}

fn abort_scenario(relationships: &[usize], fault: Option<(&str, &str)>) {
    abort_occurrence(relationships, fault, 1);
}

#[test]
fn staging_stream_introduction_multipart_abort_retries_partial_publication() {
    for (phase, occurrence) in [("marker", 1), ("application", 1), ("application", 2)] {
        abort_occurrence(&[0, 1, 2, 3], Some((phase, "after-commit")), occurrence);
    }
}

pub(super) fn upload_custody(
    pg: &PgStore,
) -> Vec<crate::node_runtime::pg_store::command_log::MetadataCheckpointTableBlock> {
    crate::node_runtime::pg_store::payload_staging::tests::introduction::state(pg)
        .into_iter()
        .filter(|table| {
            table.table_name.starts_with("payload_staging_")
                || matches!(
                    table.table_name.as_str(),
                    "multipart_uploads"
                        | "multipart_parts"
                        | "multipart_part_segments"
                        | "stream_uploads"
                        | "stream_upload_segments"
                        | "object_generation_reservations"
                        | "object_write_counters"
                )
        })
        .collect()
}

fn abort_occurrence(relationships: &[usize], fault: Option<(&str, &str)>, occurrence: usize) {
    abort_with_damage(relationships, fault, occurrence, None);
}

#[test]
fn staging_stream_introduction_multipart_abort_requires_published_custody() {
    damaged_abort(0);
}

#[test]
fn staging_stream_introduction_multipart_abort_requires_unpublished_custody() {
    damaged_abort(2);
}

fn damaged_abort(owner_index: usize) {
    for damage in [AbortDamage::CreationResource, AbortDamage::UnusedWindow] {
        for at in ["before-delete", "after-commit"] {
            abort_with_damage(
                &[0, 1, 2, 3],
                Some(("retirement", at)),
                1,
                Some((owner_index, damage)),
            );
        }
    }
}

fn abort_with_damage(
    relationships: &[usize],
    fault: Option<(&str, &str)>,
    occurrence: usize,
    damage: Option<(usize, AbortDamage)>,
) {
    for count in [0, 2] {
        // 0..3: same-key relationships; 4/5: unrelated-key PUT/UploadPart.
        for &relationship in relationships {
            with_ready!(@setup seed, |f, ready, fixture, admission| {
                let original = files::load_owner(&f);
                let original_files = physical_evidence(&f, &original, 1);
                let unrelated = matches!(relationship, 4 | 5);
                let wait_put = matches!(relationship, 0 | 4);
                let independent = matches!(relationship, 3 | 5);
                let waiting_key = if unrelated {
                    (0..1000).map(|n| crate::tests::object_key(format!("whole-abort-wait-{n}")))
                        .find(|key| key != &original.subject.key && topology().object_pg_for(&original.subject.bucket, key) == original.subject.object_pg.get()).unwrap()
                } else { original.subject.key.clone() };
                assert_eq!(waiting_key != original.subject.key, unrelated);
                assert_eq!(topology().object_pg_for(&original.subject.bucket, &waiting_key), original.subject.object_pg.get());
                let independent_id = crate::tests::multipart_upload_id("whole-abort-independent");
                if independent { seed_upload_at_key(&f, Some(&independent_id), Some(&waiting_key)); }
                let baseline = reservations(&f, &original.subject.bucket);
                let aborted = prepare_abort(&f, count);
                let abort = payload(&aborted.command);
                let waiting_id = if independent { &independent_id } else { &abort.upload_id };
                let upload = {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                    pg.get_multipart_upload(waiting_id).unwrap()
                };
                let number = if relationship == 2 { 15 } else { 3 };
                let waiting = crate::CreateStreamUploadReq {
                    session_id: crate::tests::stream_session_id("whole-abort-wait"),
                    bucket: original.subject.bucket.clone(), key: waiting_key.clone(),
                    target: if wait_put { crate::StreamUploadTarget::PutObject } else {
                        crate::StreamUploadTarget::UploadPart { upload_id: waiting_id.clone(), part_number: number }
                    },
                    encryption: upload.encryption.clone(),
                };
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let route = admission.embedded_publication_route(NodeId::new(4), original.subject.object_pg, original.subject.originating_epoch).unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let held = reservations(&f, &waiting.bucket);
                    let expected = held.iter().filter(|record| !BucketWriteReservationProof::from(*record).has_same_stable_identity(&abort.bucket_write_reservation)).cloned().collect::<Vec<_>>();
                    assert_eq!(expected.len() + 1, held.len());
                    let before = members(&f);
                    let waiting_proof = scope.introduction_subject(&section).unwrap().1.clone();
                    assert_abort_proof_isolation(&aborted.command, &abort.bucket_write_reservation, &waiting_proof);
                    assert_eq!(members(&f), before);
                    assert_eq!(reservations(&f, &waiting.bucket), held);
                    let initial_custody = (0..5).map(|member| {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        upload_custody(&pg)
                    }).collect::<Vec<_>>();
                    let drain = section.inspect_request_stream_introduction_contender(scope).unwrap().into_drain().unwrap_or_else(|e| panic!("{}", e.error()));
                    let next = if let Some(point) = fault {
                        let lost_release = point == ("release", "lost-reply");
                        let partial = matches!(point.0, "marker" | "application");
                        let before_release = partial || point == ("release", "before");
                        let mut hits = 0;
                        let failure = if lost_release {
                            crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_embedded()).err().expect("lost whole-upload abort release reply")
                        } else {
                            drain.test_finish(|phase, at| {
                                if (phase, at) == point {
                                    hits += 1;
                                    if hits != occurrence { return Ok(()); }
                                    Err(StoreError::RouteCapabilitySubjectMismatch { operation: "injected whole-upload abort interruption" })
                                } else { Ok(()) }
                            }).err().expect("whole-upload abort interruption")
                        };
                        if !lost_release {
                            assert_eq!(hits, occurrence);
                            assert!(failure.error().to_string().contains("injected whole-upload abort interruption"));
                        }
                        assert_payloads_retained(&f, &aborted);
                        assert_eq!(reservations(&f, &waiting.bucket), if before_release { held.clone() } else { expected.clone() });
                        assert_eq!(files::load_owner(&f), original);
                        assert_eq!(physical_evidence(&f, &original, 1), original_files);
                        for member in 0..5 {
                            let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                            let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                            let snapshot = pg.command_build_snapshot().unwrap();
                            let applied = !partial || (point.0 == "application" && (member == 0 || (occurrence == 2 && member == 4)));
                            if applied {
                                let owners = aborted.attempts.iter().map(|part| part.owner.clone()).collect::<Vec<_>>();
                                abort::assert_aborted(&pg, &aborted.command, &owners);
                            } else {
                                assert_eq!(upload_custody(&pg), initial_custody[member as usize]);
                            }
                            assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                            if independent { assert_eq!(pg.get_multipart_upload(&independent_id).unwrap(), upload); }
                            if member == 4 {
                                let slots: u64 = pg.conn.query_row("SELECT COUNT(*) FROM metadata_command_pending_slot", [], |r| r.get(0)).unwrap();
                                assert_eq!(slots, u64::from(!matches!(point, ("retirement", "after-commit") | ("reinspection", "before"))));
                            }
                            snapshot.finish().unwrap();
                        }
                        let failure = if let Some((owner_index, damage)) = damage {
                            let owner = &aborted.attempts[owner_index].owner;
                            assert_eq!(owner.lifecycle == StagingLifecycle::Published, owner_index == 0);
                            let retained_rows = || (0..5).map(|member| {
                                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                                let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                                upload_custody(&pg)
                            }).collect::<Vec<_>>();
                            let intact = retained_rows();
                            change_abort_custody(&f, owner, damage, false);
                            let damaged = members(&f);
                            let failure = failure.test_retry(|phase, at| {
                                panic!("damaged custody reached {phase}/{at} before rejection")
                            }).err().expect("damaged whole-upload abort custody must prevent retirement");
                            let diagnostic = failure.error().to_string();
                            assert!(diagnostic.contains(damage.diagnostic()), "{diagnostic}");
                            assert_eq!(members(&f), damaged);
                            assert_eq!(reservations(&f, &waiting.bucket), expected);
                            assert_payloads_retained(&f, &aborted);
                            assert_eq!(files::load_owner(&f), original);
                            assert_eq!(physical_evidence(&f, &original, 1), original_files);
                            change_abort_custody(&f, owner, damage, true);
                            assert_eq!(retained_rows(), intact);
                            failure
                        } else { failure };
                        let before = members(&f);
                        let mut releases = 0;
                        let mut retirements = 0;
                        let mut reinspections = 0;
                        let mut markers = 0;
                        let mut applications = 0;
                        let next = failure.test_retry(|phase, at| {
                            if !partial { assert!(!matches!(phase, "marker" | "application"), "confirmed cohort work repeated"); }
                            if point.0 == "application" { assert_ne!(phase, "marker"); }
                            if phase == "marker" && at == "after-commit" { markers += 1; }
                            if phase == "application" && at == "after-commit" { applications += 1; }
                            if phase == "release" && at == "before" { releases += 1; }
                            if phase == "retirement" {
                                assert_eq!(releases, usize::from(before_release || lost_release), "retirement precedes release confirmation");
                                if at == "after-commit" { retirements += 1; }
                            }
                            if phase == "reinspection" { reinspections += 1; }
                            if point.0 == "reinspection" { assert_eq!(phase, "reinspection"); }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(markers, usize::from(point.0 == "marker"));
                        assert_eq!(applications, if point.0 == "marker" { 5 } else if point.0 == "application" { 6 - occurrence } else { 0 });
                        assert_eq!(releases, usize::from(before_release || lost_release));
                        assert_eq!(retirements, usize::from(point.0 != "reinspection"));
                        assert_eq!(reinspections, 1);
                        if matches!(point, ("retirement", "after-commit") | ("reinspection", "before")) { assert_eq!(members(&f), before); }
                        next
                    } else { drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error())) };
                    assert_aborted(&f, &aborted);
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    assert_eq!(files::load_owner(&f), original);
                    assert_eq!(physical_evidence(&f, &original, 1), original_files);
                    for member in 0..5 {
                        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                        let pg = node.get_pg(original.subject.object_pg.get()).unwrap();
                        assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        if independent { assert_eq!(pg.get_multipart_upload(&independent_id).unwrap(), upload); }
                    }
                    let before = members(&f);
                    let calls = std::cell::Cell::new(0);
                    let result = next.prepare_if(None, |snapshot| {
                        calls.set(calls.get() + 1);
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => { assert!(wait_put); assert!(current.is_none()); }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload: actual, part_number } => { assert!(independent); assert_eq!(actual, &upload); assert_eq!(actual.key, waiting_key); assert_eq!(part_number, number); }
                        }
                        Err::<(), _>("waiting decision after whole-upload abort")
                    });
                    if matches!(relationship, 1 | 2) {
                        assert_eq!(calls.get(), 0);
                        assert!(matches!(result, Err(crate::node_runtime::pg_store::StreamIntroductionError::Metadata(crate::MetadataError::NoSuchUpload { upload_id })) if upload_id == abort.upload_id.as_str()));
                    } else {
                        assert_eq!(calls.get(), 1);
                        assert!(matches!(result.unwrap(), Err("waiting decision after whole-upload abort")));
                    }
                    assert_eq!(members(&f), before);
                    assert_eq!(reservations(&f, &waiting.bucket), expected);
                    assert_aborted(&f, &aborted);
                    assert!(section.inspect_request_stream_introduction_contender(scope).is_err());
                    Ok::<(), String>(())
                };
                if wait_put {
                    admission.active_put_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                } else {
                    admission.active_multipart_object_route(&waiting.bucket, &waiting.key).unwrap().with_stream_introduction_scope(&waiting, action).unwrap().unwrap();
                }
                assert_eq!(reservations(&f, &waiting.bucket), baseline);
                drop(ready); drop(fixture);
            });
        }
    }
}
