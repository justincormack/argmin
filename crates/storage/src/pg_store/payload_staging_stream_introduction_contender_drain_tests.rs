// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Creation contenders only. The waiting request's distinct proof remains live.
use super::*;

fn injected() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: "injected introduction contender failure",
    }
}

#[test]
fn staging_stream_introduction_contender_drain_rejects_own_proof_and_other_families() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = inputs(target);
        install(&i, false);
        installation::with_pg(&i, |pg| {
            let observe = || {
                (
                    introduction::state(pg),
                    complete_pending::observe(pg),
                    pg.conn.total_changes(),
                )
            };
            let before = observe();
            let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
                i.f.context.id().pg_id(),
                i.f.context.id().cluster_epoch(),
                &topology(),
            )
            .unwrap()
            .read_current_slot(pg, NodeId::new(4))
            .unwrap();
            assert!(pending
                .require_stream_introduction_contender(&i.proof)
                .is_err());
            let mut other = i.proof.clone();
            other.reservation_id.push_str("-other");
            pending
                .require_stream_introduction_contender(&other)
                .unwrap();
            assert_eq!(observe(), before);
        });
    }
    let _clock = crate::clock::test_time_override_guard(2_000);
    let (_dir, pg, context) = complete_pending::setup(3);
    let i = inputs(StagingTarget::StreamPut);
    assert!(context.permits_stream_introduction_contender(&i.proof));
    assert!(pg.conn.is_autocommit());
}

macro_rules! waiting {
    ($target:expr, $started:expr, |$i:ident, $scope:ident, $section:ident, $old:ident| $body:block) => {{
        let mut $i = inputs($target);
        let $old = $i.request.session_id.clone();
        install(&$i, $started);
        $i.request.session_id = crate::SessionId::new("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap();
        assert_ne!($i.request.session_id, $old);
        seed(&$i);
        let admission = $i.f.handle.admit_current_route().unwrap();
        let mut waiting_proof = None;
        with_scope(&$i, &admission, |$scope| {
            let route = admission.embedded_publication_route(NodeId::new(4), $i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch()).unwrap();
            let $section = route.lock_until(deadline()).unwrap();
            waiting_proof = Some($scope.introduction_subject(&$section).unwrap().1.clone());
            $body
            Ok(())
        }).unwrap().unwrap();
        assert!(!reservations(&$i).iter().any(|r| BucketWriteReservationProof::from(r).has_same_stable_identity(waiting_proof.as_ref().unwrap())), "unaccepted waiting proof must release on scope exit");
    }};
}

fn assert_applied(i: &Inputs, session: &crate::SessionId) {
    for node in 0..5 {
        let node = i.f.map.node(NodeId::new(node)).unwrap().test_node();
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            i.f.context.id().log_index().get()
        );
        assert!(pg.get_stream_upload(session).is_ok());
        let snapshot = pg.command_build_snapshot().unwrap();
        assert!(sql::load(&pg.conn, i.f.context.id().pg_id(), session)
            .unwrap()
            .is_some());
        snapshot.finish().unwrap();
    }
    installation::with_pg(i, |pg| {
        assert_eq!(
            pg.conn
                .query_row(
                    "SELECT count(*) FROM metadata_command_pending_slot",
                    [],
                    |r| r.get::<_, u64>(0)
                )
                .unwrap(),
            0
        );
    });
}

#[test]
fn staging_stream_introduction_contender_drain_preserves_waiting_proof_and_reinspects() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for started in [false, true] {
            waiting!(target.clone(), started, |i, scope, section, old| {
                let held = reservations(&i);
                let waiting_proof = scope.introduction_subject(&section).unwrap().1.clone();
                assert!(!waiting_proof.has_same_stable_identity(&i.proof));
                let drain = section
                    .inspect_request_stream_introduction_contender(scope)
                    .unwrap()
                    .into_drain()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut events = Vec::new();
                let ready = drain
                    .test_finish(|phase, point| {
                        events.push((phase, point));
                        Ok(())
                    })
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_applied(&i, &old);
                assert_eq!(
                    events
                        .iter()
                        .filter(|e| **e == ("application", "after-commit"))
                        .count(),
                    5
                );
                assert_eq!(events.iter().any(|e| e.0 == "release"), i.upload.is_some());
                assert_eq!(
                    reservations(&i).len(),
                    held.len() - usize::from(i.upload.is_some())
                );
                assert!(reservations(&i)
                    .iter()
                    .any(|r| BucketWriteReservationProof::from(r)
                        .has_same_stable_identity(&waiting_proof)));
                // Fresh logical decision sees the current winner, never facts
                // captured before the contender. This path remains unaccepted.
                let current = if i.upload.is_none() {
                    Some(decision::put_current(&i, false))
                } else {
                    None
                };
                let before = i.observe();
                let result = ready
                    .prepare_if(None, |snapshot| {
                        match snapshot {
                            Snapshot::PutObject { current: actual } => {
                                assert_eq!(actual, current.as_ref())
                            }
                            Snapshot::UploadPart { upload, .. } => {
                                assert_eq!(Some(upload), i.upload.as_ref())
                            }
                        }
                        Err::<(), _>("winner rejects request")
                    })
                    .unwrap();
                assert!(matches!(result, Err("winner rejects request")));
                assert_eq!(i.observe(), before);
                assert!(section
                    .inspect_request_stream_introduction_contender(scope)
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("reinspect winner"));
            });
        }
    }
}

#[test]
fn staging_stream_introduction_contender_drain_retries_exact_phase_and_skips_confirmation() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for (phase, point, occurrence) in [
            ("marker", "after-commit", 1),
            ("application", "after-commit", 1),
            ("application", "after-commit", 2),
            ("retirement", "after-commit", 1),
            ("release", "after", 1),
            ("reinspection", "before", 1),
        ] {
            if phase == "release" && target == StagingTarget::StreamPut {
                continue;
            }
            waiting!(target.clone(), false, |i, scope, section, old| {
                let drain = section
                    .inspect_request_stream_introduction_contender(scope)
                    .unwrap()
                    .into_drain()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut hits = 0;
                let failure = drain
                    .test_finish(|at, where_| {
                        if (at, where_) == (phase, point) {
                            hits += 1;
                            if hits == occurrence {
                                return Err(injected());
                            }
                        }
                        Ok(())
                    })
                    .err()
                    .expect("injected failed confirmation");
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("injected introduction contender failure"),
                    "{}",
                    failure.error()
                );
                let ready = failure
                    .test_retry(|at, _| {
                        if matches!(phase, "release" | "retirement" | "reinspection") {
                            assert!(
                                !matches!(at, "marker" | "application"),
                                "repeated confirmed cohort"
                            );
                        }
                        if phase == "reinspection" {
                            assert_eq!(at, "reinspection", "repeated confirmed terminal work");
                        }
                        if phase == "release" {
                            assert_ne!(at, "release", "confirmed release repeated");
                        }
                        Ok(())
                    })
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                drop(ready);
                assert_applied(&i, &old);
                assert!(
                    section
                        .inspect_request_stream_introduction_contender(scope)
                        .is_err(),
                    "dropping ready allowed successor drain"
                );
            });
        }
    }
}

#[test]
fn staging_stream_introduction_contender_drain_keeps_attempt_budget_after_failure() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        waiting!(target, false, |i, scope, section, _old| {
            let held = reservations(&i);
            scope.test_limit_contender_attempts(2); // capture, marker; no apply.
            let drain = section
                .inspect_request_stream_introduction_contender(scope)
                .unwrap()
                .into_drain()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let failure = drain.finish_embedded().err().expect("attempt limit");
            let before = i.observe();
            let failure = failure
                .retry_embedded()
                .err()
                .expect("same exhausted budget");
            assert_eq!(i.observe(), before);
            drop(failure);
            assert_eq!(scope.test_contender_attempts(), 2);
            assert!(section
                .inspect_request_stream_introduction_contender(scope)
                .is_err());
            // No replica apply, proof release or slot retirement occurred.
            assert_eq!(reservations(&i), held);
        });
    }
}

#[test]
fn staging_stream_introduction_contender_drain_lost_release_keeps_slot_and_waiting_proof() {
    waiting!(multipart_target(), false, |i, scope, section, old| {
        let held = reservations(&i);
        let drain = section
            .inspect_request_stream_introduction_contender(scope)
            .unwrap()
            .into_drain()
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let failure = crate::node_runtime::pg_store::CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| drain.finish_embedded())
            .err().expect("lost release confirmation");
        let expected: Vec<_> = held
            .into_iter()
            .filter(|r| !i.proof.matches_record(r))
            .collect();
        assert_eq!(
            reservations(&i),
            expected,
            "waiting and canary proofs remain"
        );
        installation::with_pg(&i, |pg| {
            assert_eq!(
                pg.conn
                    .query_row(
                        "SELECT count(*) FROM metadata_command_pending_slot",
                        [],
                        |r| r.get::<_, u64>(0)
                    )
                    .unwrap(),
                1
            );
        });
        let mut released = false;
        let ready = failure
            .test_retry(|at, _| {
                assert!(!matches!(at, "marker" | "application"));
                released |= at == "release";
                if at == "retirement" {
                    assert!(released, "retired before confirming release");
                }
                Ok(())
            })
            .unwrap_or_else(|e| panic!("{}", e.error()));
        drop(ready);
        assert_applied(&i, &old);
    });
}

#[test]
fn staging_stream_introduction_contender_drain_expired_retry_cannot_renew_cutoff() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let now = crate::clock::current_time_millis();
        let clock = crate::clock::test_time_override_guard(now);
        waiting!(target, false, |i, scope, section, _old| {
            let held = reservations(&i);
            let cutoff = scope.contender_bounds().1.portable_wall_valid_until_ms;
            let drain = section
                .inspect_request_stream_introduction_contender(scope)
                .unwrap()
                .into_drain()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let failure = drain
                .test_finish(|phase, point| {
                    if (phase, point) == ("marker", "after-commit") {
                        clock.set(cutoff + 1);
                        return Err(injected());
                    }
                    Ok(())
                })
                .err()
                .expect("marker confirmation lost after cutoff");
            let before = i.observe();
            let failure = failure
                .retry_embedded()
                .err()
                .expect("expired original cutoff");
            assert!(
                failure.error().to_string().contains("original cutoff"),
                "{}",
                failure.error()
            );
            assert_eq!(i.observe(), before);
            assert_eq!(reservations(&i), held);
            drop(failure);
            clock.set(now);
        });
    }
}
