// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::node_runtime::pg_store::TerminalReservationObservation as Reservation;

#[test]
fn staging_direct_contender_finish_stops_on_first_failure_and_resumes_exact_custody() {
    for loss in ["none", "marker", "application", "retirement", "successor"] {
        with_ready!(|f, ready, fixture, admission| {
            let bounds = ready.test_terminal_bounds();
            let original_files = physical(&f);
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let id = install_next(&f);
            let drain = ready
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()))
                .into_embedded_drain(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut reached = false;
            let mut successor = None;
            let result = drain.test_finish_embedded_with_hook(&section, false, |stage, point| {
                if point == "after-commit" && stage == loss {
                    reached = true;
                    return Err(StoreError::OperationDeadlineExceeded {
                        context: "one-contender reply lost",
                    });
                }
                if loss == "successor" && stage == "retirement" && point == "after-confirmation" {
                    successor = Some(install_next(&f));
                }
                Ok(())
            });
            let ready = if matches!(loss, "none" | "successor") {
                assert!(!reached);
                result.unwrap_or_else(|e| panic!("{}", e.error()))
            } else {
                let failure = result
                    .err()
                    .expect("the first error returns custody without retrying");
                assert!(reached);
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("one-contender reply lost"),
                    "{}",
                    failure.error()
                );
                assert_eq!(failure.id(), id);
                assert_eq!(failure.test_terminal_bounds(), bounds);
                let (publication, witness, reservation, retirement) =
                    failure.test_confirmations(NodeId::new(0));
                match loss {
                    "marker" => {
                        assert_eq!(failure.test_attempts(), 2);
                        assert_eq!(publication, Published::Unconfirmed);
                        assert_eq!(witness, Applied::NoAttemptObserved);
                        assert_eq!(retirement, None);
                    }
                    "application" => {
                        assert_eq!(failure.test_attempts(), 3);
                        assert_eq!(publication, Published::MarkerConfirmed);
                        assert_eq!(witness, Applied::Unconfirmed);
                        assert_eq!(
                            failure.test_confirmations(NodeId::new(4)).1,
                            Applied::NoAttemptObserved
                        );
                        assert_eq!(retirement, None);
                    }
                    "retirement" => {
                        assert_eq!(failure.test_attempts(), 8);
                        assert_eq!(witness, Applied::Applied);
                        assert_eq!(reservation, Some(Reservation::NotRequired));
                        assert_eq!(retirement, Some(Retired::Unconfirmed));
                    }
                    _ => unreachable!(),
                }
                assert_eq!(physical(&f), original_files);
                failure
                    .retry_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
            };
            assert_eq!(ready.test_terminal_bounds(), bounds);
            assert_eq!(ready.test_attempts(), if reached { 9 } else { 8 });
            assert_eq!(physical(&f), original_files);
            let before = members(&f);
            if let Some(successor) = successor {
                let failure = ready
                    .inspect_contender_embedded(&section)
                    .err()
                    .expect("a successful drain requires winner reinspection");
                assert!(failure
                    .error()
                    .to_string()
                    .contains("must reinspect the winner"));
                let ready = failure.into_writer();
                assert_eq!(
                    ready.test_attempts(),
                    8,
                    "rejection precedes inspection/accounting"
                );
                assert_eq!(ready.test_terminal_bounds(), bounds);
                // A successor blocks settled-prefix inspection. That failed
                // attempt must not unlock another contender drain either.
                let ready = ready
                    .inspect_embedded(&section)
                    .err()
                    .expect("successor prevents a settled winner snapshot")
                    .into_writer();
                assert_eq!(ready.test_attempts(), 9);
                let failure = ready
                    .inspect_contender_embedded(&section)
                    .err()
                    .expect("failed winner inspection cannot clear the obligation");
                assert!(failure
                    .error()
                    .to_string()
                    .contains("must reinspect the winner"));
                assert_eq!(failure.into_writer().test_attempts(), 9);
                assert_next_unstarted(&f, successor);
            } else {
                // A successful drain returns only reinspection custody, never a
                // prepared command based on the pre-contender snapshot.
                let inspected = ready
                    .inspect_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(inspected.test_attempts(), if reached { 10 } else { 9 });
            }
            assert_eq!(members(&f), before);
        });
    }
}

#[test]
fn staging_direct_contender_finish_retains_failed_release_before_retiring() {
    with_ready!(@setup creation::seed_upload, |f, ready, fixture, admission| {
        let original_owner = files::load_owner(&f);
        let original_files = physical(&f);
        let original_reservations = reservations(&f, &original_owner.subject.bucket);
        let bounds = ready.test_terminal_bounds();
        let primary = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
        let section = primary.lock_until(deadline()).unwrap();
        let (part, proof) = creation::install_creation(&f);
        let drain = ready.inspect_contender_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()))
            .into_embedded_drain(&section).unwrap_or_else(|e| panic!("{}", e.error()));
        let failure = drain.test_finish_embedded_with_hook(&section, true, |_, _| Ok(())).err().expect("lost release reply retains the contender");
        assert_eq!(failure.id(), part.subject.id.introduction);
        assert_eq!(failure.test_attempts(), 8);
        assert_eq!(failure.test_terminal_bounds(), bounds);
        let (_, _, reservation, retirement) = failure.test_confirmations(NodeId::new(4));
        assert_eq!(reservation, Some(Reservation::Unconfirmed));
        assert_eq!(retirement, Some(Retired::NoAttemptObserved));
        assert_eq!(reservations(&f, &proof.bucket), original_reservations);
        let ready = failure.retry_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(ready.test_attempts(), 10);
        assert_eq!(ready.test_terminal_bounds(), bounds);
        assert_eq!(physical(&f), original_files);
        assert_eq!(reservations(&f, &proof.bucket), original_reservations);
        let _ = ready.inspect_embedded(&section).unwrap_or_else(|e| panic!("{}", e.error()));
    });
}

#[test]
fn staging_direct_contender_finish_does_not_renew_exhausted_budget_or_deadline() {
    for phase in ["marker", "witness", "retirement"] {
        for expired in [false, true] {
            with_ready!(|f, ready, fixture, admission| {
                let bounds = ready.test_terminal_bounds();
                let primary = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        ready.id().pg_id(),
                        ready.id().cluster_epoch(),
                    )
                    .unwrap();
                let section = primary.lock_until(deadline()).unwrap();
                let id = install_next(&f);
                let mut drain = ready
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_embedded_drain(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                if phase != "marker" {
                    drain.advance_embedded(&section).unwrap();
                }
                if phase == "retirement" {
                    for _ in 0..5 {
                        drain.advance_embedded(&section).unwrap();
                    }
                }
                let attempts = drain.test_attempts();
                if !expired {
                    drain.test_limit_attempts(attempts);
                }
                let before = members(&f);
                let original_files = physical(&f);
                let exercise = || {
                    let failure = drain
                        .finish_embedded(&section)
                        .err()
                        .expect("exhaustion cannot advance");
                    assert!(
                        failure.error().to_string().contains(if expired {
                            "original work cutoff"
                        } else {
                            "attempt budget"
                        }),
                        "{}",
                        failure.error()
                    );
                    assert_eq!(failure.id(), id);
                    assert_eq!(failure.test_attempts(), attempts);
                    assert_eq!(failure.test_terminal_bounds(), bounds);
                    let failure = failure
                        .retry_embedded(&section)
                        .err()
                        .expect("retry cannot renew authority or budget");
                    assert_eq!(failure.test_attempts(), attempts);
                    assert_eq!(failure.test_terminal_bounds(), bounds);
                    drop(failure);
                };
                if expired {
                    crate::clock::with_time_override(bounds.1, exercise);
                } else {
                    exercise();
                }
                assert_eq!(members(&f), before);
                assert_eq!(
                    physical(&f),
                    original_files,
                    "dropping the failure cannot clean the waiting payload"
                );
            });
        }
    }
}

#[test]
fn staging_direct_contender_finish_rechecks_deadline_between_successful_effects() {
    with_ready!(|f, ready, fixture, admission| {
        let bounds = ready.test_terminal_bounds();
        let original_files = physical(&f);
        let primary = admission
            .embedded_publication_route(
                NodeId::new(4),
                ready.id().pg_id(),
                ready.id().cluster_epoch(),
            )
            .unwrap();
        let section = primary.lock_until(deadline()).unwrap();
        let id = install_next(&f);
        let drain = ready
            .inspect_contender_embedded(&section)
            .unwrap_or_else(|e| panic!("{}", e.error()))
            .into_embedded_drain(&section)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let mut witness_committed = false;
        let failure = drain
            .test_finish_embedded_with_hook(&section, false, |stage, point| {
                if stage == "application" && point == "after-commit" {
                    assert!(
                        !witness_committed,
                        "must not start another member after expiry"
                    );
                    witness_committed = true;
                    clock.set(bounds.1);
                }
                Ok(())
            })
            .err()
            .expect("expiry after witness apply must stop before primary apply");
        assert!(witness_committed);
        assert!(
            failure.error().to_string().contains("original work cutoff"),
            "{}",
            failure.error()
        );
        assert_eq!(failure.id(), id);
        assert_eq!(failure.test_attempts(), 3);
        assert_eq!(failure.test_terminal_bounds(), bounds);
        assert_eq!(
            failure.test_confirmations(NodeId::new(0)).1,
            Applied::Applied
        );
        for node in 1..5 {
            assert_eq!(
                failure.test_confirmations(NodeId::new(node)).1,
                Applied::NoAttemptObserved
            );
        }
        let before = members(&f);
        let failure = failure
            .retry_embedded(&section)
            .err()
            .expect("same expired custody remains stopped");
        assert_eq!(failure.test_attempts(), 3);
        drop(failure);
        assert_eq!(members(&f), before);
        assert_eq!(physical(&f), original_files);
    });
}
