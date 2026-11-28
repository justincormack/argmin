// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Request-owned finite introduction pass. Metadata-only fixtures; the separate
//! physical-chain canaries exercise encrypted files after this confirmation.
use super::*;

macro_rules! prepared {
    ($target:expr, |$i:ident, $section:ident, $owner:ident, $held:ident| $body:block) => {{
        let $i = inputs($target);
        seed(&$i);
        let admission = $i.f.handle.admit_current_route().unwrap();
        with_scope(&$i, &admission, |scope| {
            let route = admission.embedded_publication_route(
                NodeId::new(4), $i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch(),
            ).unwrap();
            let $section = route.lock_until(deadline()).unwrap();
            let $held = reservations(&$i);
            let $owner = $section.prepare_request_stream_introduction(
                scope, &$i.precondition(), Some(50_000),
            ).unwrap();
            $body
            Ok(())
        }).unwrap().unwrap();
    }};
}

pub(super) fn retained(i: &Inputs) {
    for node in 0..5 {
        let node = i.f.map.node(NodeId::new(node)).unwrap().test_node();
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        let owner = sql::load(&pg.conn, i.f.context.id().pg_id(), &i.request.session_id)
            .unwrap()
            .unwrap();
        snapshot.finish().unwrap();
        assert_eq!(owner.lifecycle, StagingLifecycle::Active);
        assert_eq!(owner.windows.len(), 1);
        assert!(owner.references.is_empty());
        let session = pg.get_stream_upload(&i.request.session_id).unwrap();
        assert_eq!(session.encryption, i.request.encryption);
        assert_eq!(session.next_segment_vid, owner.windows[0].start);
        assert!(matches!(
            (&i.request.target, owner.resources.creation),
            (
                crate::StreamUploadTarget::PutObject,
                ResourceResponsibility::Live(_)
            ) | (
                crate::StreamUploadTarget::UploadPart { .. },
                ResourceResponsibility::ReleaseDue(_)
            )
        ));
    }
}

#[test]
fn staging_stream_introduction_finish_orders_cohort_and_returns_first_window() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        prepared!(target, |i, section, owner, held| {
            let id = owner.id();
            let mut events = Vec::new();
            let window = owner
                .test_finish(|phase, point| {
                    events.push((phase, point));
                    Ok(())
                })
                .unwrap_or_else(|failure| panic!("{}", failure.error()));
            assert_eq!(window.id(), id);
            assert_eq!(
                window.observation().prefix.applied_log_index,
                id.log_index().get()
            );
            assert_eq!(window.observation().witness, Some(NodeId::new(0)));
            assert_eq!(
                events
                    .iter()
                    .filter(|p| **p == ("application", "after-commit"))
                    .count(),
                5
            );
            let release = events.iter().position(|p| p.0 == "release");
            let retirement = events.iter().position(|p| p.0 == "retirement").unwrap();
            assert!(events[..retirement].iter().any(|p| p.0 == "application"));
            if i.upload.is_some() {
                assert!(release.unwrap() < retirement);
            } else {
                assert_eq!(release, None, "PUT creation proof stays with its session");
            }
            assert_eq!(events.last(), Some(&("confirmation", "before")));
            retained(&i);
            let state = i.observe();
            let proofs = reservations(&i);
            assert_eq!(proofs.len(), held.len() - usize::from(i.upload.is_some()));
            drop(window);
            assert_eq!(i.observe(), state);
            assert_eq!(reservations(&i), proofs);
            assert_eq!(section.pg_id(), id.pg_id());
        });
    }
}

#[test]
fn staging_stream_introduction_finish_retries_exact_phase_and_skips_confirmed_work() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for (phase, point, occurrence) in [
            ("installation", "before", 1),
            ("marker", "after-commit", 1),
            ("application", "after-commit", 1),
            ("application", "after-commit", 2),
            ("application", "after-commit", 5),
            ("release", "before", 1),
            ("retirement", "after-commit", 1),
            ("confirmation", "before", 1),
        ] {
            if phase == "release" && target == StagingTarget::StreamPut {
                continue;
            }
            prepared!(target.clone(), |i, section, owner, held| {
                let id = owner.id();
                let mut calls = 0;
                let failure = owner
                    .test_finish(|at, p| {
                        if (at, p) == (phase, point) {
                            calls += 1;
                            if calls == occurrence {
                                return Err(StoreError::RouteCapabilitySubjectMismatch {
                                    operation: "finish injected",
                                });
                            }
                        }
                        Ok(())
                    })
                    .err()
                    .expect("injected phase failure");
                assert_eq!(calls, occurrence);
                assert_eq!(failure.id(), id);
                if phase == "release" {
                    assert!(matches!(
                        failure.test_release_store_error(),
                        Some(StoreError::RouteCapabilitySubjectMismatch {
                            operation: "finish injected"
                        })
                    ));
                } else {
                    assert!(
                        format!("{:?}", failure.error()).contains("finish injected"),
                        "{}",
                        failure.error()
                    );
                }
                let mut retry_events = Vec::new();
                let window = failure
                    .test_retry(|at, p| {
                        retry_events.push((at, p));
                        Ok(())
                    })
                    .unwrap_or_else(|failure| panic!("{phase}: {}", failure.error()));
                assert_eq!(window.id(), id);
                if phase != "installation" {
                    assert!(!retry_events.iter().any(|p| p.0 == "installation"));
                }
                if !matches!(phase, "installation" | "marker") {
                    assert!(!retry_events.iter().any(|p| p.0 == "marker"));
                }
                if matches!(phase, "release" | "retirement" | "confirmation") {
                    assert!(!retry_events.iter().any(|p| p.0 == "application"));
                }
                if matches!(phase, "retirement" | "confirmation") {
                    assert!(!retry_events.iter().any(|p| p.0 == "release"));
                }
                if phase == "confirmation" {
                    assert_eq!(retry_events, [("confirmation", "before")]);
                }
                retained(&i);
                assert_eq!(section.pg_id(), id.pg_id());
                assert_eq!(
                    reservations(&i).len(),
                    held.len() - usize::from(i.upload.is_some())
                );
            });
        }
    }
}

#[test]
fn staging_stream_introduction_finish_expired_retry_retains_phase_and_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for phase in [
            "installation",
            "marker",
            "application",
            "release",
            "retirement",
            "confirmation",
        ] {
            if phase == "release" && target == StagingTarget::StreamPut {
                continue;
            }
            prepared!(target.clone(), |i, section, owner, held| {
                let id = owner.id();
                let failure = owner
                    .test_finish(|at, _| {
                        if at == phase {
                            Err(StoreError::RouteCapabilitySubjectMismatch {
                                operation: "pause finish",
                            })
                        } else {
                            Ok(())
                        }
                    })
                    .err()
                    .expect("paused phase");
                let before = i.observe();
                let proofs = reservations(&i);
                let clock = crate::clock::test_time_override_guard(u64::MAX);
                let failed = failure.retry().err().expect("expired retry");
                let message = failed.error().to_string();
                assert!(
                    message.contains(match phase {
                        "installation" => "installation",
                        "marker" | "application" => "publication",
                        "release" => "creation release",
                        "retirement" => "retirement",
                        _ => "confirmation",
                    }),
                    "{message}"
                );
                assert_eq!(failed.id(), id);
                assert_eq!(i.observe(), before);
                assert_eq!(reservations(&i), proofs);
                drop(failed);
                drop(clock);
                assert_eq!(i.observe(), before);
                assert_eq!(reservations(&i), proofs);
                assert!(proofs.len() <= held.len());
                assert_eq!(section.pg_id(), id.pg_id());
            });
        }
    }
}

#[test]
fn staging_stream_introduction_finish_uncertain_install_keeps_request_proof() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        prepared!(target, |i, section, owner, held| {
            let id = owner.id();
            installation::with_pg(&i, |pg| {
                pg.conn.execute_batch("CREATE TEMP TABLE deferred_failure (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES deferred_failure(id) DEFERRABLE INITIALLY DEFERRED); CREATE TEMP TRIGGER fail_pending AFTER INSERT ON metadata_command_pending_staging_protection BEGIN INSERT INTO deferred_failure VALUES (1, 2); END;").unwrap();
            });
            let failure = owner.finish_embedded().err().expect("uncertain commit");
            assert!(
                failure
                    .error()
                    .to_string()
                    .contains("FOREIGN KEY constraint failed"),
                "{}",
                failure.error()
            );
            assert_eq!(failure.id(), id);
            assert_eq!(reservations(&i), held);
            installation::with_pg(&i, |pg| {
                pg.conn
                    .execute_batch("DROP TRIGGER fail_pending; DROP TABLE deferred_failure;")
                    .unwrap();
            });
            let window = failure.retry().unwrap_or_else(|f| panic!("{}", f.error()));
            assert_eq!(window.id(), id);
            retained(&i);
            assert_eq!(section.pg_id(), id.pg_id());
        });
    }
}

#[test]
fn staging_stream_introduction_finish_reinspection_rejects_corrupt_durable_state() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        prepared!(target, |i, section, owner, held| {
            let id = owner.id();
            let failure = owner
                .test_finish(|phase, _| {
                    if phase == "confirmation" {
                        Err(StoreError::RouteCapabilitySubjectMismatch {
                            operation: "pause confirmation",
                        })
                    } else {
                        Ok(())
                    }
                })
                .err()
                .expect("retired but unconfirmed window");
            installation::with_pg(&i, |pg| {
                // created_at participates in the replicated state digest;
                // cleanup_after is local scheduling state and deliberately does not.
                assert_eq!(
                    pg.conn
                        .execute(
                            "UPDATE stream_uploads SET created_at = created_at + 1 WHERE session_id = ?1",
                            [&i.request.session_id]
                        )
                        .unwrap(),
                    1
                );
            });
            let state = i.observe();
            let proofs = reservations(&i);
            let failed = failure
                .retry()
                .err()
                .expect("corrupt state cannot mint a window");
            assert!(failed.error().to_string().contains("confirmation"));
            assert!(
                format!("{:?}", failed.error()).contains("MetadataStateDigestMismatch"),
                "{}",
                failed.error()
            );
            assert_eq!(failed.id(), id);
            drop(failed);
            assert_eq!(i.observe(), state, "reinspection repaired durable state");
            assert_eq!(reservations(&i), proofs);
            assert!(proofs.len() <= held.len());
            assert_eq!(section.pg_id(), id.pg_id());
        });
    }
}

#[test]
fn staging_stream_introduction_finish_unwind_preserves_accepted_request_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for phase in ["installation", "marker", "application"] {
            let i = inputs(target.clone());
            seed(&i);
            let before = reservations(&i);
            let admission = i.f.handle.admit_current_route().unwrap();
            let injected = std::cell::Cell::new(false);
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                with_scope(&i, &admission, |scope| {
                    let route = admission
                        .embedded_publication_route(
                            NodeId::new(4),
                            i.f.context.id().pg_id(),
                            i.f.context.id().cluster_epoch(),
                        )
                        .unwrap();
                    let section = route.lock_until(deadline()).unwrap();
                    let owner = section
                        .prepare_request_stream_introduction(scope, &i.precondition(), None)
                        .unwrap();
                    let _ = owner.test_finish(|at, p| {
                        if at == phase && (p == "before" || p == "after-commit") {
                            injected.set(true);
                            panic!("introduction finish unwind");
                        }
                        Ok(())
                    });
                    Ok(())
                })
                .unwrap()
                .unwrap();
            }));
            assert!(outcome.is_err());
            assert!(injected.get());
            let after = reservations(&i);
            assert_eq!(
                after.len(),
                before.len() + usize::from(phase != "installation")
            );
            assert!(before.iter().all(|proof| after.contains(proof)));
        }
    }
}
