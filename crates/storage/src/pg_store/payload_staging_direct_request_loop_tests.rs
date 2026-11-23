// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::cell::Cell;

#[test]
fn staging_direct_request_loop_yield_does_not_renew_deadline_or_work_budget() {
    for expire in [false, true] {
        with_ready!(|f, ready, fixture, admission| {
            let mut ready = ready;
            let bounds = ready.test_terminal_bounds();
            if !expire {
                ready.test_limit_attempts(8);
            }
            let primary = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    ready.id().pg_id(),
                    ready.id().cluster_epoch(),
                )
                .unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            install_next(&f);
            let decisions = Cell::new(0);
            let request = ready.into_request(
                terminal_input(fixture.encryption.clone(), fixture.payload_crc64),
                |_| {
                    decisions.set(decisions.get() + 1);
                    Ok::<_, &'static str>(())
                },
            );
            let request = request
                .advance_embedded(&section)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("yield");
            let before = members(&f);
            let original = physical(&f);
            let run = || {
                let failure = request
                    .advance_embedded(&section)
                    .err()
                    .expect("original work bound");
                let text = failure.storage_error().unwrap().to_string();
                assert!(
                    text.contains(if expire {
                        "original work cutoff"
                    } else {
                        "attempt budget"
                    }),
                    "{text}"
                );
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .expect("retry cannot renew work");
                assert!(failure.storage_error().is_some());
            };
            if expire {
                crate::clock::with_time_override(bounds.1, run);
            } else {
                run();
            }
            assert_eq!(decisions.get(), 0);
            assert_eq!(members(&f), before);
            assert_eq!(physical(&f), original);
        });
    }
}

#[test]
fn staging_direct_request_loop_completes_or_yields_exactly_one_contender() {
    for contender in [false, true] {
        with_ready!(@setup |_: &Setup| {}, @released true, |f, ready, fixture, admission| {
            let owner = files::load_owner(&f);
            let original = physical(&f);
            let primary = admission.embedded_publication_route(NodeId::new(4), ready.id().pg_id(), ready.id().cluster_epoch()).unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let expected = contender.then(|| install_next(&f));
            let decisions = Cell::new(0);
            let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
            let request = ready.into_request(input, |snapshot| {
                decisions.set(decisions.get() + 1);
                assert!(snapshot.existing_etag.is_none());
                Ok::<_, &'static str>(())
            });
            let step = request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error()));
            let step = if let Some(id) = expected {
                let request = step.into_outcome_or_reinspection().expect_err("must yield after contender");
                assert_eq!(decisions.get(), 0, "no speculative request decision during drain");
                for n in 0..5 {
                    let pg = f.map.node(NodeId::new(n)).unwrap().test_node().get_pg(id.pg_id().get()).unwrap();
                    assert_eq!(pg.metadata_command_replica_state().unwrap().applied_log_index, id.log_index().get());
                    assert!(pg.get_object_version(&owner.subject.bucket, &owner.subject.key, crate::VersionId::Null).is_err());
                }
                assert_eq!(physical(&f), original);
                request.advance_embedded(&section).unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            } else { step };
            let outcome = step.into_outcome_or_reinspection().ok().expect("request must finish");
            assert_eq!(decisions.get(), 1);
            assert_eq!(physical(&f), original);
            for n in 0..5 {
                let pg = f.map.node(NodeId::new(n)).unwrap().test_node().get_pg(owner.subject.object_pg.get()).unwrap();
                let StoredObject::Live(row) = pg.get_object_version(&owner.subject.bucket, &owner.subject.key, crate::VersionId::Null).unwrap() else { panic!("live") };
                assert_eq!(row.encryption, fixture.encryption);
                assert_eq!(row.size, outcome.live_size);
                assert_eq!(row.encryption, outcome.encryption);
                assert_eq!(row.generation_id, owner.subject.payload_generation);
                assert_eq!(row.size, 4096);
            }
        });
    }
}

#[test]
fn staging_direct_request_loop_never_drains_successor_before_winner_reinspection() {
    with_ready!(|f, ready, fixture, admission| {
        let primary = admission
            .embedded_publication_route(
                NodeId::new(4),
                ready.id().pg_id(),
                ready.id().cluster_epoch(),
            )
            .unwrap();
        let section = primary.lock_until(deadline()).unwrap();
        install_next(&f);
        let decisions = Cell::new(0);
        let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
        let request = ready.into_request(input, |_| {
            decisions.set(decisions.get() + 1);
            Ok::<_, &'static str>(())
        });
        let request = request
            .advance_embedded(&section)
            .ok()
            .unwrap()
            .into_outcome_or_reinspection()
            .expect_err("yield");
        let successor = install_next(&f);
        let before = members(&f);
        let original = physical(&f);
        let failure = request
            .advance_embedded(&section)
            .err()
            .expect("successor blocks settled winner inspection");
        assert!(failure.storage_error().is_some());
        let failure = failure
            .retry_embedded(&section)
            .err()
            .expect("retry must not drain successor");
        assert!(failure.storage_error().is_some());
        assert_eq!(decisions.get(), 0);
        assert_next_unstarted(&f, successor);
        assert_eq!(members(&f), before);
        assert_eq!(physical(&f), original);
    });
}

#[test]
fn staging_direct_request_loop_retry_preserves_uncertainty_and_reinspects_definitive_rejection() {
    for uncertain in [false, true] {
        with_ready!(@setup |_: &Setup| {}, @released true, |f, ready, fixture, admission| {
            let bounds = ready.test_terminal_bounds();
            let id = ready.id();
            let primary = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let node = f.map.node(NodeId::new(4)).unwrap().test_node();
            let sql = if uncertain {
                "CREATE TEMP TABLE loop_commit_failure (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES loop_commit_failure(id) DEFERRABLE INITIALLY DEFERRED);
                 CREATE TEMP TRIGGER loop_install_failure AFTER INSERT ON metadata_command_pending_slot BEGIN INSERT INTO loop_commit_failure VALUES (1, 2); END;"
            } else {
                "CREATE TEMP TRIGGER loop_install_failure BEFORE INSERT ON metadata_command_pending_slot BEGIN SELECT RAISE(ABORT, 'definitive install failure'); END;"
            };
            node.get_pg(id.pg_id().get()).unwrap().conn.execute_batch(sql).unwrap();
            let decisions = Cell::new(0);
            let input = terminal_input(fixture.encryption.clone(), fixture.payload_crc64);
            let request = ready.into_request(input, |_| { decisions.set(decisions.get() + 1); Ok::<_, &'static str>(()) });
            let failure = request.advance_embedded(&section).err().expect("stop on SQL failure");
            assert!(failure.storage_error().is_some());
            assert_eq!(decisions.get(), 1);
            let before = members(&f);
            let failure = crate::clock::with_time_override(bounds.1, || failure.retry_embedded(&section)).err().expect("original cutoff survives failure");
            assert!(failure.storage_error().is_some());
            assert_eq!(members(&f), before);
            assert_eq!(decisions.get(), 1);
            node.get_pg(id.pg_id().get()).unwrap().conn.execute_batch("DROP TRIGGER loop_install_failure").unwrap();
            assert!(failure.retry_embedded(&section).ok().unwrap().into_outcome_or_reinspection().is_ok());
            assert_eq!(decisions.get(), if uncertain { 1 } else { 2 }, "only definitive rejection may rebuild after fresh inspection");
        });
    }
}
