// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exact-pair retirement failures never detach/reset either command's custody.
use super::*;
use crate::node_runtime::pg_store::TerminalSlotRetirementObservation as T;

fn release(
    map: &LocalClusterMap,
    source: &ContextualCommand,
    terminal: &mut AbandonedPartTerminalHandoff<'_>,
) {
    let node = map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(source.id().pg_id().get()).unwrap();
    let snapshot = pg.command_build_snapshot().unwrap();
    let owner = sql::load(
        &pg.conn,
        source.id().pg_id(),
        &fixture(multipart_target()).subject.id.attempt,
    )
    .unwrap()
    .unwrap();
    let ResourceResponsibility::ReleaseDue(resource) = owner.resources.finalization else {
        panic!("cleanup must retain the exact abandoned finalizer proof");
    };
    let identity = resource.identity;
    let proof = BucketWriteReservationProof {
        bucket: identity.bucket,
        reservation_id: identity.reservation_id,
        owner_token: identity.owner_token,
        cluster_epoch: identity.cluster_epoch,
        bucket_execution_generation: identity.execution_generation,
        bucket_incarnation_generation: identity.incarnation,
        operation_kind: identity.operation_kind,
        created_at: identity.created_at,
        lease_deadline: resource.observed_lease_deadline,
        target_context: identity.target_context,
    };
    snapshot.finish().unwrap();
    drop(pg);
    for id in 0..5 {
        let node = map.node(NodeId::new(id)).unwrap().test_node();
        terminal_release::seed_pg_reservations(
            &node
                .get_pg(topology().bucket_pg_for(&proof.bucket))
                .unwrap(),
            &proof,
            None,
        );
    }
    terminal.release_retained_finalizer_reservation().unwrap();
}

#[test]
fn staging_abandoned_part_retirement_rejects_crossed_section_and_corrupt_custody() {
    for absent in [false, true] {
        for damage in [
            "DELETE FROM payload_staging_resources WHERE role = 1",
            "UPDATE payload_staging_resources SET owner_token = 'crossed-finalizer' WHERE role = 1",
            "UPDATE payload_staging_windows SET segment_hash = zeroblob(16) WHERE window_index = 0",
        ] {
            with_prepared(
                2,
                "uncertain",
                RouteMapValidity::Forever,
                None,
                |map, source, cleanup, mut owner, section, _| {
                    apply_all(&mut owner, section);
                    let history = owner.installation_observation();
                    let mut terminal = owner
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    release(map, source, &mut terminal);
                    let before = observe(map, source.id().pg_id());
                    with_prepared(
                        2,
                        "uncertain",
                        RouteMapValidity::Forever,
                        None,
                        |foreign, other, _, _, foreign_section, _| {
                            let foreign_before = observe(foreign, other.id().pg_id());
                            assert!(terminal.retire_embedded(foreign_section).is_err());
                            assert_eq!(
                                terminal.slot_retirement_observation(),
                                T::NoAttemptObserved
                            );
                            assert_eq!(observe(foreign, other.id().pg_id()), foreign_before);
                        },
                    );
                    assert_eq!(observe(map, source.id().pg_id()), before);
                    if absent {
                        terminal
                            .test_retire_embedded_with_hook(section, |point| {
                                if point == "after-commit" {
                                    return Err(failure());
                                }
                                Ok(())
                            })
                            .unwrap_err();
                        assert_eq!(terminal.slot_retirement_observation(), T::Unconfirmed);
                    }
                    let node = map.node(NodeId::new(4)).unwrap().test_node();
                    node.get_pg(source.id().pg_id().get())
                        .unwrap()
                        .conn
                        .execute_batch(damage)
                        .unwrap();
                    let before = observe(map, source.id().pg_id());
                    terminal.retire_embedded(section).unwrap_err();
                    assert_eq!(terminal.slot_retirement_observation(), T::Unconfirmed);
                    terminal.assert_custody_for_test(source, cleanup, &topology(), history);
                    assert_eq!(observe(map, source.id().pg_id()), before);
                    drop(terminal);
                    assert_eq!(
                        observe(map, source.id().pg_id()),
                        before,
                        "no hidden Drop retry"
                    );
                },
            );
        }
    }
}

#[test]
fn staging_abandoned_part_retirement_rollback_and_unwind_preserve_pair_for_exact_retry() {
    for point in ["before-delete", "before-commit", "after-commit"] {
        for unwind in [false, true] {
            with_prepared(
                0,
                "uncertain",
                RouteMapValidity::Forever,
                None,
                |map, source, cleanup, mut owner, section, _| {
                    apply_all(&mut owner, section);
                    let history = owner.installation_observation();
                    let mut terminal = owner
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    release(map, source, &mut terminal);
                    let before = map.node(NodeId::new(4)).unwrap().test_node();
                    let before = snapshot(&before.get_pg(source.id().pg_id().get()).unwrap());
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        terminal.test_retire_embedded_with_hook(section, |at| {
                            if at == point {
                                assert!(!unwind, "injected paired retirement unwind");
                                return Err(failure());
                            }
                            Ok(())
                        })
                    }));
                    if unwind {
                        assert!(result.is_err());
                    } else {
                        result.unwrap().unwrap_err();
                    }
                    assert_eq!(terminal.slot_retirement_observation(), T::Unconfirmed);
                    terminal.assert_custody_for_test(source, cleanup, &topology(), history);
                    if point != "after-commit" {
                        let node = map.node(NodeId::new(4)).unwrap().test_node();
                        assert_eq!(
                            snapshot(&node.get_pg(source.id().pg_id().get()).unwrap()),
                            before
                        );
                    }
                    terminal.retire_embedded(section).unwrap();
                    assert_eq!(terminal.slot_retirement_observation(), T::Retired);
                    terminal.assert_custody_for_test(source, cleanup, &topology(), history);
                    let before = observe(map, source.id().pg_id());
                    terminal
                        .test_retire_embedded_with_hook(section, |_| {
                            panic!("confirmed retry redispatched")
                        })
                        .unwrap();
                    assert_eq!(observe(map, source.id().pg_id()), before);
                },
            );
        }
    }
}

#[test]
fn staging_abandoned_part_retirement_work_cutoff_reaches_sql_without_renewal() {
    with_prepared(
        0,
        "installed",
        RouteMapValidity::Forever,
        Some(Duration::from_secs(30)),
        |map, source, cleanup, mut owner, section, _| {
            apply_all(&mut owner, section);
            let history = owner.installation_observation();
            let mut terminal = owner
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            release(map, source, &mut terminal);
            let before = observe(map, source.id().pg_id());
            let now = crate::clock::current_time_millis();
            let mut clock = None;
            let error = terminal
                .test_retire_embedded_with_hook(section, |point| {
                    if point == "before-delete" {
                        clock = Some(crate::clock::test_time_override_guard(now + 31_000));
                        section
                            .require_effect()
                            .expect("original primary section is still live");
                    }
                    Ok(())
                })
                .unwrap_err();
            assert!(clock.is_some(), "must reach the SQL boundary");
            assert!(
                error.to_string().contains("deadline") || error.to_string().contains("cutoff"),
                "{error}"
            );
            assert_eq!(terminal.slot_retirement_observation(), T::Unconfirmed);
            assert_eq!(observe(map, source.id().pg_id()), before);
            assert!(terminal.retire_embedded(section).is_err());
            assert_eq!(terminal.slot_retirement_observation(), T::Unconfirmed);
            terminal.assert_custody_for_test(source, cleanup, &topology(), history);
            drop(clock);
        },
    );
}
