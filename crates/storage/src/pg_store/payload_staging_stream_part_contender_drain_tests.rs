// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Quiescent metadata contenders only; no payload cleanup/readback is claimed.
use super::*;

pub(super) fn retained(f: &Setup, owner: &StagingOwnerRecord) -> Vec<StagingOwnerRecord> {
    (0..5)
        .map(|n| {
            let node = f.map.node(NodeId::new(n)).unwrap().test_node();
            let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
            let tx = pg.command_build_snapshot().unwrap();
            let record = append::load(&pg, owner);
            tx.finish().unwrap();
            record
        })
        .collect()
}

pub(super) fn assert_applied(f: &Setup, command: &ContextualCommand) {
    for n in 0..5 {
        let node = f.map.node(NodeId::new(n)).unwrap().test_node();
        let pg = node.get_pg(command.id().pg_id().get()).unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            command.id().log_index().get()
        );
        assert!(pg
            .pending_metadata_command_route_references(n)
            .unwrap()
            .is_none());
    }
}

#[test]
fn staging_stream_part_contender_drain_clear_and_quiescent_require_reinspection() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for present in [false, true] {
        let (f, owner) = setup();
        let before_reservations = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let original = terminal.test_command();
                let bounds = terminal.test_binding_state();
                let next = contender(&f, present.then_some(false));
                let before = observe(&f);
                let held = reservations(&f, &owner);
                let owners = retained(&f, &owner);
                let after = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .finish_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                if present {
                    assert_applied(&f, &next);
                } else {
                    assert_eq!(observe(&f), before);
                }
                assert_eq!(retained(&f, &owner), owners);
                assert_eq!(reservations(&f, &owner), held);
                let ready = after
                    .reinspect_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(
                    ready.test_binding_state(),
                    (
                        bounds.0,
                        bounds.1,
                        part::payload(&original).bucket_write_reservation.clone()
                    )
                );
                let rebuilt = ready
                    .prepare_terminal_embedded(&section, &input(&owner), None)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(
                    rebuilt.id().log_index().get(),
                    original.id().log_index().get() + u64::from(present)
                );
                assert_eq!(
                    part::payload(&rebuilt.test_command()).bucket_write_reservation,
                    part::payload(&original).bucket_write_reservation
                );
                drop(rebuilt);
                assert_eq!(reservations(&f, &owner), held);
            }
        );
        assert_eq!(reservations(&f, &owner), before_reservations);
    }
}

#[test]
fn staging_stream_part_contender_drain_retries_exact_phase_then_blocks_successor() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (phase, point) in [
        ("marker", "before-commit"),
        ("marker", "after-commit"),
        ("application", "after-commit"),
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
    ] {
        let (f, owner) = setup();
        let before_reservations = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let original = terminal.test_command();
                let bounds = terminal.test_binding_state();
                let next = contender(&f, Some(false));
                let held = reservations(&f, &owner);
                let owners = retained(&f, &owner);
                let captured = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut failed = false;
                let failure = captured
                    .test_finish(&section, |stage, at| {
                        assert!(!failed, "must stop at first failure");
                        if (stage, at) == (phase, point) {
                            failed = true;
                            return Err(StoreError::OperationDeadlineExceeded {
                                context: "UploadPart contender injected reply loss",
                            });
                        }
                        Ok(())
                    })
                    .err()
                    .expect("injected failure");
                assert!(failed);
                assert!(
                    failure
                        .error()
                        .to_string()
                        .contains("UploadPart contender injected reply loss"),
                    "{}",
                    failure.error()
                );
                assert_eq!(
                    failure.test_binding_state(),
                    (
                        bounds.0,
                        bounds.1,
                        part::payload(&original).bucket_write_reservation.clone()
                    )
                );
                assert_eq!(reservations(&f, &owner), held);
                let after = failure
                    .retry_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_applied(&f, &next);
                assert_eq!(retained(&f, &owner), owners);
                let successor = contender(&f, Some(true));
                assert!(successor.id().log_index() > next.id().log_index());
                let before = observe(&f);
                let failure = after
                    .reinspect_embedded(&section)
                    .err()
                    .expect("successor remains a barrier");
                assert!(
                    failure.error().to_string().contains("pending"),
                    "{}",
                    failure.error()
                );
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .expect("retry cannot drain successor");
                drop(failure);
                assert_eq!(observe(&f), before);
                assert_eq!(retained(&f, &owner), owners);
                assert_eq!(reservations(&f, &owner), held);
            }
        );
        assert_eq!(reservations(&f, &owner), before_reservations);
    }
}

#[test]
fn staging_stream_part_contender_drain_foreign_expired_and_damaged_slot_keep_custody() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    let (f, owner) = setup();
    let (foreign, _) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(2),
        |scope, section, window| {
            let original_fence = scope.bind(&section, &input(&owner)).unwrap().fence();
            let terminal = prepared!(f, owner, scope, &section, window);
            let bounds = terminal.test_binding_state();
            let original = terminal.test_command();
            contender(&f, Some(true));
            let captured = terminal
                .into_reinspection()
                .ok()
                .unwrap()
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let admission = foreign.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    f.context.id().pg_id(),
                    f.context.id().cluster_epoch(),
                )
                .unwrap();
            let foreign_section = route.lock_until(deadline()).unwrap();
            let before = (observe(&f), observe(&foreign), reservations(&f, &owner));
            let failure = captured
                .finish_embedded(&foreign_section)
                .err()
                .expect("foreign section");
            let failure = crate::clock::with_time_override(now + 4_000, || {
                original_fence
                    .require_valid_for(original_fence.cluster_epoch())
                    .unwrap();
                section.require_effect().unwrap();
                failure.retry_embedded(&section)
            })
            .err()
            .expect("immutable cutoff");
            assert!(
                failure.error().to_string().contains("deadline"),
                "{}",
                failure.error()
            );
            assert_eq!(
                (observe(&f), observe(&foreign), reservations(&f, &owner)),
                before
            );
            {
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                node.get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .conn
                    .execute_batch("UPDATE metadata_command_pending_slot SET scope_bucket = NULL")
                    .unwrap();
            }
            let before = (observe(&f), observe(&foreign), reservations(&f, &owner));
            let failure = failure
                .retry_embedded(&section)
                .err()
                .expect("damaged captured slot");
            assert_eq!(
                failure.test_binding_state(),
                (
                    bounds.0,
                    bounds.1,
                    part::payload(&original).bucket_write_reservation.clone()
                )
            );
            drop(failure);
            assert_eq!(
                (observe(&f), observe(&foreign), reservations(&f, &owner)),
                before
            );
        }
    );
}

#[test]
fn staging_stream_part_contender_drain_rejects_source_releasing_waiting_finalizer_before_effects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |admission, scope, section, window| {
            let terminal = prepared!(f, owner, scope, &section, window);
            // A source carrying this request's exact proof is not an independent
            // contender, even with a real authenticated tombstone and follow-up.
            // A renewed lease must not disguise the same stable reservation.
            let mut payload = terminal.test_command().payload().clone();
            let MetadataCommandPayload::CommitStreamPart(part) = &mut payload else {
                unreachable!()
            };
            part.bucket_write_reservation.lease_deadline += 1;
            let source =
                crate::metadata_command::MetadataCommandEnvelope::new(terminal.id(), payload);
            let abandoned = abandonment_preparation::handoff(
                &f.map,
                &admission,
                &section,
                &abandonment::source_context(&source),
                "installed",
                deadline(),
            );
            let mut cleanup = abandoned
                .prepare_part_cleanup(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            cleanup.install_cleanup(&section).unwrap();
            drop(cleanup);
            let before = (observe(&f), reservations(&f, &owner));
            let captured = terminal
                .into_reinspection()
                .ok()
                .unwrap()
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let failure = captured
                .finish_embedded(&section)
                .err()
                .expect("cannot release waiting request's proof");
            assert!(
                failure
                    .error()
                    .to_string()
                    .contains("cannot release the waiting finalizer"),
                "{}",
                failure.error()
            );
            let failure = failure.retry_embedded(&section).err().expect("same class");
            drop(failure);
            assert_eq!((observe(&f), reservations(&f, &owner)), before);
        }
    );
}
