// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Reinspection is read-only and retains the real exclusive finalizer proof.
//! Coherent owner-local winner fixtures do not claim to drive contender fanout.
use super::*;

fn anchor(f: &Setup) {
    for member in 0..5 {
        let node = f.map.node(NodeId::new(member)).unwrap().test_node();
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        complete_application::anchor(&pg, f.context.id());
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
}

#[test]
fn staging_stream_part_reinspection_cannot_discard_uncertain_or_installed_command() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for state in ["unaccepted", "uncertain", "installed"] {
        let (f, owner) = setup();
        let before_reservations = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let mut terminal = prepared!(f, owner, scope, &section, window);
                let command = terminal.test_command();
                let bounds = terminal.test_binding_state();
                if state == "uncertain" {
                    PgStore::test_with_lost_complete_install_confirmation(|| {
                        terminal.install_embedded(&section)
                    })
                    .unwrap_err();
                } else if state == "installed" {
                    terminal.install_embedded(&section).unwrap();
                }
                let history = terminal.installation();
                let before = observe(&f);
                if state == "unaccepted" {
                    let ready = terminal
                        .into_reinspection()
                        .ok()
                        .expect("unaccepted")
                        .reinspect_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        ready.test_binding_state(),
                        (
                            bounds.0,
                            bounds.1,
                            part::payload(&command).bucket_write_reservation.clone()
                        )
                    );
                    assert_eq!(ready.logical().staged_size, input(&owner).total_size);
                    let terminal = ready
                        .prepare_terminal_embedded(&section, &input(&owner), None)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(terminal.test_command(), command);
                    assert_eq!(terminal.installation(), history);
                } else {
                    let mut terminal = terminal
                        .into_reinspection()
                        .err()
                        .expect("custody must remain");
                    assert_eq!(terminal.test_binding_state(), bounds);
                    assert_eq!(terminal.test_command(), command);
                    assert_eq!(terminal.installation(), history);
                    terminal.install_embedded(&section).unwrap();
                    assert_eq!(terminal.installation(), Observed::Installed);
                }
                assert_eq!(observe(&f), before);
            }
        );
        assert_eq!(
            reservations(&f, &owner).len(),
            before_reservations.len() + usize::from(state != "unaccepted")
        );
    }
}

#[test]
fn staging_stream_part_reinspection_rebuilds_winner_with_the_same_finalizer_proof() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, old, mut prior, manifest) = stream_part_terminal::replacement_setup();
    let (owner, _, _) = allocation::inputs(&f, multipart_target());
    seed_scope_reservations(&f, &owner);
    let before_reservations = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let (_, _, expected) = allocation::inputs(&f, multipart_target());
            let snapshot = window
                .prepare_stream_part_embedded(&section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut request = input(&owner);
            request.payload_crc64 = snapshot.logical().staged_payload_crc64;
            let mut terminal = snapshot
                .prepare_terminal_in_scope(&section, &request, None, scope)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let original = terminal.test_command();
            let bounds = terminal.test_binding_state();
            prior.generation += 1;
            prior.etag = b"winner".to_vec();
            prior.last_modified += 1;
            for n in 0..5 {
                let node = f.map.node(NodeId::new(n)).unwrap().test_node();
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                pg.upsert_multipart_part_segments(&prior, std::slice::from_ref(&manifest))
                    .unwrap();
            }
            anchor(&f);
            let winner = {
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                complete_node_startup::next(&pg, f.context.id().cluster_epoch())
            };
            for n in 0..5 {
                let node = f.map.node(NodeId::new(n)).unwrap().test_node();
                apply(&node.get_pg(f.context.id().pg_id().get()).unwrap(), &winner);
            }
            let before = observe(&f);
            let held = reservations(&f, &owner);
            assert!(terminal.install_embedded(&section).is_err());
            assert_eq!(terminal.installation(), Observed::NoAcceptanceObserved);
            let ready = terminal
                .into_reinspection()
                .ok()
                .expect("definitive rejection")
                .reinspect_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(ready.test_snapshot().existing_part.as_ref(), Some(&prior));
            assert_eq!(
                ready.test_snapshot().displaced_segments,
                vec![manifest.clone()]
            );
            assert_eq!(
                ready.test_binding_state(),
                (
                    bounds.0,
                    bounds.1,
                    part::payload(&original).bucket_write_reservation.clone()
                )
            );
            let terminal = ready
                .prepare_terminal_embedded(&section, &request, None)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let rebuilt = terminal.test_command();
            assert_eq!(
                rebuilt.id().log_index().get(),
                winner.id().log_index().get() + 1
            );
            assert_eq!(part::payload(&rebuilt).existing_part.as_ref(), Some(&prior));
            assert_eq!(
                part::payload(&rebuilt).part.generation,
                prior.generation + 1
            );
            assert_eq!(
                part::payload(&rebuilt).bucket_write_reservation,
                part::payload(&original).bucket_write_reservation
            );
            assert_eq!(
                part::payload(&rebuilt).displaced_segments,
                vec![manifest.clone()]
            );
            assert_eq!(reservations(&f, &owner), held);
            drop(terminal);
            assert_eq!(observe(&f), before);
            for n in 0..5 {
                let node = f.map.node(NodeId::new(n)).unwrap().test_node();
                let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                let tx = pg.command_build_snapshot().unwrap();
                assert_eq!(append::load(&pg, &old), old);
                tx.finish().unwrap();
            }
        }
    );
    assert_eq!(reservations(&f, &owner), before_reservations);
}

#[test]
fn staging_stream_part_reinspection_preserves_pending_and_changed_immutable_authority() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for fault in ["pending", "session", "upload", "generation"] {
        let (f, owner) = setup();
        let before_reservations = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let command = terminal.test_command();
                let bounds = terminal.test_binding_state();
                for n in 0..5 {
                    let node = f.map.node(NodeId::new(n)).unwrap().test_node();
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    match fault {
                        "pending" if n == 4 => {
                            let contender =
                                complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                            complete_node_startup::install(&pg, &contender);
                        }
                        "pending" => (),
                        "session" => pg
                            .conn
                            .execute_batch("UPDATE stream_uploads SET created_at = created_at + 1")
                            .unwrap(),
                        "upload" => pg
                            .conn
                            .execute_batch(
                                "UPDATE multipart_uploads SET initiated_at = initiated_at + 1",
                            )
                            .unwrap(),
                        "generation" => {
                            pg.conn.execute("UPDATE object_generation_reservations SET generation_id = generation_id + 1 WHERE reservation_id = ?1", [&owner.subject.id.attempt]).unwrap();
                        }
                        _ => unreachable!(),
                    }
                }
                if fault != "pending" {
                    anchor(&f);
                }
                let before = observe(&f);
                let held = reservations(&f, &owner);
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .reinspect_embedded(&section)
                    .err()
                    .expect("changed authority must fail");
                let text = failure.error().to_string();
                assert!(
                    text.contains(if fault == "pending" {
                        "pending"
                    } else if fault == "generation" {
                        "missing or changed owner responsibility"
                    } else {
                        "captured session authority"
                    }),
                    "{fault}: {text}"
                );
                assert_eq!(
                    failure.test_binding_state(),
                    (
                        bounds.0,
                        bounds.1,
                        part::payload(&command).bucket_write_reservation.clone()
                    )
                );
                let failure = failure
                    .retry_embedded(&section)
                    .err()
                    .expect("same failure");
                drop(failure);
                assert_eq!(observe(&f), before);
                assert_eq!(reservations(&f, &owner), held);
            }
        );
        assert_eq!(reservations(&f, &owner), before_reservations);
    }
}

#[test]
fn staging_stream_part_reinspection_rejects_foreign_section_and_original_short_cutoff() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    let (f, owner) = setup();
    let (foreign, _) = setup();
    let before_reservations = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(2),
        |scope, section, window| {
            let original_fence = scope.bind(&section, &input(&owner)).unwrap().fence();
            let terminal = prepared!(f, owner, scope, &section, window);
            let command = terminal.test_command();
            let bounds = terminal.test_binding_state();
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
            let failure = terminal
                .into_reinspection()
                .ok()
                .unwrap()
                .reinspect_embedded(&foreign_section)
                .err()
                .expect("foreign section");
            assert_eq!(
                failure.test_binding_state(),
                (
                    bounds.0,
                    bounds.1,
                    part::payload(&command).bucket_write_reservation.clone()
                )
            );
            let failure = crate::clock::with_time_override(now + 4_000, || {
                original_fence
                    .require_valid_for(original_fence.cluster_epoch())
                    .unwrap();
                section.require_effect().unwrap();
                failure.retry_embedded(&section)
            })
            .err()
            .expect("original shorter cutoff");
            assert!(
                failure.error().to_string().contains("deadline"),
                "{}",
                failure.error()
            );
            assert_eq!(
                (observe(&f), observe(&foreign), reservations(&f, &owner)),
                before
            );
            let ready = failure
                .retry_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            // A rejected rebuild must also retain the same borrow and force another
            // reinspection, not return a detached snapshot or raw proof.
            let mut crossed = input(&owner);
            crossed.part_number += 1;
            let failure = ready
                .prepare_terminal_embedded(&section, &crossed, None)
                .err()
                .expect("crossed input");
            assert!(
                failure.error().to_string().contains("request subject"),
                "{}",
                failure.error()
            );
            let ready = failure
                .into_reinspection()
                .reinspect_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let terminal = ready
                .prepare_terminal_embedded(&section, &input(&owner), None)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(terminal.test_command(), command);
            drop(terminal);
            assert_eq!(
                (observe(&f), observe(&foreign), reservations(&f, &owner)),
                before
            );
        }
    );
    assert_eq!(reservations(&f, &owner), before_reservations);
}
