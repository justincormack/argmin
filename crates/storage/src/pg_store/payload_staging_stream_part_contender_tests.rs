// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only contender capture, not publication or physical cleanup.
use super::*;

#[path = "payload_staging_stream_part_contender_finalizer_tests.rs"]
mod abandoned_finalizer;
#[path = "payload_staging_stream_part_contender_creation_tests.rs"]
mod creation;
#[path = "payload_staging_stream_part_contender_deletion_tests.rs"]
mod deletion;
#[path = "payload_staging_stream_part_contender_drain_tests.rs"]
mod drain;
#[path = "payload_staging_stream_part_contender_multipart_abort_tests.rs"]
mod multipart_abort;
#[path = "payload_staging_stream_part_contender_completion_tests.rs"]
mod multipart_completion;
#[path = "payload_staging_stream_part_contender_object_tests.rs"]
mod object_publication;
#[path = "payload_staging_stream_part_contender_part_tests.rs"]
mod part_publication;
#[path = "payload_staging_stream_part_contender_reservation_tests.rs"]
mod reservation;
#[path = "payload_staging_stream_part_contender_abort_tests.rs"]
mod stream_abort;

#[path = "payload_staging_stream_part_request_tests.rs"]
mod request;

fn contender(f: &Setup, present: Option<bool>) -> ContextualCommand {
    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
    let next = complete_node_startup::next(&pg, f.context.id().cluster_epoch());
    if let Some(started) = present {
        complete_node_startup::install(&pg, &next);
        pg.conn
            .execute(
                "UPDATE metadata_command_pending_slot SET publication_started = ?1",
                [started],
            )
            .unwrap();
    }
    next
}

#[test]
fn staging_stream_part_contender_capture_does_not_refresh_waiting_prefix() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let terminal = prepared!(f, owner, scope, &section, window);
            let original_prefix = {
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                node.get_pg(f.context.id().pg_id().get())
                    .unwrap()
                    .metadata_command_replica_state()
                    .unwrap()
            };
            let winner = contender(&f, None);
            for member in 0..5 {
                let node = f.map.node(NodeId::new(member)).unwrap().test_node();
                apply(&node.get_pg(f.context.id().pg_id().get()).unwrap(), &winner);
            }
            let next = contender(&f, Some(true));
            assert!(next.id().log_index().get() > winner.id().log_index().get());
            let before = observe(&f);
            let captured = terminal
                .into_reinspection()
                .ok()
                .unwrap()
                .inspect_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(captured.test_prefix(), original_prefix);
            assert_eq!(captured.test_capture().0, Some(next.id()));
            drop(captured);
            assert_eq!(observe(&f), before);
        }
    );
}

#[test]
fn staging_stream_part_contender_capture_preserves_exact_slot_and_finalizer() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        for pending in [None, Some(false), Some(true)] {
            let (f, owner) = setup_count(count);
            let mut reservations_before = reservations(&f, &owner);
            if count == 0 {
                // Confirmation retires the still-pending creation before our
                // capture begins. The independent canary must remain intact.
                let creation = proof(&owner.subject, owner.subject.creation_operation());
                assert!(reservations_before
                    .iter()
                    .any(|r| creation.matches_record(r)));
                reservations_before.retain(|r| !creation.matches_record(r));
            }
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
                    request.total_size = snapshot.logical().staged_size;
                    request.payload_crc64 = snapshot.logical().staged_payload_crc64;
                    let terminal = snapshot
                        .prepare_terminal_in_scope(&section, &request, None, scope)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let bounds = terminal.test_binding_state();
                    let proof = part::payload(&terminal.test_command())
                        .bucket_write_reservation
                        .clone();
                    let next = contender(&f, pending);
                    let before = (observe(&f), reservations(&f, &owner));
                    let captured = terminal
                        .into_reinspection()
                        .ok()
                        .unwrap()
                        .inspect_contender_embedded(&section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        captured.test_capture(),
                        (
                            pending.map(|_| next.id()),
                            pending.unwrap_or(false),
                            pending.map(|_| next.encode_command().unwrap().bytes().to_vec())
                        )
                    );
                    assert_eq!(captured.test_binding_state(), (bounds.0, bounds.1, proof));
                    drop(captured);
                    assert_eq!((observe(&f), reservations(&f, &owner)), before);
                }
            );
            assert_eq!(reservations(&f, &owner), reservations_before);
        }
    }
}

#[test]
fn staging_stream_part_contender_capture_rejects_changed_authority_and_damaged_indexes() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for fault in [
        "session",
        "upload",
        "generation",
        "owner",
        "routes",
        "staging",
        "scope",
    ] {
        let (f, owner) = setup();
        let reservations_before = reservations(&f, &owner);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let bounds = terminal.test_binding_state();
                let proof = part::payload(&terminal.test_command())
                    .bucket_write_reservation
                    .clone();
                contender(&f, Some(true));
                {
                    let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    pg.conn
                        .execute_batch(match fault {
                            "session" => "UPDATE stream_uploads SET created_at = created_at + 1",
                            "upload" => {
                                "UPDATE multipart_uploads SET initiated_at = initiated_at + 1"
                            }
                            "generation" => "DELETE FROM object_generation_reservations",
                            "owner" => "DELETE FROM payload_staging_owners",
                            "routes" => "DELETE FROM metadata_command_pending_route_dependencies",
                            "staging" => "DELETE FROM metadata_command_pending_staging_protection",
                            "scope" => {
                                "UPDATE metadata_command_pending_slot SET scope_bucket = NULL"
                            }
                            _ => unreachable!(),
                        })
                        .unwrap();
                }
                let before = (observe(&f), reservations(&f, &owner));
                let failure = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .inspect_contender_embedded(&section)
                    .err()
                    .expect("changed custody");
                let diagnostic = failure.error().to_string();
                if matches!(fault, "session" | "upload") {
                    assert!(
                        diagnostic.contains("captured session authority"),
                        "{fault}: {diagnostic}"
                    );
                }
                assert_eq!(
                    failure.test_binding_state(),
                    (bounds.0, bounds.1, proof.clone())
                );
                let failure = failure
                    .retry_contender_embedded(&section)
                    .err()
                    .expect("same corruption");
                assert_eq!(failure.test_binding_state(), (bounds.0, bounds.1, proof));
                drop(failure);
                assert_eq!((observe(&f), reservations(&f, &owner)), before);
            }
        );
        assert_eq!(reservations(&f, &owner), reservations_before);
    }
}

#[test]
fn staging_stream_part_contender_capture_retries_foreign_section_without_renewing_cutoff() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    let (f, owner) = setup();
    let (foreign, _) = setup();
    let reservations_before = reservations(&f, &owner);
    scoped!(
        f,
        owner,
        Duration::from_secs(2),
        |scope, section, window| {
            let original_fence = scope.bind(&section, &input(&owner)).unwrap().fence();
            let terminal = prepared!(f, owner, scope, &section, window);
            let bounds = terminal.test_binding_state();
            let proof = part::payload(&terminal.test_command())
                .bucket_write_reservation
                .clone();
            let next = contender(&f, Some(true));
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
                .inspect_contender_embedded(&foreign_section)
                .err()
                .expect("foreign section");
            let failure = crate::clock::with_time_override(now + 4_000, || {
                original_fence
                    .require_valid_for(original_fence.cluster_epoch())
                    .unwrap();
                section.require_effect().unwrap();
                failure.retry_contender_embedded(&section)
            })
            .err()
            .expect("original shorter cutoff");
            assert!(
                failure.error().to_string().contains("deadline"),
                "{}",
                failure.error()
            );
            assert_eq!(
                failure.test_binding_state(),
                (bounds.0, bounds.1, proof.clone())
            );
            let captured = failure
                .retry_contender_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(captured.test_capture().0, Some(next.id()));
            assert_eq!(captured.test_binding_state(), (bounds.0, bounds.1, proof));
            drop(captured);
            assert_eq!(
                (observe(&f), observe(&foreign), reservations(&f, &owner)),
                before
            );
        }
    );
    assert_eq!(reservations(&f, &owner), reservations_before);
}
