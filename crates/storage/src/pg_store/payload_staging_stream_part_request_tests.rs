// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only outer iterations, retaining the real exclusive finalizer.
use super::super::publication::assert_parts;
use super::*;
use std::cell::Cell;
use std::rc::Rc;

struct Value {
    serial: usize,
    dropped: Rc<Cell<usize>>,
}
impl Drop for Value {
    fn drop(&mut self) {
        self.dropped.set(self.dropped.get() + 1);
    }
}

#[test]
fn staging_stream_part_request_empty_and_multisegment_complete_exact_manifest() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        let (f, owner) = setup_count(count);
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let (retained, _, expected) = allocation::inputs(&f, multipart_target());
                let snapshot = window
                    .prepare_stream_part_embedded(&section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut request_input = input(&owner);
                request_input.total_size = snapshot.logical().staged_size;
                request_input.payload_crc64 = snapshot.logical().staged_payload_crc64;
                let terminal = snapshot
                    .prepare_terminal_in_scope(&section, &request_input, None, scope)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let command = terminal.test_command();
                let request = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .into_request(|snapshot| {
                        assert_eq!(snapshot.auth_snapshot.staging_segments.len(), count);
                        Ok::<_, &'static str>((None, Box::new(42)))
                    });
                let outcome = request
                    .advance_embedded(&section)
                    .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                    .into_outcome_or_reinspection()
                    .ok()
                    .expect("complete");
                assert_eq!(*outcome.value, 42);
                assert_parts(&f, &retained, &command);
            }
        );
    }
}

#[test]
fn staging_stream_part_request_decision_observes_same_part_winner() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let terminal = prepared!(f, owner, scope, &section, window);
            let waiting = drain::retained(&f, &owner);
            let winner = part_publication::stage(&f, &waiting[0], 2, "winning-part");
            let (command, context) = part_publication::install(&f, &owner, &winner);
            let calls = Cell::new(0);
            let request = terminal
                .into_reinspection()
                .ok()
                .unwrap()
                .into_request(|snapshot| {
                    calls.set(calls.get() + 1);
                    assert_eq!(
                        snapshot.auth_snapshot.existing_part_generation,
                        Some(part::payload(&command).part.generation)
                    );
                    Err::<(Option<crate::ChecksumBytes>, ()), _>("fresh winner rejected")
                });
            let request = request
                .advance_embedded(&section)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("contender yields");
            assert_eq!(calls.get(), 0);
            drain::assert_applied(&f, &context);
            let before = (observe(&f), reservations(&f, &owner));
            let failure = request
                .advance_embedded(&section)
                .err()
                .expect("fresh request decision");
            assert_eq!(failure.request_error(), Some(&"fresh winner rejected"));
            assert_eq!(calls.get(), 1);
            drop(failure);
            assert_eq!((observe(&f), reservations(&f, &owner)), before);
            assert_eq!(drain::retained(&f, &owner), waiting);
        }
    );
}

#[test]
fn staging_stream_part_request_retries_preserve_accepted_decision_and_proof() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for stop in [
        "before-install",
        "lost-install",
        "marker",
        "application",
        "release",
        "retirement",
        "result",
        "none",
    ] {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let command = terminal.test_command();
                let (retained, _, _) = allocation::inputs(&f, multipart_target());
                let held = reservations(&f, &owner);
                let calls = Cell::new(0);
                let dropped = Rc::new(Cell::new(0));
                let request = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .into_request(|snapshot| {
                        calls.set(calls.get() + 1);
                        assert_eq!(
                            snapshot.auth_snapshot.session.session_id,
                            owner.subject.id.attempt
                        );
                        Ok::<_, &'static str>((
                            None,
                            Value {
                                serial: calls.get(),
                                dropped: Rc::clone(&dropped),
                            },
                        ))
                    });
                let result = if stop == "lost-install" {
                    PgStore::test_with_lost_complete_install_confirmation(|| {
                        request.advance_embedded(&section)
                    })
                } else {
                    request.test_advance(&section, |stage, point| {
                        if (stop == "before-install" && stage == "installation")
                            || (stage == stop && (point == "after-commit" || point == "before"))
                        {
                            Err(StoreError::OperationDeadlineExceeded {
                                context: "part request phase fault",
                            })
                        } else {
                            Ok(())
                        }
                    })
                };
                assert_eq!(calls.get(), 1);
                assert_eq!(dropped.get(), 0);
                let step = if stop == "none" {
                    result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                } else {
                    let failure = result.err().expect("phase fault");
                    assert!(failure.request_error().is_none());
                    assert!(failure.storage_error().is_some());
                    failure
                        .retry_embedded(&section)
                        .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                };
                let outcome = step
                    .into_outcome_or_reinspection()
                    .ok()
                    .expect("own command completed");
                let expected = if stop == "before-install" { 2 } else { 1 };
                assert_eq!(calls.get(), expected, "{stop}");
                assert_eq!(outcome.value.serial, expected);
                assert_eq!(dropped.get(), expected - 1);
                assert_eq!(
                    outcome.last_modified,
                    part::payload(&command).part.last_modified
                );
                assert_parts(&f, &retained, &command);
                let proof = &part::payload(&command).bucket_write_reservation;
                assert_eq!(
                    reservations(&f, &owner),
                    held.into_iter()
                        .filter(|r| !proof.matches_record(r))
                        .collect::<Vec<_>>()
                );
                drop(outcome);
                assert_eq!(dropped.get(), expected);
                assert!(scope.bind(&section, &input(&owner)).is_err());
            }
        );
    }
}

#[test]
fn staging_stream_part_request_contender_retry_yields_before_decision() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for lost_reply in [false, true] {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let original = terminal.test_command();
                let held = reservations(&f, &owner);
                let calls = Cell::new(0);
                let request = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .into_request(|_| {
                        calls.set(calls.get() + 1);
                        Ok::<_, &'static str>((None, calls.get()))
                    });
                let next = contender(&f, Some(false));
                let result = request.test_advance(&section, |stage, point| {
                    if lost_reply && (stage, point) == ("application", "after-commit") {
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "lost part contender reply",
                        })
                    } else {
                        Ok(())
                    }
                });
                let step = if lost_reply {
                    let failure = result.err().expect("lost reply");
                    assert!(failure
                        .storage_error()
                        .unwrap()
                        .to_string()
                        .contains("lost part contender reply"));
                    assert_eq!(calls.get(), 0);
                    failure
                        .retry_embedded(&section)
                        .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                } else {
                    result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                };
                let request = step
                    .into_outcome_or_reinspection()
                    .expect_err("contender must yield");
                assert_eq!(calls.get(), 0);
                drain::assert_applied(&f, &next);
                assert_eq!(reservations(&f, &owner), held);
                let outcome = request
                    .advance_embedded(&section)
                    .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                    .into_outcome_or_reinspection()
                    .ok()
                    .expect("own completion");
                assert_eq!(outcome.value, 1);
                assert_eq!(calls.get(), 1);
                let node = f.map.node(NodeId::new(4)).unwrap().test_node();
                assert_eq!(
                    node.get_pg(original.id().pg_id().get())
                        .unwrap()
                        .metadata_command_replica_state()
                        .unwrap()
                        .applied_log_index,
                    next.id().log_index().get() + 1
                );
            }
        );
    }
}

#[test]
fn staging_stream_part_request_never_drains_successor_before_reinspection() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(10),
        |scope, section, window| {
            let terminal = prepared!(f, owner, scope, &section, window);
            let calls = Cell::new(0);
            let request = terminal
                .into_reinspection()
                .ok()
                .unwrap()
                .into_request(|_| {
                    calls.set(calls.get() + 1);
                    Ok::<_, &'static str>((None, ()))
                });
            contender(&f, Some(false));
            let request = request
                .advance_embedded(&section)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("yield");
            contender(&f, Some(false));
            let before = (observe(&f), reservations(&f, &owner));
            let failure = request
                .advance_embedded(&section)
                .err()
                .expect("successor blocks reinspection");
            let failure = failure
                .retry_embedded(&section)
                .err()
                .expect("barrier survives retry");
            assert!(failure.storage_error().is_some());
            assert_eq!(calls.get(), 0);
            assert_eq!((observe(&f), reservations(&f, &owner)), before);
            drop(failure);
            assert_eq!((observe(&f), reservations(&f, &owner)), before);
        }
    );
}

#[test]
fn staging_stream_part_request_decision_error_and_unwind_have_no_terminal_effects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for unwind in [false, true] {
        let (f, owner) = setup();
        scoped!(
            f,
            owner,
            Duration::from_secs(10),
            |scope, section, window| {
                let terminal = prepared!(f, owner, scope, &section, window);
                let calls = Cell::new(0);
                let request = terminal
                    .into_reinspection()
                    .ok()
                    .unwrap()
                    .into_request(|_| {
                        calls.set(calls.get() + 1);
                        assert!(!unwind, "decision unwind");
                        Err::<(Option<crate::ChecksumBytes>, ()), _>("request rejected")
                    });
                let before = (observe(&f), reservations(&f, &owner));
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    request.advance_embedded(&section)
                }));
                if unwind {
                    assert!(result.is_err());
                } else {
                    let failure = result.ok().unwrap().err().expect("request rejection");
                    assert_eq!(failure.request_error(), Some(&"request rejected"));
                    assert!(failure.storage_error().is_none());
                    let failure = failure
                        .retry_embedded(&section)
                        .err()
                        .expect("fresh rejection");
                    assert_eq!(failure.request_error(), Some(&"request rejected"));
                    drop(failure);
                }
                assert_eq!(calls.get(), if unwind { 1 } else { 2 });
                assert_eq!((observe(&f), reservations(&f, &owner)), before);
            }
        );
    }
}

#[test]
fn staging_stream_part_request_expiry_after_yield_does_not_renew_or_release() {
    let now = crate::clock::current_time_millis();
    let clock = crate::clock::test_time_override_guard(now);
    let (f, owner) = setup();
    scoped!(
        f,
        owner,
        Duration::from_secs(2),
        |scope, section, window| {
            let terminal = prepared!(f, owner, scope, &section, window);
            let request = terminal
                .into_reinspection()
                .ok()
                .unwrap()
                .into_request(|_| {
                    panic!("expired request must not call decision");
                    #[allow(unreachable_code)]
                    Ok::<_, &'static str>((None, ()))
                });
            contender(&f, Some(false));
            let request = request
                .advance_embedded(&section)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("yield");
            let before = (observe(&f), reservations(&f, &owner));
            clock.set(now + 2_001);
            let failure = request.advance_embedded(&section).err().expect("expired");
            assert!(failure
                .storage_error()
                .unwrap()
                .to_string()
                .contains("original work cutoff"));
            let failure = failure
                .retry_embedded(&section)
                .err()
                .expect("retry cannot renew");
            assert!(failure
                .storage_error()
                .unwrap()
                .to_string()
                .contains("original work cutoff"));
            drop(failure);
            assert_eq!((observe(&f), reservations(&f, &owner)), before);
            clock.set(now);
        }
    );
}
