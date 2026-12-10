// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Request-owned introduction through remote confirmation and first allocation.
//! Metadata-only fixtures: allocation grants no physical-write permission.
use super::*;
use crate::node_runtime::pg_store::payload_staging::submission::InstallationObservation;

#[path = "payload_staging_stream_introduction_file_tests.rs"]
mod files;

pub(super) fn allocation_inputs(
    i: &RemoteInputs,
) -> (
    crate::PrepareStreamUploadSegmentAppendReq,
    crate::types::ExpectedStreamAppendState,
) {
    with_pg(i, |pg| {
        let snapshot = pg.command_build_snapshot().unwrap();
        let owner = sql::load(&pg.conn, i.f.context.id().pg_id(), &i.request.session_id)
            .unwrap()
            .unwrap();
        let expected = preparation::expected(pg, &owner);
        let request = crate::PrepareStreamUploadSegmentAppendReq {
            session_id: i.request.session_id.clone(),
            segment_index: owner.windows.last().unwrap().index,
            size: 4,
            segment_crc64: 0,
            payload_crc64: 0,
        };
        snapshot.finish().unwrap();
        (request, expected)
    })
}

#[test]
fn staging_stream_introduction_remote_window_prepare_failure_never_allocates() {
    for (target, tls) in [
        (StagingTarget::StreamPut, false),
        (multipart_target(), true),
    ] {
        for mode in ["declined", "bad ciphertext length", "expired"] {
            published!(
                target.clone(),
                tls,
                |i, primary, route, session, p, before, held, proof| {
                    apply_all(&i, &mut p);
                    let mut terminal = p
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    terminal.release_creation_proof().unwrap();
                    terminal.retire().unwrap();
                    let id = terminal.id();
                    let (_, cutoff) = terminal.test_bounds();
                    let window = terminal
                        .into_confirmed_window()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let state = i.f.observe();
                    let proofs = reservations(&i);
                    let dispatches = Arc::new(AtomicUsize::new(0));
                    let hit = Arc::clone(&dispatches);
                    primary
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, _| {
                            if kind == Kind::ObjectStreamSegmentAppendPrepare {
                                hit.fetch_add(1, Ordering::SeqCst);
                            }
                        }));
                    let mut clock = None;
                    let mut calls = 0;
                    let failed = window
                        .prepare_and_allocate_first_segment(4, |context| {
                            calls += 1;
                            match mode {
                                "declined" => Err("cannot prepare segment"),
                                "bad ciphertext length" => Ok((vec![], 0)),
                                "expired" => {
                                    let size = context.encryption().segment_stored_size(4).unwrap();
                                    clock = Some(crate::clock::test_time_override_guard(cutoff));
                                    Ok((vec![0; size as usize], 0))
                                }
                                _ => unreachable!(),
                            }
                        })
                        .err()
                        .expect("first segment preparation failed");
                    drop(clock);
                    let (custody, error) = failed.into_parts();
                    assert_eq!(
                        error,
                        (mode == "declined").then_some("cannot prepare segment")
                    );
                    if mode == "bad ciphertext length" {
                        assert!(custody
                            .error()
                            .to_string()
                            .contains("first segment ciphertext length"));
                    }
                    if mode == "expired" {
                        assert!(
                            custody.error().to_string().contains("deadline")
                                || custody.error().to_string().contains("expired")
                        );
                    }
                    assert_eq!(custody.id(), id);
                    assert_eq!(
                        custody.test_installation_observation(),
                        Some(ContextSubmissionObservation {
                            command_id: id,
                            installation: InstallationObservation::Installed,
                        })
                    );
                    drop(custody);
                    assert_eq!(calls, 1);
                    assert_eq!(dispatches.load(Ordering::SeqCst), 0);
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(reservations(&i), proofs);
                    assert_retained(&i, &proof);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_window_rejects_changed_primary_and_witness() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for member in [4, 0] {
                published!(
                    target.clone(),
                    tls,
                    |i, primary, route, session, p, before, held, _proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.release_creation_proof().unwrap();
                        terminal.retire().unwrap();
                        let id = terminal.id();
                        let bounds = terminal.test_bounds();
                        {
                            let node = i.f.node(NodeId::new(member));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            pg.conn.execute_batch(if member == 4 {
                            "UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms + 1"
                        } else {
                            "UPDATE metadata_command_log SET command_checksum = command_checksum + 1"
                        }).unwrap();
                        }
                        let state = i.f.observe();
                        let proofs = reservations(&i);
                        let failed = terminal
                            .into_confirmed_window()
                            .err()
                            .expect("changed evidence");
                        assert!(!failed.error().to_string().is_empty());
                        let terminal = failed.into_terminal();
                        assert_eq!(terminal.id(), id);
                        assert_eq!(terminal.test_bounds(), bounds);
                        assert_eq!(terminal.retirement(), Retired::Retired);
                        drop(terminal);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_window_allocation_lost_or_malformed_reply_retains_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for lost in [false, true] {
                published!(
                    target.clone(),
                    tls,
                    |i, primary, route, session, p, before, held, proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.release_creation_proof().unwrap();
                        terminal.retire().unwrap();
                        let id = terminal.id();
                        let window = terminal
                            .into_confirmed_window()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let previous = with_pg(&i, |pg| {
                            pg.get_stream_upload(&i.request.session_id).unwrap()
                        });
                        let proofs = reservations(&i);
                        let calls = Arc::new(AtomicUsize::new(0));
                        let seen = Arc::clone(&calls);
                        primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == Kind::ObjectStreamSegmentAppendPrepare {
                                seen.fetch_add(1, Ordering::SeqCst);
                                if lost {
                                    crate::node_runtime::server::StorageNodeServer::test_lose_stream_allocation_reply();
                                } else {
                                    frame.payload = rpc::encode_storage_rpc_success_response(b"bad allocation reply");
                                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                }
                            }
                        }));
                        let failed = window
                            .allocate_first_segment(4, 0, 0)
                            .err()
                            .expect("unconfirmed allocation");
                        assert_eq!(calls.load(Ordering::SeqCst), 1);
                        assert_eq!(failed.id(), id);
                        assert_eq!(
                            failed.test_installation_observation(),
                            Some(ContextSubmissionObservation {
                                command_id: id,
                                installation: InstallationObservation::Installed,
                            })
                        );
                        let after = with_pg(&i, |pg| {
                            pg.get_stream_upload(&i.request.session_id).unwrap()
                        });
                        assert_eq!(
                            after.next_segment_vid.get(),
                            previous.next_segment_vid.get() + 1
                        );
                        assert_retained(&i, &proof);
                        let state = i.f.observe();
                        drop(failed);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_window_requires_retirement_then_allocates_unix_tls() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            published!(
                target.clone(),
                tls,
                |i, primary, route, session, p, before, held, proof| {
                    apply_all(&i, &mut p);
                    let mut terminal = p
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let id = terminal.id();
                    let bounds = terminal.test_bounds();
                    let state = i.f.observe();
                    let failed = terminal
                        .test_confirm_window(|_| panic!("unretired inspection"))
                        .err()
                        .expect("unretired");
                    assert!(failed
                        .error()
                        .to_string()
                        .contains("confirmed slot retirement"));
                    terminal = failed.into_terminal();
                    assert_eq!(terminal.test_bounds(), bounds);
                    assert_eq!(i.f.observe(), state);
                    terminal.release_creation_proof().unwrap();
                    terminal.retire().unwrap();
                    let retired = i.f.observe();
                    let proofs = reservations(&i);
                    let mut points = Vec::new();
                    let window = terminal
                        .test_confirm_window(|at| points.push(at))
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert!(points.contains(&"before witness"));
                    assert!(points.contains(&"after witness"));
                    assert_eq!(window.id(), id);
                    assert_eq!(window.observation().witness, Some(NodeId::new(0)));
                    assert_eq!(
                        window.observation().prefix.applied_log_index,
                        id.log_index().get()
                    );
                    window.require_valid().unwrap();
                    assert_eq!(i.f.observe(), retired, "confirmation mutated metadata");
                    let previous = with_pg(&i, |pg| {
                        pg.get_stream_upload(&i.request.session_id).unwrap()
                    });
                    let allocated = window
                        .allocate_first_segment(4, 0, 0)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(allocated.id(), id);
                    assert_eq!(allocated.segment().session_id, i.request.session_id);
                    assert_eq!(allocated.segment().segment_index, 0);
                    assert_eq!(allocated.segment().segment_vid, previous.next_segment_vid);
                    let after = with_pg(&i, |pg| {
                        pg.get_stream_upload(&i.request.session_id).unwrap()
                    });
                    assert_eq!(
                        after.next_segment_vid.get(),
                        previous.next_segment_vid.get() + 1
                    );
                    assert_eq!(after.encryption, previous.encryption);
                    assert_eq!(
                        after.bucket_write_reservation,
                        previous.bucket_write_reservation
                    );
                    assert_eq!(
                        allocated.test_binding_state().1,
                        Some(ContextSubmissionObservation {
                            command_id: id,
                            installation: InstallationObservation::Installed
                        })
                    );
                    assert!(allocated.test_binding_state().0 <= bounds.0);
                    assert_retained(&i, &proof);
                    let state = i.f.observe();
                    drop(allocated);
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(reservations(&i), proofs);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_window_expiry_retains_terminal_and_allocation_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for point in [
                "before confirmation",
                "after witness",
                "after primary",
                "before allocation",
            ] {
                published!(
                    target.clone(),
                    tls,
                    |i, primary, route, session, p, before, held, proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.release_creation_proof().unwrap();
                        terminal.retire().unwrap();
                        let id = terminal.id();
                        let bounds = terminal.test_bounds();
                        let state = i.f.observe();
                        let proofs = reservations(&i);
                        let mut clock = None;
                        let mut reached =
                            point == "before confirmation" || point == "before allocation";
                        if point == "before confirmation" {
                            clock = Some(crate::clock::test_time_override_guard(bounds.1));
                        }
                        let result = terminal.test_confirm_window(|at| {
                            if point == at {
                                reached = true;
                                clock = Some(crate::clock::test_time_override_guard(bounds.1));
                            }
                        });
                        assert!(reached, "expiry hook {point} was not reached");
                        if point == "before allocation" {
                            let window = result.unwrap_or_else(|e| panic!("{}", e.error()));
                            clock = Some(crate::clock::test_time_override_guard(bounds.1));
                            assert!(window.require_valid().is_err());
                            let failed = window
                                .allocate_first_segment(4, 0, 0)
                                .err()
                                .expect("expired allocation");
                            assert_eq!(failed.id(), id);
                            assert_eq!(
                                failed.test_installation_observation(),
                                Some(ContextSubmissionObservation {
                                    command_id: id,
                                    installation: InstallationObservation::Installed
                                })
                            );
                            drop(failed);
                        } else {
                            let failed = result.err().expect("expired confirmation");
                            let terminal = failed.into_terminal();
                            assert_eq!(terminal.id(), id);
                            assert_eq!(terminal.test_bounds(), bounds);
                            assert_eq!(terminal.retirement(), Retired::Retired);
                            drop(terminal);
                        }
                        drop(clock);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                        assert_retained(&i, &proof);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_window_cannot_reconnect_confirmation_or_allocation() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for confirmed in [false, true] {
                published!(
                    target.clone(),
                    tls,
                    |i, primary, route, session, p, before, held, proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.release_creation_proof().unwrap();
                        terminal.retire().unwrap();
                        let id = terminal.id();
                        let state = i.f.observe();
                        let proofs = reservations(&i);
                        if confirmed {
                            let window = terminal
                                .into_confirmed_window()
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            session.test_close_primary_section();
                            let _replacement = primary
                                .client
                                .open_complete_fanout_primary(&route, deadline())
                                .unwrap();
                            let failed = window
                                .allocate_first_segment(4, 0, 0)
                                .err()
                                .expect("original session closed");
                            assert_eq!(failed.id(), id);
                            assert_eq!(
                                failed.test_installation_observation(),
                                Some(ContextSubmissionObservation {
                                    command_id: id,
                                    installation: InstallationObservation::Installed
                                })
                            );
                        } else {
                            session.test_close_primary_section();
                            let _replacement = primary
                                .client
                                .open_complete_fanout_primary(&route, deadline())
                                .unwrap();
                            let failed = terminal
                                .test_confirm_window(|_| panic!("closed session inspected"))
                                .err()
                                .expect("original session closed");
                            let terminal = failed.into_terminal();
                            assert_eq!(terminal.id(), id);
                            assert_eq!(terminal.retirement(), Retired::Retired);
                        }
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                        assert_retained(&i, &proof);
                    }
                );
            }
        }
    }
}
