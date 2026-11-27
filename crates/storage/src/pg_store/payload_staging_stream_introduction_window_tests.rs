// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real request-scoped introduction through read-only window confirmation and
//! first allocation. Metadata-only fixtures; no shard bytes are written.
use super::*;

macro_rules! introduced {
    ($target:expr, |$i:ident, $section:ident, $terminal:ident| $body:block) => {{
        let $i = inputs($target);
        seed(&$i);
        let admission = $i.f.handle.admit_current_route().unwrap();
        with_scope(&$i, &admission, |scope| {
            let route = admission.embedded_publication_route(
                NodeId::new(4), $i.f.context.id().pg_id(), $i.f.context.id().cluster_epoch(),
            ).unwrap();
            let $section = route.lock_until(deadline()).unwrap();
            let mut captured = $section.prepare_request_stream_introduction(
                scope, &$i.precondition(), Some(50_000),
            ).unwrap();
            captured.install().unwrap();
            let mut publication = captured.into_publication().unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish().unwrap();
            for member in [0, 4, 2, 3, 1] {
                publication.apply(NodeId::new(member)).unwrap();
            }
            let mut $terminal = publication.into_terminal().unwrap_or_else(|e| panic!("{}", e.error()));
            $body
            Ok(())
        }).unwrap().unwrap();
    }};
}

#[test]
fn staging_stream_introduction_window_requires_retirement_then_allocates_on_original_section() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        introduced!(target.clone(), |i, section, terminal| {
            let id = terminal.id();
            let before = i.observe();
            let failure = terminal
                .test_confirm_window(|_| panic!("unretired inspection"))
                .err()
                .expect("unretired");
            assert!(failure
                .error()
                .to_string()
                .contains("confirmed slot retirement"));
            terminal = failure.into_terminal();
            assert_eq!(terminal.id(), id);
            assert_eq!(terminal.retirement(), Retired::NoAttemptObserved);
            assert_eq!(i.observe(), before);
            terminal.release_creation_proof().unwrap();
            terminal.retire().unwrap();
            let retired = i.observe();
            let retained_proofs = reservations(&i);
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
            assert_eq!(i.observe(), retired, "confirmation mutated metadata");
            let (owner, request, expected) = allocation::inputs(&i.f, target);
            let previous = installation::with_pg(&i, |pg| {
                pg.get_stream_upload(&i.request.session_id).unwrap()
            });
            let allocated = window
                .allocate_stream(&request, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(allocated.id(), id);
            assert_eq!(allocated.segment().session_id, i.request.session_id);
            assert_eq!(allocated.segment().segment_index, 0);
            assert_eq!(allocated.segment().segment_vid, previous.next_segment_vid);
            let after = installation::with_pg(&i, |pg| {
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
            assert_eq!(owner.windows.len(), 1);
            assert_eq!(section.pg_id(), id.pg_id());
            let before_drop = i.observe();
            drop(allocated);
            assert_eq!(i.observe(), before_drop);
            assert_eq!(reservations(&i), retained_proofs);
        });
    }
}

#[test]
fn staging_stream_introduction_window_rejects_changed_primary_and_witness_retaining_terminal() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for member in [4, 0] {
            let _clock =
                crate::clock::test_time_override_guard(crate::clock::current_time_millis());
            introduced!(target.clone(), |i, section, terminal| {
                terminal.release_creation_proof().unwrap();
                terminal.retire().unwrap();
                let id = terminal.id();
                {
                    let node = i.f.map.node(NodeId::new(member)).unwrap().test_node();
                    let pg = node.get_pg(section.pg_id().get()).unwrap();
                    pg.conn.execute_batch(if member == 4 {
                        "UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms + 1"
                    } else {
                        "UPDATE metadata_command_log SET command_checksum = command_checksum + 1"
                    }).unwrap();
                }
                let before = i.observe();
                let held = reservations(&i);
                let failure = terminal
                    .into_confirmed_window()
                    .err()
                    .expect("changed durable evidence");
                assert!(!failure.error().to_string().is_empty());
                let terminal = failure.into_terminal();
                assert_eq!(terminal.id(), id);
                assert_eq!(terminal.retirement(), Retired::Retired);
                drop(terminal);
                assert_eq!(i.observe(), before);
                assert_eq!(reservations(&i), held);
            });
        }
    }
}

#[test]
fn staging_stream_introduction_window_expiry_during_inspection_keeps_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for point in ["before inspection", "before witness", "after witness"] {
            let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
            introduced!(target.clone(), |i, section, terminal| {
                terminal.release_creation_proof().unwrap();
                terminal.retire().unwrap();
                let id = terminal.id();
                assert_eq!(section.pg_id(), id.pg_id());
                let before = i.observe();
                if point == "before inspection" {
                    clock.set(u64::MAX);
                }
                let mut reached = point == "before inspection";
                let failure = terminal
                    .test_confirm_window(|at| {
                        assert_ne!(point, "before inspection");
                        if at == point {
                            reached = true;
                            clock.set(u64::MAX);
                        }
                    })
                    .err()
                    .expect("expired window");
                assert!(reached, "{point}: {}", failure.error());
                let terminal = failure.into_terminal();
                assert_eq!(terminal.id(), id);
                assert_eq!(terminal.retirement(), Retired::Retired);
                let failure = terminal
                    .test_confirm_window(|_| panic!("expired retry inspected"))
                    .err()
                    .expect("must not renew");
                assert_eq!(failure.into_terminal().id(), id);
                assert_eq!(i.observe(), before);
            });
        }
    }
}
