// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only reinspection of unaccepted metadata work, not contender draining.
use super::*;

#[test]
fn staging_stream_put_reinspection_preserves_original_bounds_and_domain_on_failure() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    let foreign = setup_segments(1);
    let f = setup_segments(1);
    allocation::with_confirmed_duration(
        &f,
        "installed",
        1,
        Duration::from_secs(2),
        |section, mut windows| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let snapshot = windows
                .pop()
                .unwrap()
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let bounds = snapshot.test_binding_state();
            let admission = foreign.handle.admit_current_route().unwrap();
            let route = admission
                .embedded_publication_route(
                    NodeId::new(4),
                    f.context.id().pg_id(),
                    f.context.id().cluster_epoch(),
                )
                .unwrap();
            let foreign_section = route.lock_until(deadline()).unwrap();
            let before = (observe(&f), observe(&foreign));
            let failure = snapshot
                .into_reinspection()
                .reinspect_embedded(&foreign_section)
                .err()
                .expect("foreign section");
            assert_eq!(failure.test_binding_state(), bounds);
            assert!(owner.maximum_cutoff_ms > now + 4_000);
            let failure = crate::clock::with_time_override(now + 4_000, || {
                section.require_effect().unwrap();
                failure.retry_embedded(section)
            })
            .err()
            .expect("original confirmation deadline");
            assert!(
                failure.error().to_string().contains("deadline"),
                "{}",
                failure.error()
            );
            assert_eq!(failure.test_binding_state(), bounds);
            assert_eq!((observe(&f), observe(&foreign)), before);
            let fresh = failure
                .retry_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(fresh.test_binding_state(), bounds);
            assert_eq!((observe(&f), observe(&foreign)), before);
        },
    );
}

#[test]
fn staging_stream_put_reinspection_cannot_discard_uncertain_or_installed_command() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for state in ["unaccepted", "uncertain", "installed"] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "uncertain", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let bounds = prepared.test_binding_state();
            let id = prepared.id();
            let mut submission = prepared.into_submission();
            match state {
                "uncertain" => assert!(PgStore::test_with_lost_complete_install_confirmation(
                    || submission.install_embedded(section)
                )
                .is_err()),
                "installed" => submission.install_embedded(section).unwrap(),
                _ => {}
            }
            let observed = submission.installation();
            let before = observe(&f);
            if state == "unaccepted" {
                let fresh = submission
                    .into_reinspection()
                    .ok()
                    .expect("unaccepted")
                    .reinspect_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(fresh.test_binding_state(), bounds);
                assert_eq!(fresh.existing_etag(), None);
            } else {
                let mut submission = submission
                    .into_reinspection()
                    .err()
                    .expect("acceptance retained");
                assert_eq!(submission.installation(), observed);
                assert_eq!(submission.id(), id);
                assert_eq!(submission.test_binding_state(), bounds);
                assert_eq!(observe(&f), before);
                submission.install_embedded(section).unwrap();
                assert_eq!(submission.installation(), Observed::Installed);
            }
            assert_eq!(observe(&f), before);
        });
    }
}

#[test]
fn staging_stream_put_reinspection_observes_winner_and_rebuilds_after_definitive_rejection() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for multipart in [false, true] {
        let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let prepared = prepared!(window, section, &expected);
            let old_command = prepared.test_command();
            let bounds = prepared.test_binding_state();
            let mut submission = prepared.into_submission();
            // Owner-local coherent replacement fixture, followed by a real
            // applied command on each member to advance the confirmed prefix.
            // This test does not claim to drive the contender itself.
            let (old, segment) = overwrite::predecessor(multipart);
            let reclaim = overwrite::seed(&f, &old, &segment);
            let winner = {
                let pg = f
                    .map
                    .node(NodeId::new(4))
                    .unwrap()
                    .test_node()
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap();
                complete_node_startup::next(&pg, f.context.id().cluster_epoch())
            };
            for member in 0..5 {
                let pg = f
                    .map
                    .node(NodeId::new(member))
                    .unwrap()
                    .test_node()
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap();
                apply(&pg, &winner);
            }
            let before = observe(&f);
            assert!(submission.install_embedded(section).is_err());
            assert_eq!(submission.installation(), Observed::NoAcceptanceObserved);
            let fresh = submission
                .into_reinspection()
                .ok()
                .expect("definitive rejection")
                .reinspect_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let etag = if multipart {
                crate::ObjectEtag::multipart(42u64.to_be_bytes(), 1)
            } else {
                crate::ObjectEtag::single_part(42)
            }
            .format();
            assert_eq!(fresh.existing_etag(), Some(etag.as_str()));
            assert_eq!(fresh.test_snapshot().stale_payload.as_ref(), Some(&reclaim));
            assert_eq!(fresh.test_binding_state(), bounds);
            let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
            let input = input(fresh.test_snapshot(), &committed);
            let next = fresh
                .prepare_terminal_embedded(section, &input, &committed)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert!(next.id().log_index() > old_command.id().log_index());
            assert_eq!(
                next.id().log_index().get(),
                winner.id().log_index().get() + 1
            );
            assert!(object::payload(&next.test_command())
                .stale_payload
                .is_some());
            assert_eq!(observe(&f), before);
        });
    }
}

#[test]
fn staging_stream_put_reinspection_keeps_pending_contender_and_changed_session_untouched() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for pending in [false, true] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let snapshot = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let bounds = snapshot.test_binding_state();
            for member in 0..5 {
                let pg = f
                    .map
                    .node(NodeId::new(member))
                    .unwrap()
                    .test_node()
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap();
                if pending {
                    if member == 4 {
                        let contender =
                            complete_node_startup::next(&pg, f.context.id().cluster_epoch());
                        complete_node_startup::install(&pg, &contender);
                    }
                } else {
                    pg.conn
                        .execute_batch("UPDATE stream_uploads SET created_at = created_at + 1")
                        .unwrap();
                    complete_application::anchor(&pg, f.context.id());
                    pg.recover_complete_command_state(
                        PgStoreRecoveryContext::for_node(NodeId::new(member)),
                        &topology(),
                    )
                    .unwrap();
                }
            }
            let before = observe(&f);
            let failure = snapshot
                .into_reinspection()
                .reinspect_embedded(section)
                .err()
                .expect("must reject");
            let diagnostic = failure.error().to_string();
            if pending {
                assert!(diagnostic.contains("pending"), "{diagnostic}");
            } else {
                assert!(diagnostic.contains("session"), "{diagnostic}");
            }
            assert_eq!(failure.test_binding_state(), bounds);
            assert_eq!(observe(&f), before);
            let failure = failure.retry_embedded(section).err().expect("same failure");
            assert_eq!(failure.test_binding_state(), bounds);
            drop(failure);
            assert_eq!(observe(&f), before);
        });
    }
}
