// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only waiting-stream custody and one exact quiescent contender.
use super::*;

#[path = "payload_staging_stream_put_contender_reservation_tests.rs"]
mod reservation;

#[path = "payload_staging_stream_put_contender_deletion_tests.rs"]
pub(in super::super) mod deletion;

#[path = "payload_staging_stream_put_contender_object_tests.rs"]
pub(in super::super) mod object_publication;

#[path = "payload_staging_stream_put_contender_part_tests.rs"]
pub(in super::super) mod part_publication;

#[path = "payload_staging_stream_put_contender_creation_tests.rs"]
mod part_creation;

#[path = "payload_staging_stream_put_contender_completion_tests.rs"]
pub(in super::super) mod multipart_completion;

#[path = "payload_staging_stream_put_contender_abort_tests.rs"]
pub(in super::super) mod stream_abort;

#[path = "payload_staging_stream_put_contender_multipart_abort_tests.rs"]
mod multipart_abort;

#[path = "payload_staging_stream_put_contender_finalizer_tests.rs"]
mod abandoned_finalizer;

#[path = "payload_staging_stream_put_request_tests.rs"]
mod request;

#[test]
fn staging_stream_put_contender_expiry_foreign_section_and_damaged_slot_preserve_custody() {
    let now = crate::clock::current_time_millis();
    let _clock = crate::clock::test_time_override_guard(now);
    for damage in [false, true] {
        let foreign = setup_segments(1);
        let f = setup_segments(1);
        allocation::with_confirmed_duration(
            &f,
            "installed",
            1,
            Duration::from_secs(2),
            |section, mut windows| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = windows
                    .pop()
                    .unwrap()
                    .prepare_stream_put_embedded(section, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()))
                    .into_reinspection();
                let contender = next(&f);
                install(&f, &contender);
                let captured = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let admission = foreign.handle.admit_current_route().unwrap();
                let route = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        contender.id().pg_id(),
                        contender.id().cluster_epoch(),
                    )
                    .unwrap();
                let foreign_section = route.lock_until(deadline()).unwrap();
                let before = (observe(&f), observe(&foreign));
                let failure = captured
                    .finish_embedded(&foreign_section)
                    .err()
                    .expect("foreign section");
                assert!(owner.maximum_cutoff_ms > now + 4_000);
                let failure = crate::clock::with_time_override(now + 4_000, || {
                    section.require_effect().unwrap();
                    failure.retry_embedded(section)
                })
                .err()
                .expect("original cutoff");
                assert_eq!((observe(&f), observe(&foreign)), before);
                if damage {
                    let pg = f
                        .map
                        .node(NodeId::new(4))
                        .unwrap()
                        .test_node()
                        .get_pg(contender.id().pg_id().get())
                        .unwrap();
                    pg.conn
                        .execute_batch(
                            "UPDATE metadata_command_pending_slot SET scope_bucket = NULL",
                        )
                        .unwrap();
                    drop(pg);
                    let before = observe(&f);
                    let failure = failure
                        .retry_embedded(section)
                        .err()
                        .expect("exact slot changed");
                    drop(failure);
                    assert_eq!(observe(&f), before);
                } else {
                    let after = failure
                        .retry_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_applied(&f, &contender, &owner);
                    let fresh = after
                        .reinspect_embedded(section)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(fresh.existing_etag(), None);
                }
            },
        );
    }
}

fn next(f: &Setup) -> ContextualCommand {
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(f.context.id().pg_id().get())
        .unwrap();
    complete_node_startup::next(&pg, f.context.id().cluster_epoch())
}
fn install(f: &Setup, context: &ContextualCommand) {
    let pg = f
        .map
        .node(NodeId::new(4))
        .unwrap()
        .test_node()
        .get_pg(f.context.id().pg_id().get())
        .unwrap();
    let bytes = context.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(bytes.bytes(), bytes.checksum_crc64(), &topology())
            .unwrap();
    complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
}
fn assert_applied(f: &Setup, command: &ContextualCommand, owner: &StagingOwnerRecord) {
    for member in 0..5 {
        let pg = f
            .map
            .node(NodeId::new(member))
            .unwrap()
            .test_node()
            .get_pg(f.context.id().pg_id().get())
            .unwrap();
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            command.id().log_index().get()
        );
        let read = pg.command_build_snapshot().unwrap();
        assert_eq!(append::load(&pg, owner), *owner);
        assert_eq!(
            pg.get_object_generation_reservation(
                &owner.subject.bucket,
                &owner.subject.key,
                &owner.subject.id.attempt
            )
            .unwrap(),
            owner.subject.payload_generation
        );
        read.finish().unwrap();
    }
}

macro_rules! waiting {
    ($window:expr, $section:expr, $expected:expr) => {{
        $window
            .prepare_stream_put_embedded($section, $expected)
            .unwrap_or_else(|e| panic!("{}", e.error()))
            .into_reinspection()
    }};
}

#[test]
fn staging_stream_put_contender_clear_and_one_command_require_fresh_snapshot() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for count in [0, 2] {
        for present in [false, true] {
            let f = setup_segments(count);
            allocation::with_confirmed(&f, "uncertain", |section, window| {
                let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
                let waiting = waiting!(window, section, &expected);
                let contender = next(&f);
                if present {
                    install(&f, &contender);
                }
                let before = observe(&f);
                let captured = waiting
                    .inspect_contender_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(observe(&f), before);
                let after = captured
                    .finish_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                if present {
                    assert_applied(&f, &contender, &owner);
                } else {
                    assert_eq!(observe(&f), before);
                }
                let before = observe(&f);
                let fresh = after
                    .reinspect_embedded(section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(fresh.existing_etag(), None);
                assert_eq!(observe(&f), before);
                let committed = evidence(fresh.test_snapshot(), fresh.encryption_subject());
                let input = input(fresh.test_snapshot(), &committed);
                let terminal = fresh
                    .prepare_terminal_embedded(section, &input, &committed)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let expected_index = if present {
                    contender.id().log_index().get() + 1
                } else {
                    contender.id().log_index().get()
                };
                assert_eq!(terminal.id().log_index().get(), expected_index);
                assert_eq!(observe(&f), before);
            });
        }
    }
}

#[test]
fn staging_stream_put_contender_failure_retries_only_captured_command() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for (phase, point) in [
        ("marker", "before-commit"),
        ("marker", "after-commit"),
        ("application", "after-commit"),
        ("retirement", "before-delete"),
        ("retirement", "after-commit"),
    ] {
        let f = setup_segments(1);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let waiting = waiting!(window, section, &expected);
            let contender = next(&f);
            install(&f, &contender);
            let captured = waiting
                .inspect_contender_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut failed = false;
            let failure = captured
                .test_finish(section, |stage, at| {
                    assert!(!failed, "must stop on first failed effect");
                    if (stage, at) == (phase, point) {
                        failed = true;
                        return Err(StoreError::OperationDeadlineExceeded {
                            context: "stream contender reply lost",
                        });
                    }
                    Ok(())
                })
                .err()
                .expect("injected failure");
            assert!(failed);
            assert!(failure
                .error()
                .to_string()
                .contains("stream contender reply lost"));
            let after = failure
                .retry_embedded(section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_applied(&f, &contender, &owner);
            let successor = next(&f);
            install(&f, &successor);
            let before = observe(&f);
            let failure = after
                .reinspect_embedded(section)
                .err()
                .expect("successor remains a barrier");
            assert!(
                failure.error().to_string().contains("pending"),
                "{}",
                failure.error()
            );
            assert_eq!(observe(&f), before);
        });
    }
}

#[test]
fn staging_stream_put_contender_capture_rejects_changed_session_without_effects() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let waiting = waiting!(window, section, &expected);
        let contender = next(&f);
        install(&f, &contender);
        let pg = f
            .map
            .node(NodeId::new(4))
            .unwrap()
            .test_node()
            .get_pg(f.context.id().pg_id().get())
            .unwrap();
        pg.conn
            .execute_batch("UPDATE stream_uploads SET created_at = created_at + 1")
            .unwrap();
        drop(pg);
        let before = observe(&f);
        let failure = waiting
            .inspect_contender_embedded(section)
            .err()
            .expect("captured session changed");
        assert!(
            failure.error().to_string().contains("session"),
            "{}",
            failure.error()
        );
        drop(failure);
        assert_eq!(observe(&f), before);
    });
}
