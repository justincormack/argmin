// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only outer iterations. No physical write/readback or live selector.
use super::*;
use std::cell::Cell;

fn seed(f: &Setup, snapshot: &crate::StreamPutFinalizeStorageSnapshot) {
    let proof = snapshot.session.bucket_write_reservation.as_ref().unwrap();
    let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
    let primary = f.map.pg_route(bucket_pg).unwrap().primary_node_id();
    let pg = f
        .map
        .node(primary)
        .unwrap()
        .test_node()
        .get_pg(bucket_pg.get())
        .unwrap();
    terminal_release::seed_pg_reservations(&pg, proof, None);
    pg.refresh_metadata_command_state_digest().unwrap();
}

#[test]
fn staging_stream_put_request_retries_keep_the_decision_only_after_acceptance() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    for stop in [
        "before-install",
        "lost-install",
        "marker",
        "application",
        "release",
        "retirement",
        "none",
    ] {
        let f = setup_segments(2);
        allocation::with_confirmed(&f, "installed", |section, window| {
            let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
            let snapshot = window
                .prepare_stream_put_embedded(section, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            seed(&f, snapshot.test_snapshot());
            let session_id = snapshot.test_snapshot().session.session_id.clone();
            let calls = Cell::new(0);
            let request = snapshot.into_request(|snapshot, subject| {
                calls.set(calls.get() + 1);
                let committed = evidence(snapshot, subject);
                Ok::<_, &'static str>((input(snapshot, &committed), committed, calls.get()))
            });
            let result = if stop == "lost-install" {
                PgStore::test_with_lost_complete_install_confirmation(|| {
                    request.advance_embedded(section)
                })
            } else {
                request.test_advance(section, |stage, point| {
                    if (stop == "before-install" && stage == "installation")
                        || (stage == stop && (point == "after-commit" || point == "before"))
                    {
                        Err(StoreError::OperationDeadlineExceeded {
                            context: "request phase fault",
                        })
                    } else {
                        Ok(())
                    }
                })
            };
            assert_eq!(calls.get(), 1);
            let step = if stop == "none" {
                result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            } else {
                let failure = result.err().expect("injected phase failure");
                assert!(failure.request_error().is_none());
                assert!(failure.storage_error().is_some());
                failure
                    .retry_embedded(section)
                    .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            };
            let outcome = step
                .into_outcome_or_reinspection()
                .ok()
                .expect("own publication completed");
            let expected_calls = if stop == "before-install" { 2 } else { 1 };
            assert_eq!(calls.get(), expected_calls, "{stop}");
            assert_eq!(outcome.value, expected_calls);
            assert_eq!(outcome.live_size, 8);
            for member in 0..5 {
                let pg = f
                    .map
                    .node(NodeId::new(member))
                    .unwrap()
                    .test_node()
                    .get_pg(f.context.id().pg_id().get())
                    .unwrap();
                assert!(pg.get_stream_upload(&session_id).is_err());
            }
        });
    }
}

#[test]
fn staging_stream_put_request_yields_then_decides_from_the_object_winner() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = allocation::setup_live_with_floor(StagingTarget::StreamPut, true, Some(10));
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (owner, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let snapshot = window
            .prepare_stream_put_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(snapshot.existing_etag(), None);
        let calls = Cell::new(0);
        let winner = object_publication::competitor(&f, StagingTarget::DirectPut, 1);
        let command = object_publication::command(&f, &winner, None);
        reservation::seed(&f, &owner, &command);
        let etag = object::payload(&command).object.etag.format();
        let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology()).unwrap();
        install(&f, &context);
        let request = snapshot.into_request(|snapshot, subject| {
            calls.set(calls.get() + 1);
            assert_eq!(snapshot.existing_etag.as_ref(), Some(&etag));
            let committed = evidence(snapshot, subject);
            if snapshot.existing_etag.is_some() {
                return Err("precondition failed");
            }
            Ok((input(snapshot, &committed), committed, ()))
        });
        let request = request
            .advance_embedded(section)
            .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            .into_outcome_or_reinspection()
            .expect_err("contender is not our success");
        assert_eq!(calls.get(), 0);
        let before = observe(&f);
        let failure = request
            .advance_embedded(section)
            .err()
            .expect("fresh decision rejects winner");
        assert_eq!(failure.request_error(), Some(&"precondition failed"));
        assert!(failure.storage_error().is_none());
        assert_eq!(calls.get(), 1);
        assert_eq!(observe(&f), before);
        drop(failure);
        assert_eq!(observe(&f), before);
    });
}

#[test]
fn staging_stream_put_request_cannot_drain_successor_before_winner_reinspection() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let snapshot = window
            .prepare_stream_put_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        let calls = Cell::new(0);
        let request = snapshot.into_request(|snapshot, subject| {
            calls.set(calls.get() + 1);
            let committed = evidence(snapshot, subject);
            Ok::<_, &'static str>((input(snapshot, &committed), committed, ()))
        });
        install(&f, &next(&f));
        let request = request
            .advance_embedded(section)
            .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            .into_outcome_or_reinspection()
            .expect_err("yield");
        install(&f, &next(&f));
        let before = observe(&f);
        let failure = request
            .advance_embedded(section)
            .err()
            .expect("successor blocks reinspection");
        let failure = failure
            .retry_embedded(section)
            .err()
            .expect("retry preserves barrier");
        assert!(failure.storage_error().is_some());
        assert_eq!(calls.get(), 0);
        assert_eq!(observe(&f), before);
        drop(failure);
        assert_eq!(observe(&f), before);
    });
}

#[test]
fn staging_stream_put_request_contender_retry_yields_before_decision() {
    let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let f = setup_segments(1);
    allocation::with_confirmed(&f, "installed", |section, window| {
        let (_, _, expected) = allocation::inputs(&f, StagingTarget::StreamPut);
        let snapshot = window
            .prepare_stream_put_embedded(section, &expected)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        seed(&f, snapshot.test_snapshot());
        let calls = Cell::new(0);
        let request = snapshot.into_request(|snapshot, subject| {
            calls.set(calls.get() + 1);
            let committed = evidence(snapshot, subject);
            Ok::<_, &'static str>((input(snapshot, &committed), committed, ()))
        });
        let contender = next(&f);
        install(&f, &contender);
        let failure = request
            .test_advance(section, |stage, point| {
                if stage == "application" && point == "after-commit" {
                    Err(StoreError::OperationDeadlineExceeded {
                        context: "lost contender apply reply",
                    })
                } else {
                    Ok(())
                }
            })
            .err()
            .expect("uncertain contender, not a request decision");
        assert!(failure
            .storage_error()
            .unwrap()
            .to_string()
            .contains("lost contender apply reply"));
        assert_eq!(calls.get(), 0);
        let request = failure
            .retry_embedded(section)
            .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            .into_outcome_or_reinspection()
            .expect_err("must yield after finishing contender");
        assert_eq!(calls.get(), 0);
        let outcome = request
            .advance_embedded(section)
            .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
            .into_outcome_or_reinspection()
            .ok()
            .expect("own command completed");
        assert_eq!(calls.get(), 1);
        assert_eq!(outcome.live_size, 4);
    });
}

#[test]
fn staging_stream_put_request_preserves_the_original_cutoff_across_yield_and_retry() {
    let now = crate::clock::current_time_millis();
    let clock = crate::clock::test_time_override_guard(now);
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
            let calls = Cell::new(0);
            let request = snapshot.into_request(|snapshot, subject| {
                calls.set(calls.get() + 1);
                let committed = evidence(snapshot, subject);
                Ok::<_, &'static str>((input(snapshot, &committed), committed, ()))
            });
            install(&f, &next(&f));
            let request = request
                .advance_embedded(section)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("yield");
            assert!(owner.maximum_cutoff_ms > now + 4_000);
            clock.set(now + 4_000);
            section.require_effect().unwrap();
            let before = observe(&f);
            let failure = request
                .advance_embedded(section)
                .err()
                .expect("expired original cutoff");
            let failure = failure
                .retry_embedded(section)
                .err()
                .expect("no renewed cutoff");
            assert!(failure
                .storage_error()
                .unwrap()
                .to_string()
                .contains("original work cutoff"));
            assert_eq!(calls.get(), 0);
            assert_eq!(observe(&f), before);
        },
    );
}
