// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Metadata-only outer iterations on the original remote primary and mixed
//! cohort. No physical payload/readback or production-selector claim.
use super::super::super::super::stream_put_terminal::{evidence, input};
use super::object_publication::{
    apply_all, prepare_next_waiting_append, stage_attempt, with_prepared_scene, with_scene,
};
use super::*;
use std::cell::Cell;
use std::sync::atomic::AtomicUsize;

fn seed(f: &Mixed, waiting: &crate::StreamPutFinalizeStorageSnapshot) {
    let proof = waiting.session.bucket_write_reservation.as_ref().unwrap();
    let node = f.node(NodeId::new(4));
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    terminal_release::seed_pg_reservations(&pg, proof, None);
    pg.refresh_metadata_command_state_digest().unwrap();
}

struct Value {
    decision: usize,
    dropped: Arc<AtomicUsize>,
}
impl Drop for Value {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

fn observe_all(f: &Mixed, fault: Option<(NodeId, Kind)>, enabled: &Arc<AtomicBool>) -> Events {
    let events = Arc::new(Mutex::new(Vec::new()));
    for n in [0, 4] {
        let node = NodeId::new(n);
        let events = Arc::clone(&events);
        let enabled = Arc::clone(enabled);
        f.remote(node)
            .unwrap()
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                events.lock().unwrap().push((node, kind));
                if Some((node, kind)) == fault && enabled.load(Ordering::SeqCst) {
                    frame.payload = rpc::encode_storage_rpc_success_response(&[0xff]);
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                        .unwrap();
                }
            }));
    }
    events
}

#[test]
fn staging_remote_stream_put_request_retains_decision_across_uncertain_effects() {
    for tls in [false, true] {
        for point in [
            None,
            Some((4, Kind::StagingStreamPutInstall)),
            Some((4, PUBLISH)),
            Some((0, APPLY)),
            Some((4, APPLY)),
            Some((4, RELEASE)),
            Some((4, RETIRE)),
        ] {
            with_scene(tls, None, |f, client, session, window, expected, _| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let waiting = snapshot.test_snapshot().clone();
                let cutoff = snapshot.test_reinspection_evidence().3;
                let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                seed(f, &waiting);
                let enabled = Arc::new(AtomicBool::new(true));
                let events = observe_all(f, point.map(|(n, k)| (NodeId::new(n), k)), &enabled);
                let calls = Cell::new(0);
                let dropped = Arc::new(AtomicUsize::new(0));
                let shadows = f.shadows();
                let request = snapshot.into_remote_request(|snapshot, captured| {
                    assert_eq!(snapshot, &waiting);
                    assert_eq!(captured.canonical_bytes(), subject);
                    calls.set(calls.get() + 1);
                    let committed = evidence(snapshot, captured);
                    Ok::<_, &'static str>((
                        input(snapshot, &committed),
                        committed,
                        Value {
                            decision: calls.get(),
                            dropped: Arc::clone(&dropped),
                        },
                    ))
                });
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let result = request.advance_remote(client, session, &replicas);
                assert_eq!(calls.get(), 1);
                assert_eq!(dropped.load(Ordering::SeqCst), 0);
                let step = if point.is_some() {
                    let failure = result.err().expect("lost effect confirmation");
                    assert!(failure.request_error().is_none());
                    assert!(failure.storage_error().is_some());
                    let unchanged = (f.observe(), events.lock().unwrap().clone());
                    let failure = crate::clock::with_time_override(cutoff, || {
                        failure.retry_remote(client, session, &replicas)
                    })
                    .err()
                    .expect("immutable cutoff retains uncertain work");
                    assert_eq!((f.observe(), events.lock().unwrap().clone()), unchanged);
                    assert_eq!(calls.get(), 1);
                    assert_eq!(dropped.load(Ordering::SeqCst), 0);
                    enabled.store(false, Ordering::SeqCst);
                    failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                } else {
                    result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                };
                let outcome = step
                    .into_outcome_or_reinspection()
                    .ok()
                    .expect("own PUT complete");
                assert_eq!(calls.get(), 1);
                assert_eq!(outcome.value.decision, 1);
                assert_eq!(outcome.live_size, 4);
                assert_eq!(dropped.load(Ordering::SeqCst), 0);
                for n in 0..5 {
                    let node = f.node(NodeId::new(n));
                    let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                    assert!(matches!(
                        pg.get_stream_upload(&waiting.session.session_id),
                        Err(crate::MetadataError::StreamSessionNotFound { .. })
                    ));
                    let crate::StoredObject::Live(object) = pg
                        .get_object_meta(&waiting.session.bucket, &waiting.session.key)
                        .unwrap()
                    else {
                        panic!("live object")
                    };
                    assert_eq!(object.generation_id, waiting.generation_id);
                    assert_eq!(object.encryption, outcome.encryption);
                    assert_eq!(object.size, outcome.live_size);
                }
                for event in [
                    (4, Kind::StagingStreamPutPrepare),
                    (4, Kind::StagingStreamPutInstall),
                    (4, PUBLISH),
                    (0, APPLY),
                    (4, APPLY),
                    (4, RELEASE),
                    (4, RETIRE),
                ] {
                    assert_eq!(
                        events
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|&&(n, k)| (n, k) == (NodeId::new(event.0), event.1))
                            .count(),
                        1 + usize::from(point == Some(event)),
                        "{event:?} after {point:?}"
                    );
                }
                let before = f.observe();
                drop(outcome);
                assert_eq!(dropped.load(Ordering::SeqCst), 1);
                assert_eq!(f.observe(), before);
                assert_eq!(f.shadows(), shadows);
            });
        }
    }
}

#[test]
fn staging_remote_stream_put_request_definitive_nonacceptance_requires_fresh_decision() {
    for tls in [false, true] {
        with_scene(tls, None, |f, client, session, window, expected, _| {
            let snapshot = window
                .prepare_stream_put_remote(client, session, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            seed(f, snapshot.test_snapshot());
            let before = f.observe();
            let calls = Cell::new(0);
            let dropped = Arc::new(AtomicUsize::new(0));
            let request = snapshot.into_remote_request(|snapshot, subject| {
                calls.set(calls.get() + 1);
                let committed = evidence(snapshot, subject);
                Ok::<_, &'static str>((
                    input(snapshot, &committed),
                    committed,
                    Value {
                        decision: calls.get(),
                        dropped: Arc::clone(&dropped),
                    },
                ))
            });
            let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
            // Missing the required remote witness fails finish preflight before
            // installation can be sent. Unlike a remote error reply, this is
            // authoritative evidence of no acceptance.
            let failure = request
                .advance_remote(client, session, &[])
                .err()
                .expect("definitive preflight rejection");
            assert!(failure.storage_error().is_some());
            assert_eq!(calls.get(), 1);
            assert_eq!(dropped.load(Ordering::SeqCst), 0);
            assert_eq!(f.observe(), before);
            let outcome = failure
                .retry_remote(client, session, &replicas)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .ok()
                .expect("fresh command");
            assert_eq!(calls.get(), 2);
            assert_eq!(dropped.load(Ordering::SeqCst), 1);
            assert_eq!(outcome.value.decision, 2);
            drop(outcome);
            assert_eq!(dropped.load(Ordering::SeqCst), 2);
        });
    }
}

#[test]
fn staging_remote_stream_put_request_yields_and_rejects_successor_before_reinspection() {
    for tls in [false, true] {
        for lost in [false, true] {
            with_scene(tls, None, |f, client, session, window, expected, _| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let calls = Cell::new(0);
                let request = snapshot.into_remote_request(|snapshot, subject| {
                    calls.set(calls.get() + 1);
                    let committed = evidence(snapshot, subject);
                    Ok::<_, &'static str>((input(snapshot, &committed), committed, ()))
                });
                install(f, false);
                let enabled = Arc::new(AtomicBool::new(lost));
                let events = observe_all(f, Some((NodeId::new(0), APPLY)), &enabled);
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let result = request.advance_remote(client, session, &replicas);
                assert_eq!(calls.get(), 0);
                let step = if lost {
                    let failure = result.err().expect("uncertain contender");
                    enabled.store(false, Ordering::SeqCst);
                    failure
                        .retry_remote(client, session, &replicas)
                        .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                } else {
                    result.unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                };
                let request = step
                    .into_outcome_or_reinspection()
                    .expect_err("one contender yields");
                assert_eq!(calls.get(), 0);
                install(f, false);
                let before = f.observe();
                events.lock().unwrap().clear();
                let failure = request
                    .advance_remote(client, session, &replicas)
                    .err()
                    .expect("successor blocks reinspection");
                let failure = failure
                    .retry_remote(client, session, &replicas)
                    .err()
                    .expect("barrier retained");
                assert!(failure.storage_error().is_some());
                assert_eq!(calls.get(), 0);
                assert!(!events.lock().unwrap().iter().any(|&(_, k)| matches!(
                    k,
                    PUBLISH
                        | APPLY
                        | RELEASE
                        | RETIRE
                        | Kind::StagingStreamPutPrepare
                        | Kind::StagingStreamPutInstall
                )));
                drop(failure);
                assert_eq!(f.observe(), before);
            });
        }
    }
}

#[test]
fn staging_remote_stream_put_request_can_publish_only_on_the_iteration_after_drain() {
    for tls in [false, true] {
        with_scene(tls, None, |f, client, session, window, expected, _| {
            let snapshot = window
                .prepare_stream_put_remote(client, session, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let waiting = snapshot.test_snapshot().clone();
            seed(f, &waiting);
            let calls = Cell::new(0);
            let request = snapshot.into_remote_request(|snapshot, subject| {
                calls.set(calls.get() + 1);
                assert_eq!(snapshot, &waiting);
                let committed = evidence(snapshot, subject);
                Ok::<_, &'static str>((input(snapshot, &committed), committed, "fresh decision"))
            });
            let contender = install(f, false);
            let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
            let events = observe_all(f, None, &Arc::new(AtomicBool::new(false)));
            let request = request
                .advance_remote(client, session, &replicas)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .expect_err("not our success");
            assert_eq!(calls.get(), 0);
            assert_settled(f, &contender, &waiting);
            assert!(!events.lock().unwrap().iter().any(|&(_, k)| matches!(
                k,
                Kind::StagingStreamPutPrepare | Kind::StagingStreamPutInstall
            )));
            let outcome = request
                .advance_remote(client, session, &replicas)
                .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                .into_outcome_or_reinspection()
                .ok()
                .expect("own publication");
            assert_eq!(calls.get(), 1);
            assert_eq!(outcome.value, "fresh decision");
            assert_eq!(outcome.live_size, 4);
        });
    }
}

#[test]
fn staging_remote_stream_put_request_decides_from_winner_and_preserves_request_error() {
    for tls in [false, true] {
        with_prepared_scene(
            tls,
            None,
            |f| {
                apply_all(f, &f.context);
                let (waiting, _, _) = allocation_remote::inputs(f, StagingTarget::StreamPut);
                let mut owner = fresh_capture::template(StagingTarget::DirectPut);
                owner.subject.id.attempt = crate::tests::stream_session_id("request-winner");
                let owner = stage_attempt(f, owner, 1);
                prepare_next_waiting_append(f, &waiting);
                owner
            },
            |f, client, session, window, expected, _, winner| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert!(snapshot.existing_etag().is_none());
                let subject = snapshot.encryption_subject().canonical_bytes().to_vec();
                let (command, _) =
                    object_publication::install_publication(f, &winner, snapshot.test_snapshot());
                let etag = object::payload(&command).object.etag.format();
                let calls = Cell::new(0);
                let request = snapshot.into_remote_request(|snapshot, captured| {
                    calls.set(calls.get() + 1);
                    assert_eq!(captured.canonical_bytes(), subject);
                    assert_eq!(snapshot.existing_etag.as_ref(), Some(&etag));
                    let committed = evidence(snapshot, captured);
                    if snapshot.existing_etag.is_some() {
                        return Err("precondition failed");
                    }
                    Ok((input(snapshot, &committed), committed, ()))
                });
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let request = request
                    .advance_remote(client, session, &replicas)
                    .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                    .into_outcome_or_reinspection()
                    .expect_err("contender yield");
                assert_eq!(calls.get(), 0);
                let before = (f.observe(), f.shadows());
                let failure = request
                    .advance_remote(client, session, &replicas)
                    .err()
                    .expect("fresh winner rejects");
                assert_eq!(failure.request_error(), Some(&"precondition failed"));
                assert!(failure.storage_error().is_none());
                assert_eq!(calls.get(), 1);
                drop(failure);
                assert_eq!((f.observe(), f.shadows()), before);
            },
        );
    }
}

#[test]
fn staging_remote_stream_put_request_rejects_expiry_and_reconnected_primary_without_effects() {
    for tls in [false, true] {
        for reconnect in [false, true] {
            with_scene(tls, None, |f, client, session, window, expected, _| {
                let snapshot = window
                    .prepare_stream_put_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let cutoff = snapshot.test_reinspection_evidence().3;
                let calls = Cell::new(0);
                let request = snapshot.into_remote_request(|snapshot, subject| {
                    calls.set(calls.get() + 1);
                    let committed = evidence(snapshot, subject);
                    Ok::<_, &'static str>((input(snapshot, &committed), committed, ()))
                });
                install(f, false);
                let replicas = [&*f.remote(NodeId::new(0)).unwrap().client];
                let request = request
                    .advance_remote(client, session, &replicas)
                    .unwrap_or_else(|e| panic!("{:?}", e.storage_error()))
                    .into_outcome_or_reinspection()
                    .expect_err("yield");
                let before = (f.observe(), f.shadows());
                let events = observe_all(f, None, &Arc::new(AtomicBool::new(false)));
                if reconnect {
                    session.test_close_primary_section();
                    let reopened = client
                        .open_metadata_command_critical_section_until(
                            f.context.id().pg_id(),
                            deadline(),
                        )
                        .unwrap();
                    // Ignore the explicitly opened replacement section's acquisition.
                    events.lock().unwrap().clear();
                    let failure = request
                        .advance_remote(client, &reopened, &replicas)
                        .err()
                        .expect("original session only");
                    assert!(failure
                        .storage_error()
                        .unwrap()
                        .to_string()
                        .contains("original"));
                    let failure = failure
                        .retry_remote(client, &reopened, &replicas)
                        .err()
                        .expect("still original session");
                    drop(failure);
                } else {
                    crate::clock::with_time_override(cutoff, || {
                        let failure = request
                            .advance_remote(client, session, &replicas)
                            .err()
                            .expect("original cutoff");
                        assert!(failure
                            .storage_error()
                            .unwrap()
                            .to_string()
                            .contains("original work cutoff"));
                        let failure = failure
                            .retry_remote(client, session, &replicas)
                            .err()
                            .expect("cannot renew cutoff");
                        drop(failure);
                    });
                }
                assert_eq!(calls.get(), 0);
                assert!(events.lock().unwrap().is_empty());
                assert_eq!((f.observe(), f.shadows()), before);
            });
        }
    }
}
