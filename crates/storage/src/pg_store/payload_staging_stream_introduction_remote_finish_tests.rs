// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Whole-driver custody and retry matrix on real Unix/TLS sessions. Metadata-only
//! fixtures; the neighboring file-chain tests use real encrypted shard payloads.
use super::*;

fn inputs(target: StagingTarget, tls: bool) -> RemoteInputs {
    let i = fixture_with_remotes(target, [(4, tls), (0, !tls)]);
    for peer in &i.f.remote {
        peer.server.test_install_window_receiver_peers(
            i.f.remote.iter().map(|p| (p.node, p.client.test_execution_endpoint().clone())).collect(),
            crate::node_runtime::pg_store::payload_staging::tests::complete_log_rpc::window_receiver_auth_for(i.f.context.id().cluster_epoch(), peer.node.as_u32()),
        );
    }
    i
}
fn injected() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: "remote introduction finish injection",
    }
}

fn fail_reply(peer: &fanout_mixed::Remote, kind: Kind, lost: bool) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let hit = Arc::clone(&count);
    peer.server
        .set_response_frame_test_hook(Arc::new(move |actual, frame| {
            if actual != kind || hit.fetch_add(1, Ordering::SeqCst) != 0 {
                return;
            }
            if lost {
                use crate::node_runtime::server::StorageNodeServer as Server;
                match kind {
                    INSTALL => Server::test_lose_stream_introduction_reply(),
                    Kind::MetadataCommandPublicationStart => Server::test_lose_publication_reply(),
                    Kind::MetadataCommandApplyAndRecord => Server::test_lose_application_reply(),
                    RETIRE => Server::test_lose_retirement_reply(),
                    _ => panic!("unsupported reply fault"),
                }
            } else {
                frame.payload = rpc::encode_storage_rpc_success_response(b"bad finish reply");
                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                    .unwrap();
            }
        }));
    count
}

#[test]
fn staging_stream_introduction_remote_finish_retries_put_unix() {
    retry_matrix(StagingTarget::StreamPut, false);
}
#[test]
fn staging_stream_introduction_remote_finish_retries_put_tls() {
    retry_matrix(StagingTarget::StreamPut, true);
}
#[test]
fn staging_stream_introduction_remote_finish_retries_part_unix() {
    retry_matrix(multipart_target(), false);
}
#[test]
fn staging_stream_introduction_remote_finish_retries_part_tls() {
    retry_matrix(multipart_target(), true);
}

fn retry_matrix(target: StagingTarget, tls: bool) {
    for (stage, point, occurrence) in [
        ("installation", "before", 1),
        ("installation", "after", 1),
        ("marker", "before", 1),
        ("marker", "after", 1),
        ("application", "after", 1),
        ("application", "after", 2),
        ("application", "after", 5),
        ("release", "before", 1),
        ("release", "after", 1),
        ("retirement", "before", 1),
        ("retirement", "after", 1),
        ("confirmation", "before", 1),
    ] {
        if stage == "release" && target == StagingTarget::StreamPut {
            continue;
        }
        let (after, _, expected) = introduction_prepared!(
            inputs(target.clone(), tls),
            |i, primary, route, session, owner, replicas, before, held, proof| {
                let id = owner.id();
                let bounds = owner.test_bounds();
                let mut seen = 0;
                let mut events = Vec::new();
                let failed = owner
                    .test_finish_remote(&replicas, |s, p| {
                        events.push((s, p));
                        if (s, p) == (stage, point) {
                            seen += 1;
                            if seen == occurrence {
                                return Err(injected());
                            }
                        }
                        Ok(())
                    })
                    .err()
                    .expect("injected finish failure");
                assert_eq!(seen, occurrence);
                assert_eq!(failed.id(), id);
                assert_eq!(failed.test_bounds(), bounds);
                let diagnostic = if matches!(stage, "marker" | "application") {
                    "publication"
                } else if stage == "release" {
                    "creation release"
                } else {
                    stage
                };
                assert!(
                    failed
                        .error()
                        .to_string()
                        .starts_with(&format!("remote stream introduction {diagnostic}:")),
                    "{}",
                    failed.error()
                );
                let window = failed
                    .test_retry(|s, p| {
                        events.push((s, p));
                        Ok(())
                    })
                    .unwrap_or_else(|e| panic!("{stage}/{point}/{occurrence}: {}", e.error()));
                assert_eq!(window.id(), id);
                assert_eq!(
                    window.observation().prefix.applied_log_index,
                    id.log_index().get()
                );
                assert_eq!(window.observation().witness, Some(NodeId::new(0)));
                for (s, count) in [
                    ("installation", 1),
                    ("marker", 1),
                    ("application", 5),
                    ("retirement", 1),
                    ("release", usize::from(i.upload.is_some())),
                ] {
                    assert_eq!(
                        events.iter().filter(|e| **e == (s, "after")).count(),
                        count,
                        "{stage}/{point}: repeated {s}"
                    );
                }
                assert_eq!(slot_count(&i), 0);
                assert_retained(&i, &proof);
                assert_eq!(
                    reservations(&i),
                    if i.upload.is_some() {
                        before.clone()
                    } else {
                        held.clone()
                    }
                );
                let state = i.f.observe();
                drop(window);
                assert_eq!(i.f.observe(), state);
            }
        );
        assert_eq!(after, expected, "scope changed accepted custody");
    }
}

#[test]
fn staging_stream_introduction_remote_finish_rejects_incomplete_or_crossed_cohort_before_installation(
) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for case in ["missing", "duplicate", "primary"] {
            let (after, before, _) = introduction_prepared!(
                inputs(target.clone(), false),
                |i, primary, route, session, owner, replicas, before, held, proof| {
                    let peers = match case {
                        "missing" => vec![],
                        "duplicate" => vec![replicas[0], replicas[0]],
                        _ => vec![primary.client.as_ref()],
                    };
                    let state = i.f.observe();
                    let failed = owner
                        .test_finish_remote(&peers, |_, _| panic!("preflight must precede effects"))
                        .err()
                        .expect("bad cohort");
                    assert!(failed
                        .error()
                        .to_string()
                        .contains("exactly its remote replica clients"));
                    let failed = failed
                        .retry_remote()
                        .err()
                        .expect("retry cannot substitute peers");
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(slot_count(&i), 0);
                    drop(failed);
                    assert_eq!(reservations(&i), held);
                    let _ = proof;
                }
            );
            assert_eq!(
                after, before,
                "unaccepted request must release creation proof"
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_finish_expiry_keeps_phase_and_original_cutoff() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for stage in [
            "installation",
            "marker",
            "release",
            "retirement",
            "confirmation",
        ] {
            if stage == "release" && target == StagingTarget::StreamPut {
                continue;
            }
            let (after, before, expected) = introduction_prepared!(
                inputs(target.clone(), false),
                |i, primary, route, session, owner, replicas, before, held, proof| {
                    let id = owner.id();
                    let bounds = owner.test_bounds();
                    let failed = owner
                        .test_finish_remote(&replicas, |s, p| {
                            if (s, p) == (stage, "before") {
                                Err(injected())
                            } else {
                                Ok(())
                            }
                        })
                        .err()
                        .expect("phase pause");
                    let state = i.f.observe();
                    let proofs = reservations(&i);
                    let clock = crate::clock::test_time_override_guard(bounds.1);
                    let failed = failed
                        .retry_remote()
                        .err()
                        .expect("expired original authority");
                    assert_eq!(failed.id(), id);
                    assert_eq!(failed.test_bounds(), bounds);
                    let diagnostic = if stage == "marker" {
                        "publication"
                    } else if stage == "release" {
                        "creation release"
                    } else {
                        stage
                    };
                    assert!(
                        failed
                            .error()
                            .to_string()
                            .starts_with(&format!("remote stream introduction {diagnostic}:")),
                        "{}",
                        failed.error()
                    );
                    drop(failed);
                    drop(clock);
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(reservations(&i), proofs);
                    let _ = (&primary, &route, &session, &held, &proof);
                }
            );
            assert_eq!(
                after,
                if stage == "installation" {
                    before
                } else {
                    expected
                }
            );
        }
    }
}

fn reply_matrix(target: StagingTarget, tls: bool) {
    for lost in [false, true] {
        for kind in [
            INSTALL,
            Kind::MetadataCommandPublicationStart,
            Kind::MetadataCommandApplyAndRecord,
            RETIRE,
        ] {
            let (after, _, expected) = introduction_prepared!(
                inputs(target.clone(), tls),
                |i, primary, route, session, owner, replicas, before, held, proof| {
                    let id = owner.id();
                    let bounds = owner.test_bounds();
                    let count = fail_reply(primary, kind, lost);
                    let failed = owner.finish_remote(&replicas).err().unwrap_or_else(|| {
                        panic!("expected reply fault for {kind:?}, lost={lost}")
                    });
                    assert_eq!(failed.id(), id);
                    assert_eq!(failed.test_bounds(), bounds);
                    assert_eq!(count.load(Ordering::SeqCst), 1);
                    let state = i.f.observe();
                    let proofs = reservations(&i);
                    assert_eq!(
                        proofs,
                        if kind == RETIRE && i.upload.is_some() {
                            before.clone()
                        } else {
                            held.clone()
                        }
                    );
                    // Lost responses close the original connection. Retry
                    // cannot reconnect. A malformed reusable reply instead
                    // converges the exact accepted command on that section.
                    if lost {
                        let failed = failed
                            .retry_remote()
                            .err()
                            .expect("closed original session");
                        assert_eq!(failed.id(), id);
                        assert_eq!(failed.test_bounds(), bounds);
                        drop(failed);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                    } else {
                        let window = failed
                            .retry_remote()
                            .unwrap_or_else(|e| panic!("{kind:?} exact retry: {}", e.error()));
                        assert_eq!(window.id(), id);
                        assert_eq!(
                            count.load(Ordering::SeqCst),
                            2,
                            "only the uncertain phase is resent"
                        );
                        assert_eq!(slot_count(&i), 0);
                        assert_retained(&i, &proof);
                        assert_eq!(
                            reservations(&i),
                            if i.upload.is_some() {
                                before.clone()
                            } else {
                                held.clone()
                            }
                        );
                        let state = i.f.observe();
                        drop(window);
                        assert_eq!(i.f.observe(), state);
                    }
                    let _ = (&route, &session, &proof);
                }
            );
            assert_eq!(
                after, expected,
                "uncertain/accepted proof lost on scope exit"
            );
        }
    }
}

#[test]
fn staging_stream_introduction_remote_finish_replies_put_unix() {
    reply_matrix(StagingTarget::StreamPut, false);
}

#[test]
fn staging_stream_introduction_remote_finish_replies_put_tls() {
    reply_matrix(StagingTarget::StreamPut, true);
}

#[test]
fn staging_stream_introduction_remote_finish_replies_part_unix() {
    reply_matrix(multipart_target(), false);
}

#[test]
fn staging_stream_introduction_remote_finish_replies_part_tls() {
    reply_matrix(multipart_target(), true);
}

#[test]
fn staging_stream_introduction_remote_finish_lost_release_blocks_retirement_until_confirmed() {
    use crate::node_runtime::pg_store::CompleteTerminalHandoff;
    for tls in [false, true] {
        let (after, before, _) = introduction_prepared!(
            inputs(multipart_target(), tls),
            |i, primary, route, session, owner, replicas, before, held, proof| {
                let id = owner.id();
                let bounds = owner.test_bounds();
                let failed =
                    CompleteTerminalHandoff::test_with_lost_reservation_release_reply(|| {
                        owner.finish_remote(&replicas)
                    })
                    .err()
                    .expect("release confirmation lost after effect");
                assert!(failed
                    .error()
                    .to_string()
                    .starts_with("remote stream introduction creation release:"));
                assert_eq!(failed.id(), id);
                assert_eq!(failed.test_bounds(), bounds);
                assert_eq!(reservations(&i), before, "release actually occurred");
                assert_eq!(
                    slot_count(&i),
                    1,
                    "unconfirmed release must block retirement"
                );
                assert_retained(&i, &proof);
                let window = failed
                    .retry_remote()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(window.id(), id);
                assert_eq!(slot_count(&i), 0);
                assert_eq!(reservations(&i), before);
                drop(window);
                let _ = (&primary, &route, &session, &held);
            }
        );
        assert_eq!(
            after, before,
            "independent finalization proof survives scope exit"
        );
    }
}

#[test]
fn staging_stream_introduction_remote_finish_unwind_preserves_accepted_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for stage in ["installation", "marker", "application"] {
            let (after, before, expected) = introduction_prepared!(
                inputs(target.clone(), false),
                |i, primary, route, session, owner, replicas, before, held, proof| {
                    let mut reached = false;
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        let _ = owner.test_finish_remote(&replicas, |s, p| {
                            if (s, p)
                                == (
                                    stage,
                                    if stage == "installation" {
                                        "before"
                                    } else {
                                        "after"
                                    },
                                )
                            {
                                reached = true;
                                panic!("remote introduction unwind");
                            }
                            Ok(())
                        });
                    }));
                    assert!(reached && result.is_err());
                    assert_eq!(reservations(&i), held, "Drop must not clean accepted state");
                    assert_eq!(slot_count(&i), u64::from(stage != "installation"));
                    let _ = (&primary, &route, &session, &proof);
                }
            );
            assert_eq!(
                after,
                if stage == "installation" {
                    before
                } else {
                    expected
                }
            );
        }
    }
}
