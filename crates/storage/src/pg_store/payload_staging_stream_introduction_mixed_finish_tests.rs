// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Embedded primary with exact remote replicas, through confirmation and first
//! allocation. Metadata-only fixtures: these tests do not write shard payloads.
use super::*;
use crate::node_client::CreateStreamUploadPrecondition;

#[path = "payload_staging_stream_introduction_mixed_contender_tests.rs"]
mod contender;

macro_rules! prepared {
    ($target:expr, $tls:expr, $first:expr, |$i:ident, $section:ident, $owner:ident, $replicas:ident, $before:ident, $held:ident, $proof:ident| $body:block) => {{
        let $i = fixture_with_remotes($target, [($first, $tls), ($first + 1, !$tls)]);
        seed(&$i);
        let $before = reservations(&$i);
        let _running: Vec<_> = $i.f.remote.iter().map(serve).collect();
        let admission = $i.f.handle.admit_current_route().unwrap();
        let expected = with_scope(&$i, &admission, |scope| {
            let $held = reservations(&$i);
            let $proof = BucketWriteReservationProof::from($held.iter().find(|r| !$before.contains(r)).unwrap());
            let id = $i.f.context.id();
            let route = admission.embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch()).unwrap();
            let $section = route.lock_until(deadline()).unwrap();
            let precondition = match &$i.upload {
                Some(upload) => CreateStreamUploadPrecondition::UploadPart { expected_upload: upload },
                None => CreateStreamUploadPrecondition::PutObject { expected_current: None },
            };
            let $owner = $section.prepare_request_stream_introduction(scope, &precondition, Some(50_000)).unwrap();
            // Caller order must not choose the witness or publication order.
            let $replicas: Vec<_> = $i.f.remote.iter().rev().map(|p| p.client.as_ref()).collect();
            $body
            Ok(reservations(&$i))
        }).unwrap().unwrap();
        (reservations(&$i), $before, expected)
    }};
}

fn index(i: &RemoteInputs, member: u32) -> u64 {
    i.f.node(NodeId::new(member))
        .get_pg(i.f.context.id().pg_id().get())
        .unwrap()
        .metadata_command_replica_state()
        .unwrap()
        .applied_log_index
}

fn fault_apply(peer: &fanout_mixed::Remote, lost: bool) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let hit = Arc::clone(&count);
    peer.server
        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
            if kind != Kind::MetadataCommandApplyAndRecord
                || hit.fetch_add(1, Ordering::SeqCst) != 0
            {
                return;
            }
            if lost {
                crate::node_runtime::server::StorageNodeServer::test_lose_application_reply();
            } else {
                frame.payload = rpc::encode_storage_rpc_success_response(
                    b"bad mixed introduction confirmation",
                );
                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                    .unwrap();
            }
        }));
    count
}

#[test]
fn staging_stream_introduction_mixed_finish_orders_cohort_and_allocates_on_original_section() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                let (after, _, expected) = prepared!(
                    target.clone(),
                    tls,
                    first,
                    |i, section, introduced, replicas, before, held, proof| {
                        let id = introduced.id();
                        let shadows = i.f.shadows();
                        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
                        for peer in &i.f.remote {
                            let calls = Arc::clone(&observed);
                            let node = peer.node;
                            let primary = i.f.node(NodeId::new(4));
                            peer.server
                                .set_response_frame_test_hook(Arc::new(move |kind, _| {
                                    if kind == Kind::MetadataCommandApplyAndRecord {
                                        let applied = primary
                                            .get_pg(id.pg_id().get())
                                            .unwrap()
                                            .metadata_command_replica_state()
                                            .unwrap()
                                            .applied_log_index;
                                        assert_eq!(
                                            applied,
                                            if node == NodeId::new(0) {
                                                id.log_index().get() - 1
                                            } else {
                                                id.log_index().get()
                                            }
                                        );
                                        calls.lock().unwrap().push(node);
                                    }
                                }));
                        }
                        let window = introduced
                            .finish_mixed(&replicas)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_eq!(window.id(), id);
                        assert_eq!(window.observation().witness, Some(NodeId::new(0)));
                        assert_eq!(
                            *observed.lock().unwrap(),
                            vec![NodeId::new(first), NodeId::new(first + 1)]
                        );
                        assert_eq!(slot_count(&i), 0);
                        assert_retained(&i, &proof);
                        assert_eq!(i.f.shadows(), shadows);
                        for member in 0..5 {
                            assert_eq!(index(&i, member), id.log_index().get());
                        }
                        assert_eq!(
                            reservations(&i),
                            if i.upload.is_some() {
                                before.clone()
                            } else {
                                held.clone()
                            }
                        );
                        let (request, expected) = window::allocation_inputs(&i);
                        let allocated = window
                            .allocate_stream(&request, &expected)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let state = i.f.observe();
                        drop(allocated);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(i.f.shadows(), shadows);
                        let _ = &section;
                    }
                );
                assert_eq!(after, expected, "scope changed accepted custody");
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finish_uncertain_replica_retries_exactly() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for first in [0, 2] {
                for lost in [false, true] {
                    let (after, _, expected) = prepared!(
                        target.clone(),
                        tls,
                        first,
                        |i, section, introduced, replicas, before, held, proof| {
                            let id = introduced.id();
                            let shadows = i.f.shadows();
                            let count = fault_apply(i.f.remote(NodeId::new(first)).unwrap(), lost);
                            let failed = introduced
                                .finish_mixed(&replicas)
                                .err()
                                .expect("uncertain remote apply");
                            assert_eq!(failed.id(), id);
                            assert!(failed
                                .error()
                                .to_string()
                                .starts_with("stream introduction publication:"));
                            assert_eq!(count.load(Ordering::SeqCst), 1);
                            assert_eq!(
                                index(&i, first),
                                id.log_index().get(),
                                "replica applied before response loss"
                            );
                            assert_eq!(
                                index(&i, 4),
                                if first == 0 {
                                    id.log_index().get() - 1
                                } else {
                                    id.log_index().get()
                                }
                            );
                            assert_eq!(
                                index(&i, first + 1),
                                id.log_index().get() - 1,
                                "no follower after uncertain predecessor"
                            );
                            assert_eq!(slot_count(&i), 1);
                            assert_eq!(reservations(&i), held);
                            let window = failed
                                .test_retry(|stage, _| {
                                    assert_ne!(stage, "marker", "confirmed marker resent");
                                    Ok(())
                                })
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            assert_eq!(window.id(), id);
                            assert_eq!(count.load(Ordering::SeqCst), 2);
                            assert_eq!(slot_count(&i), 0);
                            assert_retained(&i, &proof);
                            assert_eq!(i.f.shadows(), shadows);
                            assert_eq!(
                                reservations(&i),
                                if i.upload.is_some() {
                                    before.clone()
                                } else {
                                    held.clone()
                                }
                            );
                            drop(window);
                            let _ = &section;
                        }
                    );
                    assert_eq!(after, expected);
                }
            }
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finish_invalid_clients_never_install_or_use_shadows() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let foreign = fixture_with_remotes(target.clone(), [(0, false)]);
        for case in ["missing", "duplicate", "foreign"] {
            let (after, before, _) = prepared!(
                target.clone(),
                false,
                0,
                |i, section, introduced, replicas, before, held, proof| {
                    let state = i.f.observe();
                    let shadows = i.f.shadows();
                    let clients = match case {
                        "missing" => vec![replicas[0]],
                        "duplicate" => vec![replicas[0], replicas[0]],
                        _ => vec![
                            replicas[0],
                            foreign.f.remote(NodeId::new(0)).unwrap().client.as_ref(),
                        ],
                    };
                    let failed = introduced
                        .test_finish_mixed(&clients, |_, _| {
                            panic!("invalid preflight reached effects")
                        })
                        .err()
                        .expect("invalid connections");
                    let failed = failed
                        .retry()
                        .err()
                        .expect("retry cannot substitute clients");
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(i.f.shadows(), shadows);
                    assert_eq!(slot_count(&i), 0);
                    drop(failed);
                    assert_eq!(reservations(&i), held);
                    let _ = (&section, &proof);
                }
            );
            assert_eq!(after, before, "unaccepted request must release proof");
        }
    }
}

#[test]
fn staging_stream_introduction_mixed_finish_expiry_cannot_renew_uncertain_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for first in [0, 2] {
            let (after, _, expected) = prepared!(
                target.clone(),
                true,
                first,
                |i, section, introduced, replicas, before, held, proof| {
                    let count = fault_apply(i.f.remote(NodeId::new(first)).unwrap(), false);
                    let failed = introduced
                        .finish_mixed(&replicas)
                        .err()
                        .expect("uncertain reply");
                    let id = failed.id();
                    let bounds = failed.test_bounds();
                    let state = i.f.observe();
                    let shadows = i.f.shadows();
                    let clock = crate::clock::test_time_override_guard(bounds.1);
                    let failed = failed.retry().err().expect("expired original authority");
                    assert_eq!(failed.id(), id);
                    assert_eq!(failed.test_bounds(), bounds);
                    assert!(failed
                        .error()
                        .to_string()
                        .starts_with("stream introduction publication:"));
                    assert_eq!(count.load(Ordering::SeqCst), 1);
                    drop(failed);
                    drop(clock);
                    assert_eq!(i.f.observe(), state);
                    assert_eq!(i.f.shadows(), shadows);
                    assert_eq!(reservations(&i), held);
                    let _ = (&section, &proof);
                }
            );
            assert_eq!(after, expected, "uncertain proof cannot return to frontend");
        }
    }
}
