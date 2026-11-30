// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Combined read/preparation on real authenticated sockets. Metadata-only
//! specimens: the callback and custody boundaries, not shard encryption.
use super::*;
use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot as Snapshot;
use std::cell::Cell;
const DECISION: Kind = Kind::StagingStreamIntroductionDecision;

fn put_current(i: &RemoteInputs, marker: bool) -> crate::StoredObject {
    with_pg(i, |pg| {
        if marker {
            pg.put_object_meta(&crate::PutObjectReq::DeleteMarker(
                crate::PutDeleteMarkerReq {
                    bucket: i.request.bucket.clone(),
                    key: i.request.key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("decision-owner"),
                },
            ))
            .unwrap();
        } else {
            pg.put_object_with_segments(
                &crate::PutLiveObjectReq {
                    bucket: i.request.bucket.clone(),
                    key: i.request.key.clone(),
                    version_id: crate::VersionId::Null,
                    owner: crate::OwnerIdentity::from_principal("decision-owner"),
                    acl_grants: crate::AclGrants::default(),
                    public_read: false,
                    generation_id: crate::GenerationId::MIN,
                    size: 0,
                    etag: crate::ObjectEtag::single_part(42),
                    ec: fresh_capture::template(StagingTarget::StreamPut).windows[0]
                        .geometry
                        .ec,
                    layout: crate::ObjectLayout::Standard,
                    tags: None,
                    metadata_blob: None,
                    system_metadata_blob: None,
                    object_lock: crate::ObjectLockState::default(),
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                &[],
            )
            .unwrap();
        }
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(4)),
            &topology(),
        )
        .unwrap();
        pg.get_object_meta(&i.request.bucket, &i.request.key)
            .unwrap()
    })
}

#[test]
fn staging_stream_introduction_remote_decision_validates_cold_prefix_without_repair() {
    for tls in [false, true] {
        for corrupt in [false, true] {
            let i = fixture(StagingTarget::StreamPut, tls);
            let current = put_current(&i, false);
            seed(&i);
            let id = i.f.context.id();
            with_pg(&i, |pg| {
                if corrupt {
                    assert_eq!(pg.conn.execute(
                        "UPDATE objects SET last_modified = last_modified + 1 WHERE bucket = ?1 AND key = ?2",
                        rusqlite::params![i.request.bucket, i.request.key],
                    ).unwrap(), 1);
                }
                pg.complete_prefix_validation.invalidate();
                assert!(matches!(
                    pg.inspect_complete_settled_prefix(4, id.cluster_epoch(), &topology()),
                    Err(crate::node_runtime::pg_store::CompleteSettledPrefixError::ValidationRequired)
                ));
            });
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let receiver_error = Arc::new(std::sync::Mutex::new(None));
            let recorded = Arc::clone(&receiver_error);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == DECISION {
                        *recorded.lock().unwrap() =
                            rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .err();
                    }
                }));
            let _running = serve(primary);
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                let before = i.f.observe();
                let held = reservations(&i);
                let mut decisions = 0;
                let result = route.prepare_request_stream_introduction_remote_if(scope, &primary.client, &session, None, deadline(), |snapshot| {
                    decisions += 1;
                    assert!(matches!(snapshot, Snapshot::PutObject { current: Some(actual) } if actual == &current));
                    Err::<(), _>("decline cold-prefix decision")
                });
                if corrupt {
                    assert!(result.is_err());
                    let error = receiver_error.lock().unwrap().take().expect("receiver must reject the corrupt prefix");
                    assert!(error.message.contains("metadata state digest mismatch"), "{error:?}");
                    assert_eq!(decisions, 0);
                } else {
                    assert!(matches!(result.unwrap(), Err("decline cold-prefix decision")));
                    assert_eq!(decisions, 1);
                }
                assert!(i.f.observe() == before);
                assert_eq!(reservations(&i), held);
                Ok(())
            }).unwrap().unwrap();
        }
    }
}

#[test]
fn staging_stream_introduction_remote_decision_returns_exact_facts_and_closes_rejected_session() {
    for tls in [false, true] {
        for case in ["absent", "live", "marker", "part"] {
            let i = fixture(
                if case == "part" {
                    multipart_target()
                } else {
                    StagingTarget::StreamPut
                },
                tls,
            );
            let current = match case {
                "live" => Some(put_current(&i, false)),
                "marker" => Some(put_current(&i, true)),
                _ => None,
            };
            seed(&i);
            let before = reservations(&i);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let _running = serve(primary);
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission
                    .complete_fanout_route(
                        i.f.context.id().pg_id(),
                        i.f.context.id().cluster_epoch(),
                    )
                    .unwrap();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let state = i.f.observe();
                let calls = Cell::new(0);
                let rejected = route
                    .prepare_request_stream_introduction_remote_if(
                        scope,
                        &primary.client,
                        &session,
                        None,
                        deadline(),
                        |snapshot| {
                            calls.set(calls.get() + 1);
                            with_pg(&i, |pg| assert!(pg.conn.is_autocommit()));
                            match snapshot {
                                Snapshot::PutObject { current: actual } => {
                                    assert_eq!(actual, current.as_ref())
                                }
                                Snapshot::UploadPart {
                                    upload,
                                    part_number,
                                } => {
                                    assert_eq!(Some(upload), i.upload.as_ref());
                                    let crate::StreamUploadTarget::UploadPart {
                                        part_number: expected,
                                        ..
                                    } = i.request.target
                                    else {
                                        panic!("part target")
                                    };
                                    assert_eq!(part_number, expected);
                                }
                            }
                            Err::<(), _>("logical rejection")
                        },
                    )
                    .unwrap();
                assert!(matches!(rejected, Err("logical rejection")));
                assert_eq!(calls.get(), 1);
                assert!(
                    session
                        .borrow_complete_primary(
                            &primary.client,
                            route.pg_id(),
                            route.epoch(),
                            deadline()
                        )
                        .is_err(),
                    "rejection retained a reusable parked session"
                );
                assert_eq!(i.f.observe(), state);
                // No accepted custody exists: a new attempt can use the same
                // request scope, but cannot reuse the poisoned connection.
                let retry = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let (owner, value) = route
                    .prepare_request_stream_introduction_remote_if(
                        scope,
                        &primary.client,
                        &retry,
                        None,
                        deadline(),
                        |_| Ok::<_, &str>(17),
                    )
                    .unwrap()
                    .unwrap();
                assert_eq!(value, 17);
                assert_eq!(owner.installation(), Installed::NoAcceptanceObserved);
                drop(owner);
                assert_eq!(i.f.observe(), state);
                Ok(())
            })
            .unwrap()
            .unwrap();
            assert_eq!(reservations(&i), before);
        }
    }
}

#[test]
fn staging_stream_introduction_remote_decision_finish_retries_without_another_decision() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            let i = fixture_with_remotes(target.clone(), [(4, tls), (0, !tls)]);
            for peer in &i.f.remote {
                peer.server.test_install_window_receiver_peers(
                    i.f.remote.iter().map(|p| (p.node, p.client.test_execution_endpoint().clone())).collect(),
                    crate::node_runtime::pg_store::payload_staging::tests::complete_log_rpc::window_receiver_auth_for(i.f.context.id().cluster_epoch(), peer.node.as_u32()),
                );
            }
            seed(&i);
            let before = reservations(&i);
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            with_scope(&i, &admission, |scope| {
                let route = admission
                    .complete_fanout_route(
                        i.f.context.id().pg_id(),
                        i.f.context.id().cluster_epoch(),
                    )
                    .unwrap();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let calls = Cell::new(0);
                let (owner, value) = route
                    .prepare_request_stream_introduction_remote_if(
                        scope,
                        &primary.client,
                        &session,
                        None,
                        deadline(),
                        |_| {
                            calls.set(calls.get() + 1);
                            Ok::<_, &str>(23)
                        },
                    )
                    .unwrap()
                    .unwrap();
                assert_eq!(value, 23);
                let id = owner.id();
                let held = reservations(&i);
                let replicas = vec![i.f.remote(NodeId::new(0)).unwrap().client.as_ref()];
                let mut interrupted = false;
                let failed = owner
                    .test_finish_remote(&replicas, |stage, point| {
                        if stage == "application" && point == "after" && !interrupted {
                            interrupted = true;
                            return Err(StoreError::RouteCapabilitySubjectMismatch {
                                operation: "decision finish interruption",
                            });
                        }
                        Ok(())
                    })
                    .err()
                    .expect("uncertain application");
                assert!(interrupted);
                let window = failed
                    .retry_remote()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(window.id(), id);
                assert_eq!(
                    window.observation().prefix.applied_log_index,
                    id.log_index().get()
                );
                assert_eq!(calls.get(), 1);
                assert_eq!(
                    reservations(&i),
                    if i.upload.is_some() {
                        before.clone()
                    } else {
                        held
                    }
                );
                with_pg(&i, |pg| {
                    assert_eq!(
                        pg.conn
                            .query_row(
                                "SELECT COUNT(*) FROM metadata_command_pending_slot",
                                [],
                                |r| r.get::<_, u64>(0)
                            )
                            .unwrap(),
                        0
                    )
                });
                Ok(())
            })
            .unwrap()
            .unwrap();
        }
    }
}

#[test]
fn staging_stream_introduction_remote_decision_bad_or_lost_reply_never_claims_scope() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for field in ["lost", "outer", "facts", "command", "expired"] {
                let i = fixture(target.clone(), tls);
                seed(&i);
                let before = reservations(&i);
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&calls);
                primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind != DECISION { return; }
                    count.fetch_add(1, Ordering::SeqCst);
                    if field == "lost" {
                        crate::node_runtime::server::StorageNodeServer::test_lose_stream_introduction_reply();
                        return;
                    }
                    let mut bytes = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                    let snapshot_len = u32::from_le_bytes(bytes[38..42].try_into().unwrap()) as usize;
                    let inner = 42 + snapshot_len + 4;
                    match field {
                        "outer" => bytes[6] ^= 1,
                        "facts" => bytes[42] = 0, // forbidden unchecked facts
                        "command" => *bytes.last_mut().unwrap() ^= 1,
                        "expired" => bytes[inner + 70..inner + 78].copy_from_slice(&1u64.to_le_bytes()),
                        _ => unreachable!(),
                    }
                    frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                }));
                let _running = serve(primary);
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let route = admission
                        .complete_fanout_route(
                            i.f.context.id().pg_id(),
                            i.f.context.id().cluster_epoch(),
                        )
                        .unwrap();
                    let session = primary
                        .client
                        .open_complete_fanout_primary(&route, deadline())
                        .unwrap();
                    let state = i.f.observe();
                    for _ in 0..2 {
                        assert!(route
                            .prepare_request_stream_introduction_remote_if(
                                scope,
                                &primary.client,
                                &session,
                                None,
                                deadline(),
                                |_| -> Result<(), &str> {
                                    panic!("invalid reply reached decision")
                                }
                            )
                            .is_err());
                    }
                    assert_eq!(
                        calls.load(Ordering::SeqCst),
                        1,
                        "{field}: reusable failed preparation"
                    );
                    assert_eq!(i.f.observe(), state);
                    Ok(())
                })
                .unwrap()
                .unwrap();
                assert_eq!(reservations(&i), before);
            }
        }
    }
}

#[test]
fn staging_stream_introduction_remote_decision_expiry_or_unwind_closes_session_before_claim() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for unwind in [false, true] {
                let i = fixture(target.clone(), tls);
                seed(&i);
                let before = reservations(&i);
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let _running = serve(primary);
                let admission = i.f.handle.admit_current_route().unwrap();
                with_scope(&i, &admission, |scope| {
                    let route = admission
                        .complete_fanout_route(
                            i.f.context.id().pg_id(),
                            i.f.context.id().cluster_epoch(),
                        )
                        .unwrap();
                    let session = primary
                        .client
                        .open_complete_fanout_primary(&route, deadline())
                        .unwrap();
                    let state = i.f.observe();
                    let calls = Cell::new(0);
                    let mut clock = None;
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        route
                            .prepare_request_stream_introduction_remote_if(
                                scope,
                                &primary.client,
                                &session,
                                None,
                                deadline(),
                                |_| {
                                    calls.set(calls.get() + 1);
                                    if unwind {
                                        panic!("decision unwind");
                                    }
                                    clock = Some(crate::clock::test_time_override_guard(u64::MAX));
                                    Ok::<_, &str>(())
                                },
                            )
                            .map(|_| ())
                    }));
                    if unwind {
                        assert!(result.is_err());
                    } else {
                        assert!(result.unwrap().is_err());
                    }
                    drop(clock);
                    assert_eq!(calls.get(), 1);
                    assert!(session
                        .borrow_complete_primary(
                            &primary.client,
                            route.pg_id(),
                            route.epoch(),
                            deadline()
                        )
                        .is_err());
                    assert_eq!(i.f.observe(), state);
                    Ok(())
                })
                .unwrap()
                .unwrap();
                assert_eq!(reservations(&i), before);
            }
        }
    }
}
