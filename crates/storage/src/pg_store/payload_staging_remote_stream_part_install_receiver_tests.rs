// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Authenticated receiver/SQL evidence, not sender custody or payload readback.
use super::*;
use crate::storage_rpc::complete_stream_part_install as install;

fn prepared(
    f: &Mixed,
    session: &UnixStorageNodeMetadataCommandSession,
    original: &wire::EncodedRequest,
) -> Vec<u8> {
    let preparation = prepare::encode_request(&request(f, session, original).0).unwrap();
    let response = session
        .test_stream_part_prepare_request(preparation.bytes().to_vec())
        .unwrap()
        .unwrap();
    install::encode_request(install::Request {
        preparation: preparation.bytes(),
        command: preparation.decode_response(&response).unwrap(),
    })
    .unwrap()
}

fn crossed(request: &[u8], field: &str) -> Vec<u8> {
    let original = install::decode_request(request).unwrap();
    let context = ContextualCommand::decode_command(
        original.command.command,
        original.command.checksum,
        &topology(),
    )
    .unwrap()
    .test_cross_stream_part_terminal(field);
    let encoded = context.encode_command().unwrap();
    install::encode_request(install::Request {
        preparation: original.preparation,
        command: rpc::complete_applied::BorrowedRequest {
            checksum: encoded.checksum_crc64(),
            command: encoded.bytes(),
            ..original.command
        },
    })
    .unwrap()
}

#[test]
fn staging_remote_stream_part_install_receiver_preserves_displaced_part_custody() {
    for tls in [false, true] {
        let (setup, _, prior, manifest) =
            super::super::super::super::stream_part_terminal::replacement_setup_for(false);
        let (_dir, f, proof) =
            allocation_remote::from_setup(setup, multipart_target(), true, [(4, tls), (0, !tls)]);
        with_fixture_request(&f, proof.as_ref(), false, |f, session, original| {
            let bytes = prepared(f, session, original);
            let request = install::decode_request(&bytes).unwrap();
            let context = ContextualCommand::decode_command(
                request.command.command,
                request.command.checksum,
                &topology(),
            )
            .unwrap();
            let command = context.test_remote_stream_part_terminal();
            assert_eq!(command.existing_part, Some(prior));
            assert_eq!(command.displaced_segments, vec![manifest]);
            let before = f.observe();
            let shadows = f.shadows();
            let reply = session
                .test_stream_part_install_request(bytes.clone())
                .unwrap()
                .unwrap();
            install::require_confirmation(&bytes, &reply).unwrap();
            let after = f.observe();
            assert_eq!(after[..4], before[..4]);
            assert_ne!(after[4], before[4]);
            assert_eq!(
                f.shadows(),
                shadows,
                "installation cannot transfer selected/displaced owners"
            );
            let reply = session
                .test_stream_part_install_request(bytes.clone())
                .unwrap()
                .unwrap();
            install::require_confirmation(&bytes, &reply).unwrap();
            assert_eq!(f.observe(), after);
            require_finished(f);
        });
    }
}

#[test]
fn staging_remote_stream_part_install_receiver_exact_retry_and_damaged_indexes_unix_tls() {
    for tls in [false, true] {
        for appended in [false, true] {
            for damage in ["staging", "routes", "scope-null", "scope-crossed"] {
                with_request(tls, appended, false, |f, session, original| {
                    let request = prepared(f, session, original);
                    let before = f.observe();
                    let shadows = f.shadows();
                    f.remote(NodeId::new(4))
                        .unwrap()
                        .server
                        .test_stream_part_install_admission(&request);
                    assert_eq!(f.observe(), before);
                    let reply = session
                        .test_stream_part_install_request(request.clone())
                        .unwrap()
                        .unwrap();
                    install::require_confirmation(&request, &reply).unwrap();
                    let installed = f.observe();
                    assert_ne!(installed[4], before[4]);
                    assert_eq!(installed[..4], before[..4]);
                    assert_eq!(f.shadows(), shadows);
                    let node = f.node(NodeId::new(4));
                    {
                        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
                        let pending = pg
                            .inspect_complete_pending_command(4, &topology())
                            .unwrap()
                            .unwrap();
                        assert_eq!(
                            pending.id.log_index().get(),
                            f.context.id().log_index().get() + 1
                        );
                        assert!(!pending.publication_started);
                    }
                    let reply = session
                        .test_stream_part_install_request(request.clone())
                        .unwrap()
                        .unwrap();
                    install::require_confirmation(&request, &reply).unwrap();
                    assert_eq!(f.observe(), installed);
                    node.get_pg(f.context.id().pg_id().get())
                        .unwrap()
                        .conn
                        .execute_batch(match damage {
                            "staging" => "DELETE FROM metadata_command_pending_staging_protection",
                            "routes" => "DELETE FROM metadata_command_pending_route_dependencies",
                            "scope-null" => {
                                "UPDATE metadata_command_pending_slot SET scope_bucket = NULL"
                            }
                            "scope-crossed" => {
                                "UPDATE metadata_command_pending_slot SET scope_bucket = 'crossed'"
                            }
                            _ => unreachable!(),
                        })
                        .unwrap();
                    let damaged = f.observe();
                    assert!(
                        session
                            .test_stream_part_install_request(request)
                            .unwrap()
                            .is_err(),
                        "{damage}"
                    );
                    assert_eq!(f.observe(), damaged);
                    require_finished(f);
                });
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_install_receiver_rejects_resealed_commands() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let request = prepared(f, session, original);
            let before = f.observe();
            for field in [
                "timestamp",
                "index",
                "generation",
                "key",
                "etag",
                "upload",
                "segment",
                "proof",
                "part",
            ] {
                let error = session
                    .test_stream_part_install_request(crossed(&request, field))
                    .unwrap()
                    .unwrap_err();
                assert!(
                    error.message.contains("receiver-minted preparation"),
                    "{field}: {error:?}"
                );
                assert_eq!(f.observe(), before, "{field}");
            }
            let reply = session
                .test_stream_part_install_request(request.clone())
                .unwrap()
                .unwrap();
            install::require_confirmation(&request, &reply).unwrap();
            let installed = f.observe();
            assert!(session
                .test_stream_part_install_request(crossed(&request, "timestamp"))
                .unwrap()
                .is_err());
            assert_eq!(f.observe(), installed);
        });
    }
}

#[test]
fn staging_remote_stream_part_install_receiver_fresh_install_requires_original_section() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let request = prepared(f, session, original);
            session.test_close_primary_section();
            let reopened = f
                .remote(NodeId::new(4))
                .unwrap()
                .client
                .open_metadata_command_critical_section_until(f.context.id().pg_id(), deadline())
                .unwrap();
            let before = f.observe();
            let error = reopened
                .test_stream_part_install_request(request)
                .unwrap()
                .unwrap_err();
            assert!(
                error.message.contains("receiver-minted preparation"),
                "{error:?}"
            );
            assert_eq!(f.observe(), before);
            require_finished(f);
        });
    }
}

#[test]
fn staging_remote_stream_part_install_receiver_reloads_durable_facts_on_fresh_and_exact_retry() {
    for tls in [false, true] {
        for installed in [false, true] {
            for change in [
                "reservation",
                "window",
                "cursor",
                "cleanup",
                "segment",
                "upload",
                "issuer",
            ] {
                with_request(tls, true, false, |f, session, original| {
                    let changed = Arc::new(std::sync::Mutex::new(None));
                    let observed = Arc::clone(&changed);
                    let armed = std::sync::atomic::AtomicBool::new(false);
                    f.remote(NodeId::new(4)).unwrap().server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                        let boundary = if installed { Kind::StagingStreamPartInstall } else { Kind::StagingStreamPartPrepare };
                        if kind != boundary || armed.swap(true, std::sync::atomic::Ordering::SeqCst) { return; }
                        let observed = Arc::clone(&observed);
                        crate::node_runtime::pg_store::RemoteStreamPartPreparationQuery::test_after_install_preflight(move |pg| {
                            assert!(pg.conn.is_autocommit(), "after prefix snapshot, before install transaction");
                            if change == "issuer" {
                                pg.begin_allocation_lifetime_replacement().unwrap().complete().unwrap();
                            } else {
                                pg.conn.execute_batch(match change {
                                    "reservation" => "DELETE FROM object_generation_reservations",
                                    "window" => "UPDATE payload_staging_windows SET logical_bound = logical_bound - 1",
                                    "cursor" => "UPDATE stream_uploads SET next_segment_vid = next_segment_vid + 1",
                                    "cleanup" => "UPDATE stream_uploads SET cleanup_after = cleanup_after + 1",
                                    "segment" => "UPDATE stream_upload_segments SET payload_crc64 = payload_crc64 + 1",
                                    "upload" => "UPDATE multipart_uploads SET state = 2",
                                    _ => unreachable!(),
                                }).unwrap();
                            }
                            *observed.lock().unwrap() = Some((complete_node_startup::snapshot(pg), pg.conn.total_changes()));
                        });
                    }));
                    let request = prepared(f, session, original);
                    if installed {
                        session
                            .test_stream_part_install_request(request.clone())
                            .unwrap()
                            .unwrap();
                    }
                    let before = f.observe();
                    let error = session
                        .test_stream_part_install_request(request)
                        .unwrap()
                        .unwrap_err();
                    assert!(
                        error
                            .message
                            .contains("remote stream UploadPart installation"),
                        "{change}: {error:?}"
                    );
                    let after = f.observe();
                    assert_eq!(after[..4], before[..4]);
                    assert_eq!(
                        &after[4],
                        changed
                            .lock()
                            .unwrap()
                            .as_ref()
                            .expect("preflight hook must fire")
                    );
                    require_finished(f);
                });
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_install_receiver_fences_client_and_server_at_sql_effect() {
    for tls in [false, true] {
        for server_first in [false, true] {
            with_request(tls, true, server_first, |f, session, original| {
                let mut query = wire::decode_request(original.bytes()).unwrap();
                query.window.route.deadline.portable_wall_valid_until_ms =
                    crate::clock::current_time_millis() + 20_000;
                let original = wire::encode_request(&query).unwrap();
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingStreamPartPrepare {
                            StorageNodeServer::test_expire_stream_part_at_install(server_first);
                        }
                    }));
                let request = prepared(f, session, &original);
                let before = f.observe();
                let error = session
                    .test_stream_part_install_request(request)
                    .unwrap()
                    .unwrap_err();
                assert!(
                    error.message.contains("expired") || error.message.contains("cutoff"),
                    "{error:?}"
                );
                assert_eq!(
                    f.observe(),
                    before,
                    "no slot, indexes, log or counter mutation"
                );
                require_finished(f);
            });
        }
    }
}

#[test]
fn staging_remote_stream_part_install_receiver_failed_commit_preserves_owner_and_can_retry() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let request = prepared(f, session, original);
            let node = f.node(NodeId::new(4));
            node.get_pg(f.context.id().pg_id().get()).unwrap().conn.execute_batch(
                "CREATE TEMP TABLE fail_commit (id INTEGER PRIMARY KEY, parent INTEGER REFERENCES fail_commit(id) DEFERRABLE INITIALLY DEFERRED); \
                 CREATE TEMP TRIGGER fail_commit_after_index AFTER INSERT ON metadata_command_pending_staging_protection \
                 BEGIN INSERT INTO fail_commit VALUES (1, 2); END;",
            ).unwrap();
            let before = f.observe();
            let error = session
                .test_stream_part_install_request(request.clone())
                .unwrap()
                .unwrap_err();
            assert!(
                error.message.contains("FOREIGN KEY constraint failed"),
                "{error:?}"
            );
            let after = f.observe();
            assert_eq!(after[..4], before[..4]);
            assert_eq!(
                after[4].0, before[4].0,
                "failed commit keeps owner/session/reservation and no slot/index effects"
            );
            assert!(
                after[4].1 > before[4].1,
                "failure must reach transaction writes before rollback"
            );
            require_finished(f);
            node.get_pg(f.context.id().pg_id().get())
                .unwrap()
                .conn
                .execute_batch("DROP TRIGGER fail_commit_after_index; DROP TABLE fail_commit;")
                .unwrap();
            let reply = session
                .test_stream_part_install_request(request.clone())
                .unwrap()
                .unwrap();
            install::require_confirmation(&request, &reply).unwrap();
        });
    }
}

#[test]
fn staging_remote_stream_part_install_receiver_lost_success_retains_exact_pending_custody() {
    for tls in [false, true] {
        with_request(tls, true, false, |f, session, original| {
            let request = prepared(f, session, original);
            let primary = f.remote(NodeId::new(4)).unwrap();
            primary
                .server
                .set_response_frame_test_hook(Arc::new(|kind, _| {
                    if kind == Kind::StagingStreamPartInstall {
                        StorageNodeServer::test_lose_stream_part_snapshot_reply();
                    }
                }));
            assert!(session
                .test_stream_part_install_request(request.clone())
                .is_err());
            let after = f.observe();
            assert!(f
                .node(NodeId::new(4))
                .get_pg(f.context.id().pg_id().get())
                .unwrap()
                .inspect_complete_pending_command(4, &topology())
                .unwrap()
                .is_some());
            primary
                .server
                .set_response_frame_test_hook(Arc::new(|_, _| {}));
            // Receiver-only inspection of an exact retry. The owning sender is
            // not thereby authorized to reconnect, clean up or forget custody.
            let retry = primary
                .client
                .open_metadata_command_critical_section_until(f.context.id().pg_id(), deadline())
                .unwrap();
            assert!(retry
                .test_stream_part_install_request(crossed(&request, "timestamp"))
                .unwrap()
                .is_err());
            assert_eq!(f.observe(), after);
            let reply = retry
                .test_stream_part_install_request(request.clone())
                .unwrap()
                .unwrap();
            install::require_confirmation(&request, &reply).unwrap();
            assert_eq!(f.observe(), after);
        });
    }
}
