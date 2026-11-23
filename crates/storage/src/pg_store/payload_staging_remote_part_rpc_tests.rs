// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Authenticated receiver exchanges only. Raw test transport deliberately does
//! not stand in for the future owning/all-member preparation sender.
use super::*;
use crate::node_client::UnixStorageNodeMetadataCommandSession;
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{
    complete_abandoned_part_install as install, complete_abandoned_part_prepare as wire,
    complete_settled_prefix, StorageRpcMessageKind as Kind, StorageRpcOperationDeadline,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn with_source(
    tls: bool,
    count: usize,
    action: impl FnOnce(
        &fanout_mixed::Mixed,
        &UnixStorageNodeMetadataCommandSession,
        &wire::EncodedRequest,
        &ContextualCommand,
    ),
) {
    let dir = test_util::tempdir();
    let (map, handle, source, cleanup, ()) =
        abandonment_preparation::setup_with_seed(&dir, count, |_, _| ());
    let f = fanout_mixed::Mixed::from_fixture(map, handle, source, 2, [(4, tls), (0, tls)]);
    let primary = f.remote(NodeId::new(4)).unwrap();
    let node = f.node(NodeId::new(4));
    let id = f.context.id();
    let source = f.context.encode_command().unwrap();
    let unchanged = {
        let pg = node.get_pg(id.pg_id().get()).unwrap();
        pg.test_record_complete_command_abandoned(4, &source)
            .unwrap();
        (
            introduction::state(&pg),
            complete_maintenance::log_state(&pg),
            pg.metadata_command_replica_state().unwrap(),
        )
    };
    let before = f.observe();
    let shadows = f.shadows();
    let _running = primary.run();
    let admission = f.handle.admit_current_route().unwrap();
    let route = admission
        .complete_fanout_route(id.pg_id(), id.cluster_epoch())
        .unwrap();
    let session = primary
        .client
        .open_complete_fanout_primary(&route, deadline())
        .unwrap();
    let request = wire::encode_request(wire::Request {
        route: complete_settled_prefix::Request {
            node: NodeId::new(4),
            pg: id.pg_id(),
            epoch: id.cluster_epoch(),
            topology: complete_settled_prefix::topology_digest(&topology()),
            deadline: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: crate::clock::current_time_millis() + 60_000,
            },
        },
        source_index: id.log_index(),
        source_checksum: source.checksum_crc64(),
        source: source.bytes(),
    })
    .unwrap();
    action(&f, &session, &request, &cleanup);
    drop(session);
    let pg = node.get_pg(id.pg_id().get()).unwrap();
    assert_eq!(
        (
            introduction::state(&pg),
            complete_maintenance::log_state(&pg),
            pg.metadata_command_replica_state().unwrap()
        ),
        unchanged,
        "receiver must not apply, release, or change durable owners"
    );
    drop(pg);
    assert_eq!(
        &f.observe()[..4],
        &before[..4],
        "only primary pending state may change"
    );
    assert_eq!(f.shadows(), shadows);
}

fn prepare(
    session: &UnixStorageNodeMetadataCommandSession,
    request: &wire::EncodedRequest,
    cleanup: &ContextualCommand,
) -> Vec<u8> {
    let reply = session
        .test_abandoned_part_request(false, request.bytes().to_vec())
        .unwrap()
        .unwrap();
    let response = request.decode_response(&reply).unwrap();
    assert_eq!(
        response.command.command,
        cleanup.encode_command().unwrap().bytes()
    );
    assert_eq!(
        response.prefix.applied_log_index + 1,
        cleanup.id().log_index().get()
    );
    install::encode_request(install::Request {
        preparation: request.bytes(),
        response: &reply,
    })
    .unwrap()
}
fn require_slot(f: &fanout_mixed::Mixed, context: &ContextualCommand) {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(context.id().pg_id().get()).unwrap();
    let bytes: Vec<u8> = pg
        .conn
        .query_row(
            "SELECT command_bytes FROM metadata_command_pending_slot",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(bytes, context.encode_command().unwrap().bytes());
    let inspected = pg
        .inspect_complete_pending_command(4, &topology())
        .unwrap()
        .unwrap();
    assert_eq!(inspected.id, context.id());
    assert!(!inspected.publication_started);
}

#[test]
fn staging_abandoned_part_rpc_unix_tls_exact_exchange_crossings_and_retry() {
    for tls in [false, true] {
        for count in [0, 2] {
            with_source(tls, count, |f, session, request, cleanup| {
                let before = f.observe();
                let mut crossed = wire::decode_request(request.bytes()).unwrap();
                crossed.source_checksum ^= 1;
                let crossed = wire::encode_request(crossed).unwrap();
                assert!(session
                    .test_abandoned_part_request(false, crossed.bytes().to_vec())
                    .unwrap()
                    .is_err());
                assert_eq!(
                    f.observe(),
                    before,
                    "crossed source must not park or mutate"
                );
                let bytes = prepare(session, request, cleanup);
                assert_eq!(f.observe(), before, "preparation is read-only");
                assert!(
                    session
                        .test_abandoned_part_request(false, request.bytes().to_vec())
                        .unwrap()
                        .is_err(),
                    "cannot replace parked preparation"
                );
                for field in ["source", "prefix", "cutoff", "command"] {
                    let input = install::decode_request(&bytes).unwrap();
                    let mut logical = wire::decode_request(input.preparation).unwrap();
                    let response = request.decode_response(input.response).unwrap();
                    let mut prefix = response.prefix;
                    let mut cutoff = response.cutoff;
                    let mut body = response.command.command.to_vec();
                    match field {
                        "source" => logical.source_checksum ^= 1,
                        "prefix" => prefix.applied_log_index += 1,
                        "cutoff" => cutoff.portable_wall_valid_until_ms -= 1,
                        "command" => *body.last_mut().unwrap() ^= 1,
                        _ => unreachable!(),
                    }
                    let changed = wire::encode_request(logical).unwrap();
                    let reply = wire::encode_response(
                        &changed,
                        prefix,
                        crate::storage_rpc::complete_applied::BorrowedRequest {
                            checksum: checksum::crc64::checksum(&body),
                            command: &body,
                            ..response.command
                        },
                        cutoff,
                    )
                    .unwrap();
                    let crossed = install::encode_request(install::Request {
                        preparation: changed.bytes(),
                        response: &reply,
                    })
                    .unwrap();
                    let error = session
                        .test_abandoned_part_request(true, crossed)
                        .unwrap()
                        .unwrap_err();
                    assert!(
                        error.message.contains("subject/section"),
                        "{field}: {error:?}"
                    );
                    assert_eq!(f.observe(), before, "{field}");
                }
                let reply = session
                    .test_abandoned_part_request(true, bytes.clone())
                    .unwrap()
                    .unwrap();
                install::require_confirmation(&bytes, &reply).unwrap();
                require_slot(f, cleanup);
                let after = f.observe();
                assert_ne!(after[4], before[4]);
                let reply = session
                    .test_abandoned_part_request(true, bytes.clone())
                    .unwrap()
                    .unwrap();
                install::require_confirmation(&bytes, &reply).unwrap();
                assert_eq!(
                    f.observe(),
                    after,
                    "confirmed retry cannot rewrite protection"
                );
            });
        }
    }
}

#[test]
fn staging_abandoned_part_rpc_failures_retain_same_session_uncertainty() {
    for tls in [false, true] {
        for phase in [
            "before-effect",
            "after-slot",
            "before-commit",
            "after-commit",
        ] {
            with_source(tls, 2, |f, session, request, cleanup| {
                let calls = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&calls);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingAbandonedPartPrepare {
                            StorageNodeServer::test_abandoned_part_install_fault(phase);
                        }
                        if kind == Kind::StagingAbandonedPartInstall {
                            count.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                let before = f.observe();
                let bytes = prepare(session, request, cleanup);
                let error = session
                    .test_abandoned_part_request(true, bytes.clone())
                    .unwrap()
                    .unwrap_err();
                assert!(
                    error.message.contains("injected abandoned part receiver"),
                    "{error:?}"
                );
                assert_eq!(calls.load(Ordering::SeqCst), 1, "no hidden retry");
                if phase == "after-commit" {
                    require_slot(f, cleanup);
                } else {
                    let after = f.observe();
                    for (node, ((actual, changes), (expected, previous_changes))) in
                        after.iter().zip(&before).enumerate()
                    {
                        assert_eq!(actual, expected, "rollback {tls}/{phase}/node-{node}");
                        // SQLite total_changes includes writes subsequently
                        // rolled back; only the pre-effect case has no writes.
                        if phase == "before-effect" || node != 4 {
                            assert_eq!(changes, previous_changes);
                        } else {
                            assert!(
                                changes > previous_changes,
                                "fault must follow an actual write"
                            );
                        }
                    }
                }
                let uncertain = f.observe();
                let reply = session
                    .test_abandoned_part_request(true, bytes.clone())
                    .unwrap()
                    .unwrap();
                install::require_confirmation(&bytes, &reply).unwrap();
                require_slot(f, cleanup);
                if phase == "after-commit" {
                    assert_eq!(
                        f.observe(),
                        uncertain,
                        "lost confirmation retry is read-only"
                    );
                }
                assert_eq!(calls.load(Ordering::SeqCst), 2);
            });
        }
    }
}

#[test]
fn staging_abandoned_part_rpc_disconnect_and_reopen_cannot_recreate_preparation() {
    for tls in [false, true] {
        for phase in ["prepared", "prepare-reply-lost", "install-reply-lost"] {
            with_source(tls, 2, |f, session, request, cleanup| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let count = Arc::clone(&calls);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if (phase == "prepare-reply-lost"
                            && kind == Kind::StagingAbandonedPartPrepare)
                            || (phase == "install-reply-lost"
                                && kind == Kind::StagingAbandonedPartInstall)
                        {
                            count.fetch_add(1, Ordering::SeqCst);
                            StorageNodeServer::test_lose_abandoned_part_reply();
                        }
                    }));
                let before = f.observe();
                if phase == "prepare-reply-lost" {
                    assert!(session
                        .test_abandoned_part_request(false, request.bytes().to_vec())
                        .is_err());
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    assert_eq!(f.observe(), before);
                    assert!(session
                        .test_abandoned_part_request(false, request.bytes().to_vec())
                        .is_err());
                    return;
                }
                let bytes = prepare(session, request, cleanup);
                if phase == "install-reply-lost" {
                    assert!(session
                        .test_abandoned_part_request(true, bytes.clone())
                        .is_err());
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    require_slot(f, cleanup);
                    assert!(session
                        .test_abandoned_part_request(true, bytes.clone())
                        .is_err());
                } else {
                    session.test_close_primary_section();
                    assert_eq!(f.observe(), before);
                }
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(|_, _| {}));
                let after = f.observe();
                let new = primary
                    .client
                    .open_metadata_command_critical_section_until(
                        f.context.id().pg_id(),
                        deadline(),
                    )
                    .unwrap();
                assert!(
                    new.test_abandoned_part_request(true, bytes)
                        .unwrap()
                        .is_err(),
                    "saved frames must not mint another owner"
                );
                assert_eq!(f.observe(), after);
            });
        }
    }
}
