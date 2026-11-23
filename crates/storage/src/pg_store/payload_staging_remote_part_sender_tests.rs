// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Actual all-member abandonment -> remote preparation -> classified replacement.
//! No seeded acceptance or physical cleanup; publication of the pair follows later.
use super::*;
use crate::node_client::UnixStorageNodeMetadataCommandSession;
use crate::node_runtime::pg_store::{
    AbandonedPartInstallationObservation as I, CompleteAbandonmentHandoff,
};
use crate::storage_node_server::StorageNodeServer;
use crate::storage_rpc::{self as wire, StorageRpcMessageKind as Kind};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn with_owner(
    tls: bool,
    count: usize,
    origin: &str,
    action: impl FnOnce(
        &fanout_mixed::Mixed,
        &ContextualCommand,
        CompleteAbandonmentHandoff<'_>,
        &UnixStorageNodeMetadataCommandSession,
    ),
) {
    with_handoff(tls, count, origin, |f, cleanup, owner, session| {
        let node = f.node(NodeId::new(4));
        let id = f.context.id();
        let before = f.observe();
        let state = {
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            (
                introduction::state(&pg),
                complete_maintenance::log_state(&pg),
                pg.metadata_command_replica_state().unwrap(),
            )
        };
        action(f, cleanup, owner, session);
        let pg = node.get_pg(id.pg_id().get()).unwrap();
        assert_eq!(
            (
                introduction::state(&pg),
                complete_maintenance::log_state(&pg),
                pg.metadata_command_replica_state().unwrap()
            ),
            state
        );
        drop(pg);
        assert_eq!(
            &f.observe()[..4],
            &before[..4],
            "replacement must not apply or touch replicas"
        );
    });
}

pub(super) fn with_handoff(
    tls: bool,
    count: usize,
    origin: &str,
    action: impl FnOnce(
        &fanout_mixed::Mixed,
        &ContextualCommand,
        CompleteAbandonmentHandoff<'_>,
        &UnixStorageNodeMetadataCommandSession,
    ),
) {
    with_handoff_and_proof(tls, count, origin, |f, cleanup, owner, session, _| {
        action(f, cleanup, owner, session);
    });
}

pub(super) fn with_handoff_and_proof(
    tls: bool,
    count: usize,
    origin: &str,
    action: impl FnOnce(
        &fanout_mixed::Mixed,
        &ContextualCommand,
        CompleteAbandonmentHandoff<'_>,
        &UnixStorageNodeMetadataCommandSession,
        &crate::BucketWriteReservationProof,
    ),
) {
    let dir = test_util::tempdir();
    let (map, handle, source, cleanup, proof) =
        abandonment_preparation::setup_with_seed(&dir, count, |pg, owner| {
            part::command(pg, owner)
                .payload()
                .primary_bucket_write_reservation_proof()
                .unwrap()
                .clone()
        });
    let f = fanout_mixed::Mixed::from_fixture(map, handle, source, 2, [(4, tls), (0, !tls)]);
    let primary = f.remote(NodeId::new(4)).unwrap();
    let _running: Vec<_> = f
        .remote
        .iter()
        .map(|p| application_sender::RunningReplica::start_concurrent(Arc::clone(&p.server), p.tls))
        .collect();
    let admission = f.handle.admit_current_route().unwrap();
    let id = f.context.id();
    let node = f.node(NodeId::new(4));
    let mut owner = abandonment_remote::sender(
        &node.get_pg(id.pg_id().get()).unwrap(),
        &f.context,
        origin,
        deadline(),
    )
    .into_fanout(
        admission
            .complete_fanout_route(id.pg_id(), id.cluster_epoch())
            .unwrap(),
    )
    .unwrap_or_else(|(_, e)| panic!("{e}"))
    .into_unstarted_abandonment()
    .unwrap_or_else(|(_, e)| panic!("{e}"));
    let session = owner
        .open_primary_session(&primary.client, deadline())
        .unwrap();
    owner
        .record_primary_remote(&primary.client, &session, deadline())
        .unwrap();
    for member in [2, 0, 3, 1] {
        if let Some(peer) = f.remote(NodeId::new(member)) {
            owner
                .record_remote_replica_from_remote_primary(
                    &primary.client,
                    &session,
                    &peer.client,
                    deadline(),
                )
                .unwrap();
        } else {
            owner
                .record_embedded_replica_from_remote_primary(
                    &primary.client,
                    &session,
                    NodeId::new(member),
                    deadline(),
                )
                .unwrap();
        }
    }
    let owner = owner
        .into_abandoned()
        .unwrap_or_else(|e| panic!("{}", e.error()));
    let shadows = f.shadows();
    action(&f, &cleanup, owner, &session, &proof);
    drop(session);
    assert_eq!(f.shadows(), shadows);
}

#[test]
fn staging_remote_part_sender_unix_tls_all_origins_exact_installation_and_retry() {
    for tls in [false, true] {
        for count in [0, 2] {
            for origin in ["inspected", "installed", "uncertain"] {
                with_owner(tls, count, origin, |f, cleanup, owner, session| {
                    let primary = f.remote(NodeId::new(4)).unwrap();
                    let history = owner.installation_observation();
                    let before = f.observe();
                    let mut prepared = owner
                        .prepare_part_cleanup_remote(&primary.client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        prepared.test_custody(&f.context, cleanup, &topology()),
                        history
                    );
                    assert_eq!(prepared.source_id(), f.context.id());
                    assert_eq!(prepared.cleanup_id(), cleanup.id());
                    assert_eq!(prepared.cleanup_installation(), I::NoAttemptObserved);
                    assert_eq!(f.observe(), before, "preparation is read-only");
                    let bounds = prepared.test_bounds();
                    prepared.install().unwrap();
                    assert_eq!(prepared.cleanup_installation(), I::Installed);
                    require_slot(f, cleanup);
                    let after = f.observe();
                    prepared.install().unwrap();
                    assert_eq!(f.observe(), after, "confirmed retry must not mutate");
                    assert_eq!(prepared.test_bounds(), bounds);
                    assert_eq!(
                        prepared.test_custody(&f.context, cleanup, &topology()),
                        history
                    );
                    drop(prepared);
                    assert_eq!(f.observe(), after, "Drop must not release/delete custody");
                });
            }
        }
    }
}

fn require_slot(f: &fanout_mixed::Mixed, expected: &ContextualCommand) {
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(expected.id().pg_id().get()).unwrap();
    let bytes: Vec<u8> = pg
        .conn
        .query_row(
            "SELECT command_bytes FROM metadata_command_pending_slot",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(bytes, expected.encode_command().unwrap().bytes());
    let slot = pg
        .inspect_complete_pending_command(4, &topology())
        .unwrap()
        .unwrap();
    assert_eq!(slot.id, expected.id());
    assert!(!slot.publication_started);
}

#[test]
fn staging_remote_part_sender_uncertain_replacement_keeps_history_and_same_session_retry() {
    for tls in [false, true] {
        for phase in [
            "before-effect",
            "after-slot",
            "before-commit",
            "after-commit",
            "bad-confirmation",
        ] {
            with_owner(tls, 2, "uncertain", |f, cleanup, owner, session| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let history = owner.installation_observation();
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&calls);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::StagingAbandonedPartPrepare && phase != "bad-confirmation"
                        {
                            StorageNodeServer::test_abandoned_part_install_fault(phase);
                        }
                        if kind == Kind::StagingAbandonedPartInstall
                            && counter.fetch_add(1, Ordering::SeqCst) == 0
                            && phase == "bad-confirmation"
                        {
                            frame.payload = wire::encode_storage_rpc_success_response(&[0xff]);
                            wire::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                let mut prepared = owner
                    .prepare_part_cleanup_remote(&primary.client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let before = f.observe();
                let bounds = prepared.test_bounds();
                let error = prepared.install().unwrap_err();
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    1,
                    "no hidden transport retry: {error}"
                );
                assert_eq!(prepared.cleanup_installation(), I::Unconfirmed);
                require_slot(
                    f,
                    if matches!(phase, "after-commit" | "bad-confirmation") {
                        cleanup
                    } else {
                        &f.context
                    },
                );
                for (old, new) in before.iter().zip(f.observe()) {
                    if !matches!(phase, "after-commit" | "bad-confirmation") {
                        assert_eq!(old.0, new.0);
                    }
                }
                // A later proven non-dispatch cannot erase the earlier unknown
                // outcome, including after the receiver actually committed.
                session.test_part_install_before_dispatch(false);
                prepared.install().unwrap_err();
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(prepared.cleanup_installation(), I::Unconfirmed);
                prepared.install().unwrap();
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_eq!(prepared.cleanup_installation(), I::Installed);
                require_slot(f, cleanup);
                let after = f.observe();
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(|_, _| {
                        panic!("confirmed installation redispatched")
                    }));
                prepared.install().unwrap();
                assert_eq!(f.observe(), after);
                assert_eq!(prepared.test_bounds(), bounds);
                assert_eq!(
                    prepared.test_custody(&f.context, cleanup, &topology()),
                    history
                );
                let _clock = crate::clock::test_time_override_guard(bounds.1 + 1);
                prepared.install().unwrap_err();
                assert_eq!(prepared.cleanup_installation(), I::Installed);
                assert_eq!(f.observe(), after);
            });
        }
    }
}

#[test]
fn staging_remote_part_sender_lost_reply_keeps_custody_and_cannot_reconnect() {
    for tls in [false, true] {
        for prepare in [false, true] {
            with_owner(tls, 2, "uncertain", |f, cleanup, owner, session| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let history = owner.installation_observation();
                let before = f.observe();
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&calls);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind
                            == if prepare {
                                Kind::StagingAbandonedPartPrepare
                            } else {
                                Kind::StagingAbandonedPartInstall
                            }
                        {
                            counter.fetch_add(1, Ordering::SeqCst);
                            StorageNodeServer::test_lose_abandoned_part_reply();
                        }
                    }));
                let result = owner.prepare_part_cleanup_remote(&primary.client, session);
                if prepare {
                    let failure = match result {
                        Err(e) => e,
                        Ok(_) => panic!("lost preparation reply succeeded"),
                    };
                    let owner = failure.into_handoff();
                    assert_eq!(owner.installation_observation(), history);
                    owner.assert_context_for_test(&f.context, &topology());
                    assert_eq!(f.observe(), before);
                    assert!(owner
                        .prepare_part_cleanup_remote(&primary.client, session)
                        .is_err());
                } else {
                    let mut prepared = result.unwrap_or_else(|e| panic!("{}", e.error()));
                    prepared.install().unwrap_err();
                    assert_eq!(prepared.cleanup_installation(), I::Unconfirmed);
                    require_slot(f, cleanup);
                    let after = f.observe();
                    prepared.install().unwrap_err();
                    assert_eq!(prepared.cleanup_installation(), I::Unconfirmed);
                    assert_eq!(
                        prepared.test_custody(&f.context, cleanup, &topology()),
                        history
                    );
                    assert_eq!(f.observe(), after);
                }
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert!(session
                    .borrow_complete_primary(
                        &primary.client,
                        f.context.id().pg_id(),
                        f.context.id().cluster_epoch(),
                        deadline()
                    )
                    .is_err());
            });
        }
    }
}

#[test]
fn staging_remote_part_sender_unsent_unwind_and_expiry_never_reset_prior_custody() {
    for tls in [false, true] {
        for case in ["unsent", "unwind", "expiry", "closed"] {
            with_owner(tls, 2, "uncertain", |f, cleanup, owner, session| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let history = owner.installation_observation();
                let mut prepared = owner
                    .prepare_part_cleanup_remote(&primary.client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let before = f.observe();
                let bounds = prepared.test_bounds();
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&calls);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::StagingAbandonedPartInstall {
                            counter.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                match case {
                    "unsent" => {
                        session.test_part_install_before_dispatch(false);
                        prepared.install().unwrap_err();
                    }
                    "unwind" => {
                        session.test_part_install_before_dispatch(true);
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            prepared.install()
                        }));
                        assert!(result.is_err());
                    }
                    "expiry" => {
                        let _clock = crate::clock::test_time_override_guard(bounds.1 + 1);
                        prepared.install().unwrap_err();
                    }
                    "closed" => {
                        session.test_close_primary_section();
                        prepared.install().unwrap_err();
                        // A new valid session cannot be passed to this owner;
                        // it keeps borrowing the closed original (also compiler-pinned).
                        let reopened = primary
                            .client
                            .open_metadata_command_critical_section(f.context.id().pg_id())
                            .unwrap();
                        prepared.install().unwrap_err();
                        drop(reopened);
                    }
                    _ => unreachable!(),
                }
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(f.observe(), before);
                assert_eq!(
                    prepared.cleanup_installation(),
                    if case == "unwind" {
                        I::Unconfirmed
                    } else {
                        I::NoAttemptObserved
                    }
                );
                assert_eq!(
                    prepared.test_custody(&f.context, cleanup, &topology()),
                    history
                );
                assert_eq!(prepared.test_bounds(), bounds);
                if case == "unsent" {
                    prepared.install().unwrap();
                    assert_eq!(prepared.cleanup_installation(), I::Installed);
                    require_slot(f, cleanup);
                }
            });
        }
    }
}

fn changed_cleanup(cross_source: bool) -> (Vec<u8>, u64) {
    use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload};
    use crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource;
    let dir = test_util::tempdir();
    let pg = PgStore::open(
        dir.path(),
        fixture(multipart_target()).subject.object_pg.get(),
    )
    .unwrap();
    let owner = part::initialize(&pg, 2);
    let raw = part::command(&pg, &owner);
    let MetadataCommandPayload::CommitStreamPart(mut part) = raw.payload().clone() else {
        unreachable!()
    };
    if cross_source {
        part.part.etag.extend_from_slice(b"-crossed");
    }
    let source = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            raw.id().cluster_epoch(),
            raw.id().pg_id(),
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        MetadataCommandPayload::CommitStreamPart(part),
    );
    let cleanup = abandonment::cleanup(&pg, &owner, &source);
    let cleanup = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            cleanup.id().cluster_epoch(),
            cleanup.id().pg_id(),
            MetadataCommandLogIndex::new(if cross_source { 2 } else { 3 }).unwrap(),
        ),
        cleanup.payload().clone(),
    );
    let context = ContextualCommand::abandoned_part(
        PartFinalizationSource::capture_for_test(&source)
            .unwrap()
            .bind_cleanup(cleanup, &topology())
            .unwrap(),
        &topology(),
    )
    .unwrap();
    let encoded = context.encode_command().unwrap();
    (encoded.bytes().to_vec(), encoded.checksum_crc64())
}

#[test]
fn staging_remote_part_sender_invalid_success_closes_session_and_returns_original_owner() {
    for tls in [false, true] {
        for case in ["malformed", "source", "successor", "expired"] {
            let replacement = match case {
                "source" => Some(changed_cleanup(true)),
                "successor" => Some(changed_cleanup(false)),
                _ => None,
            };
            with_owner(tls, 2, "uncertain", |f, _cleanup, owner, session| {
                let primary = f.remote(NodeId::new(4)).unwrap();
                let history = owner.installation_observation();
                let before = f.observe();
                let id = f.context.id();
                let calls = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&calls);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind != Kind::StagingAbandonedPartPrepare {
                            return;
                        }
                        counter.fetch_add(1, Ordering::SeqCst);
                        let mut body = wire::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        if let Some((bytes, crc)) = &replacement {
                            // Preserve the exact request correlation, valid cutoff
                            // and prefix; substitute a separately canonical context.
                            let header = 6 + 32 + 8 + wire::complete_settled_prefix::RESPONSE_BYTES;
                            body.truncate(header);
                            body.extend_from_slice(&wire::complete_stream_allocation::digest(
                                bytes,
                            ));
                            body.extend_from_slice(
                                &wire::complete_applied::encode(
                                    wire::complete_applied::BorrowedRequest {
                                        node_id: NodeId::new(4),
                                        epoch: id.cluster_epoch(),
                                        pg_id: id.pg_id(),
                                        checksum: *crc,
                                        command: bytes,
                                    },
                                )
                                .unwrap(),
                            );
                        } else if case == "expired" {
                            body[38..46].copy_from_slice(&1_u64.to_le_bytes());
                        } else {
                            body = vec![0xff];
                        }
                        frame.payload = wire::encode_storage_rpc_success_response(&body);
                        wire::set_storage_rpc_response_connection_reusable(
                            &mut frame.payload,
                            true,
                        )
                        .unwrap();
                    }));
                let failure = match owner.prepare_part_cleanup_remote(&primary.client, session) {
                    Err(failure) => failure,
                    Ok(_) => panic!("crossed preparation accepted"),
                };
                let message = failure.error().to_string();
                match case {
                    "source" => assert!(message.contains("exact retained source"), "{message}"),
                    "successor" => assert!(message.contains("exact prefix successor"), "{message}"),
                    _ => {}
                }
                let owner = failure.into_handoff();
                assert_eq!(owner.installation_observation(), history);
                owner.assert_context_for_test(&f.context, &topology());
                assert!(
                    session
                        .borrow_complete_primary(
                            &primary.client,
                            id.pg_id(),
                            id.cluster_epoch(),
                            deadline()
                        )
                        .is_err(),
                    "malformed success left parked session reusable"
                );
                assert!(owner
                    .prepare_part_cleanup_remote(&primary.client, session)
                    .is_err());
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!(f.observe(), before);
            });
        }
    }
}
