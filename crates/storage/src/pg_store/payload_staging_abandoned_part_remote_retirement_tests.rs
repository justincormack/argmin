// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Paired terminal retirement only. Remote preparation/replacement is not yet
//! wired: a named owner-test seam seeds that predecessor, then actual complete
//! publication/application and the authenticated retirement receiver run here.
use super::*;
use crate::metadata_command::MetadataCommandPayload;
use crate::node_runtime::pg_store::{
    TerminalReservationObservation as R, TerminalSlotRetirementObservation as T,
};
use crate::storage_rpc::{self as wire, StorageRpcMessageKind as Kind};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[test]
fn staging_paired_retirement_remote_unix_tls_keeps_pair_session_and_uncertainty() {
    for tls in [false, true] {
        for case in ["normal", "lost", "reconnect", "corrupt", "expired"] {
            let dir = test_util::tempdir();
            let (map, handle, source, cleanup, raw) = abandonment_preparation::setup_with_seed(
                &dir,
                if case == "normal" { 0 } else { 2 },
                part::command,
            );
            let MetadataCommandPayload::CommitStreamPart(part) = raw.payload() else {
                unreachable!()
            };
            let proof = part.bucket_write_reservation.clone();
            let f = fanout_mixed::Mixed::from_fixture(map, handle, source, 2, [(4, tls), (0, tls)]);
            let primary = f.remote(NodeId::new(4)).unwrap();
            let witness = f.remote(NodeId::new(0)).unwrap();
            let _running: Vec<_> = f
                .remote
                .iter()
                .map(|p| {
                    application_sender::RunningReplica::start_concurrent(
                        Arc::clone(&p.server),
                        p.tls,
                    )
                })
                .collect();
            for member in 0..5 {
                let node = f.node(NodeId::new(member));
                terminal_release::seed_pg_reservations(
                    &node
                        .get_pg(topology().bucket_pg_for(&proof.bucket))
                        .unwrap(),
                    &proof,
                    None,
                );
            }
            let admission = f.handle.admit_current_route().unwrap();
            let id = f.context.id();
            let node = f.node(NodeId::new(4));
            let mut abandoned = abandonment_remote::sender(
                &node.get_pg(id.pg_id().get()).unwrap(),
                &f.context,
                "uncertain",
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
            let session = abandoned
                .open_primary_session(&primary.client, deadline())
                .unwrap();
            abandoned
                .record_primary_remote(&primary.client, &session, deadline())
                .unwrap();
            for member in [2, 0, 3, 1] {
                if member == 0 {
                    abandoned
                        .record_remote_replica_from_remote_primary(
                            &primary.client,
                            &session,
                            &witness.client,
                            deadline(),
                        )
                        .unwrap();
                } else {
                    abandoned
                        .record_embedded_replica_from_remote_primary(
                            &primary.client,
                            &session,
                            NodeId::new(member),
                            deadline(),
                        )
                        .unwrap();
                }
            }
            let abandoned = abandoned
                .into_abandoned()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let history = abandoned.installation_observation();
            // Seed only the not-yet-integrated remote replacement. This is not
            // evidence that the preparation/installation owner chain is live.
            let pg = node.get_pg(id.pg_id().get()).unwrap();
            let prefix = pg.metadata_command_replica_state().unwrap();
            assert!(pg.test_clear_pending_metadata_command_slot().unwrap());
            let mut sender = abandonment_remote::sender(&pg, &cleanup, "installed", deadline())
                .into_fanout(
                    admission
                        .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                        .unwrap(),
                )
                .unwrap_or_else(|(_, e)| panic!("{e}"));
            drop(pg);
            sender
                .publish(&primary.client, &session, deadline())
                .unwrap();
            sender.apply_replica(&witness.client, deadline()).unwrap();
            sender
                .apply_primary(&primary.client, &session, deadline())
                .unwrap();
            for member in [2, 3, 1] {
                sender
                    .apply_embedded_replica(
                        &primary.client,
                        &session,
                        NodeId::new(member),
                        deadline(),
                    )
                    .unwrap();
            }
            assert!(
                sender.into_terminal().is_ok(),
                "every original member applied cleanup"
            );
            let encoded = cleanup.encode_command().unwrap();
            let expected_cleanup = ContextualCommand::decode_command(
                encoded.bytes(),
                encoded.checksum_crc64(),
                &topology(),
            )
            .unwrap();
            let mut terminal = abandoned
                .test_applied_remote_cleanup(cleanup, prefix)
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let before = f.observe();
            terminal.assert_custody_for_test(&f.context, &expected_cleanup, &topology(), history);
            terminal
                .retire_remote(&primary.client, &session)
                .expect_err("finalizer release required");
            assert_eq!(terminal.slot_retirement_observation(), T::NoAttemptObserved);
            assert_eq!(f.observe(), before);
            terminal.release_retained_finalizer_reservation().unwrap();
            assert_eq!(
                terminal.retained_finalizer_reservation_observation(),
                R::Released
            );
            let calls = Arc::new(AtomicUsize::new(0));
            let counter = Arc::clone(&calls);
            let lose = matches!(case, "lost" | "reconnect");
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::MetadataCommandPendingSlotRemove
                        && counter.fetch_add(1, Ordering::SeqCst) == 0
                        && lose
                    {
                        frame.payload = wire::encode_storage_rpc_success_response(&[0xff]);
                        wire::set_storage_rpc_response_connection_reusable(
                            &mut frame.payload,
                            true,
                        )
                        .unwrap();
                    }
                }));
            terminal
                .retire_remote(&witness.client, &session)
                .unwrap_err();
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(terminal.slot_retirement_observation(), T::NoAttemptObserved);
            if case == "corrupt" {
                node.get_pg(id.pg_id().get()).unwrap().conn.execute_batch("UPDATE payload_staging_resources SET owner_token = 'crossed' WHERE role = 1").unwrap();
            }
            let before = f.observe();
            if case == "expired" {
                crate::clock::with_time_override(u64::MAX, || {
                    terminal.retire_remote(&primary.client, &session)
                })
                .unwrap_err();
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(terminal.slot_retirement_observation(), T::NoAttemptObserved);
                assert_eq!(f.observe(), before);
                continue;
            }
            let result = terminal.retire_remote(&primary.client, &session);
            if case == "normal" {
                result.unwrap();
            } else {
                result.unwrap_err();
                terminal.assert_custody_for_test(
                    &f.context,
                    &expected_cleanup,
                    &topology(),
                    history,
                );
                assert_eq!(terminal.slot_retirement_observation(), T::Unconfirmed);
                let observed = f.observe();
                if case == "corrupt" {
                    assert_eq!(observed, before);
                    drop(terminal);
                    assert_eq!(f.observe(), observed);
                    continue;
                }
                if case == "reconnect" {
                    session
                        .borrow_complete_primary(
                            &primary.client,
                            id.pg_id(),
                            id.cluster_epoch(),
                            deadline(),
                        )
                        .unwrap()
                        .release_until()
                        .unwrap();
                    let route = admission
                        .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                        .unwrap();
                    let replacement = primary
                        .client
                        .open_complete_fanout_primary(&route, deadline())
                        .unwrap();
                    terminal
                        .retire_remote(&primary.client, &replacement)
                        .unwrap_err();
                    assert_eq!(calls.load(Ordering::SeqCst), 1);
                    assert_eq!(terminal.slot_retirement_observation(), T::Unconfirmed);
                    drop(terminal);
                    assert_eq!(f.observe(), observed);
                    continue;
                }
                terminal.retire_remote(&primary.client, &session).unwrap();
                assert_eq!(f.observe(), observed, "exact retry must not mutate again");
            }
            assert_eq!(terminal.slot_retirement_observation(), T::Retired);
            let before = f.observe();
            let sent = calls.load(Ordering::SeqCst);
            terminal.retire_remote(&primary.client, &session).unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), sent);
            assert_eq!(f.observe(), before);
            assert_eq!(terminal.source_id(), id);
            assert_eq!(
                terminal.cleanup_application(NodeId::new(4)),
                crate::node_runtime::pg_store::ApplicationObservation::Applied
            );
            terminal.assert_custody_for_test(&f.context, &expected_cleanup, &topology(), history);
        }
    }
}
