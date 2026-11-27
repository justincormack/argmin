// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Installed Unix/TLS response custody, not physical payload readback.
use super::*;
use crate::metadata_command::MetadataCommandEnvelope;

fn assert_outcome(
    outcome: &crate::FinalizeStreamPartOutcome<()>,
    command: &MetadataCommandEnvelope,
) {
    assert_eq!(
        outcome.last_modified,
        part::payload(command).part.last_modified
    );
}

macro_rules! rejected {
    ($f:expr, $t:expr, $client:expr, $session:expr, $check:expr) => {{
        let terminal = $t;
        let before = $f.observe();
        let binding = (
            terminal.id(),
            terminal.test_cutoff(),
            terminal.test_installation(),
            terminal.reservation(),
            terminal.retirement(),
        );
        let failure = terminal
            .into_outcome_remote($client, $session)
            .err()
            .expect("must retain unresolved or invalid custody");
        ($check)(failure.error());
        let terminal = failure.into_terminal();
        assert_eq!(
            (
                terminal.id(),
                terminal.test_cutoff(),
                terminal.test_installation(),
                terminal.reservation(),
                terminal.retirement()
            ),
            binding
        );
        for n in 0..5 {
            assert_eq!(terminal.application(NodeId::new(n)), Applied::Applied);
        }
        assert_eq!(
            $f.observe(),
            before,
            "response projection must have no effects"
        );
        terminal
    }};
}

fn unresolved(error: &StoreError) {
    assert!(
        matches!(
            error,
            StoreError::RouteCapabilitySubjectMismatch {
                operation:
                    "stream UploadPart result requires its exact released and retired command"
            }
        ),
        "{error}"
    );
}

#[test]
fn staging_remote_stream_part_outcome_requires_confirmed_release_and_retirement() {
    for tls in [false, true] {
        with_terminal!(
            ScopeProofOutcome::Released,
            std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
            true,
            "uncertain",
            |f, client, session, t, _owner, command, proof| {
                t = rejected!(f, t, client, session, unresolved);
                let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
                let bucket = f
                    .remote(f.map.pg_route(bucket_pg).unwrap().primary_node_id())
                    .unwrap();
                // The durable effect succeeds, but its confirmation is lost.
                bucket
                    .server
                    .set_response_frame_test_hook(Arc::new(|kind, frame| {
                        if kind == RELEASE {
                            frame.payload = rpc::encode_storage_rpc_error_response(
                                &rpc::StorageRpcErrorResponse {
                                    code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                    message: "outcome release confirmation lost".into(),
                                },
                            )
                            .unwrap();
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                assert!(t.release_reservation(client, session).is_err());
                assert_eq!(t.reservation(), Reservation::Unconfirmed);
                assert!(!reservations(f, proof)
                    .iter()
                    .any(|r| proof.matches_record(r)));
                t = rejected!(f, t, client, session, unresolved);
                bucket
                    .server
                    .set_response_frame_test_hook(Arc::new(|_, _| {}));
                t.release_reservation(client, session).unwrap();
                t = rejected!(f, t, client, session, unresolved);
                let primary = f.remote(NodeId::new(4)).unwrap();
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(|kind, frame| {
                        if kind == RETIRE {
                            frame.payload = rpc::encode_storage_rpc_success_response(&[]);
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                assert!(t.retire(client, session).is_err());
                assert_eq!(t.retirement(), Retired::Unconfirmed);
                t = rejected!(f, t, client, session, unresolved);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(|_, _| {}));
                t.retire(client, session).unwrap();
                let before = (f.observe(), f.shadows(), reservations(f, proof));
                let outcome = t
                    .into_outcome_remote(client, session)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_outcome(&outcome, &command);
                assert_eq!((f.observe(), f.shadows(), reservations(f, proof)), before);
            }
        );
    }
}

#[test]
fn staging_remote_stream_part_outcome_uses_retained_command_not_later_metadata() {
    for tls in [false, true] {
        for appended in [false, true] {
            for origin in ["installed", "inspected", "uncertain"] {
                with_terminal!(
                    ScopeProofOutcome::Released,
                    [(0, tls), (2, !tls), (3, tls), (4, tls)],
                    appended,
                    origin,
                    |f, client, session, t, owner, command, proof| {
                        t.release_reservation(client, session).unwrap();
                        t.retire(client, session).unwrap();
                        let commit = part::payload(&command);
                        for n in 0..5 {
                            let node = f.node(NodeId::new(n));
                            let pg = node.get_pg(command.id().pg_id().get()).unwrap();
                            let tx = pg.command_build_snapshot().unwrap();
                            assert_eq!(
                                append::load(&pg, &owner),
                                part::expected_publication(&owner, &command)
                            );
                            tx.finish().unwrap();
                            assert_eq!(pg.conn.execute("UPDATE multipart_parts SET last_modified = ?1 WHERE upload_id = ?2 AND part_number = ?3", rusqlite::params![commit.part.last_modified + 1000, commit.part.upload_id, commit.part.part_number]).unwrap(), 1);
                        }
                        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                        for n in [0, 2, 3, 4] {
                            let calls = Arc::clone(&calls);
                            f.remote(NodeId::new(n))
                                .unwrap()
                                .server
                                .set_response_frame_test_hook(Arc::new(move |_, _| {
                                    calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                }));
                        }
                        let before = (f.observe(), f.shadows(), reservations(f, proof));
                        let outcome = t
                            .into_outcome_remote(client, session)
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        assert_outcome(&outcome, &command);
                        assert_eq!(
                            calls.load(std::sync::atomic::Ordering::SeqCst),
                            0,
                            "outcome sends no RPC"
                        );
                        assert_eq!((f.observe(), f.shadows(), reservations(f, proof)), before);
                    }
                );
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_outcome_rejects_crossed_expired_closed_and_reopened_sessions() {
    for tls in [false, true] {
        with_terminal!(
            ScopeProofOutcome::Released,
            [(0, tls), (2, tls), (3, tls), (4, tls)],
            true,
            "installed",
            |f, client, session, t, _owner, _command, proof| {
                t.release_reservation(client, session).unwrap();
                t.retire(client, session).unwrap();
                let before = (f.observe(), reservations(f, proof));
                let other = &f.remote(NodeId::new(0)).unwrap().client;
                t = rejected!(f, t, other, session, |_: &StoreError| {});
                let cutoff = t.test_cutoff();
                t = crate::clock::with_time_override(cutoff.1, || {
                    rejected!(f, t, client, session, |e: &StoreError| assert!(matches!(
                        e,
                        StoreError::OperationDeadlineExceeded {
                            context: "remote UploadPart terminal original cutoff"
                        }
                    )))
                });
                session.test_close_primary_section();
                t = rejected!(f, t, client, session, |_: &StoreError| {});
                let replacement = client
                    .open_metadata_command_critical_section_until(t.id().pg_id(), deadline())
                    .unwrap();
                t = rejected!(f, t, client, &replacement, |e: &StoreError| assert!(
                    matches!(
                        e,
                        StoreError::RouteCapabilitySubjectMismatch {
                            operation:
                                "confirmed window requires its original remote primary session"
                        }
                    )
                ));
                drop(t);
                assert_eq!(
                    (f.observe(), reservations(f, proof)),
                    before,
                    "failed projection and Drop do not clean up"
                );
            }
        );
    }
}
