// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real reservation scope and authenticated preparation; metadata-only evidence.
use super::*;
use crate::node_runtime::traits::PgMetadataStore;

#[path = "payload_staging_remote_stream_part_install_sender_tests.rs"]
mod installation;

#[path = "payload_staging_remote_stream_part_publication_tests.rs"]
mod publication;

fn with_scope(
    tls: bool,
    appended: bool,
    history: &str,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
    ),
) {
    with_scope_expected(tls, appended, history, false, action);
}

fn with_scope_expected(
    tls: bool,
    appended: bool,
    history: &str,
    retain_proof: bool,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
    ),
) {
    with_scope_endpoints(
        [(4, tls), (0, !tls)],
        appended,
        history,
        retain_proof,
        action,
    );
}

fn with_scope_endpoints<const N: usize>(
    endpoints: [(u32, bool); N],
    appended: bool,
    history: &str,
    retain_proof: bool,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
    ),
) {
    with_scope_outcome(
        endpoints,
        appended,
        history,
        if retain_proof {
            ScopeProofOutcome::Retained
        } else {
            ScopeProofOutcome::Unaccepted
        },
        action,
    );
}

#[derive(Clone, Copy)]
enum ScopeProofOutcome {
    Unaccepted,
    Retained,
    Released,
}

fn with_scope_outcome<const N: usize>(
    endpoints: [(u32, bool); N],
    appended: bool,
    history: &str,
    outcome: ScopeProofOutcome,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
    ),
) {
    let (_dir, f, proof) =
        allocation_remote::setup_with_endpoints(multipart_target(), appended, endpoints);
    with_fixture_scope(&f, proof.as_ref(), appended, history, outcome, action);
}

fn with_fixture_scope(
    f: &Mixed,
    proof: Option<&crate::BucketWriteReservationProof>,
    appended: bool,
    history: &str,
    outcome: ScopeProofOutcome,
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
    ),
) {
    with_fixture_scope_and_proofs(f, proof, appended, history, outcome, &[], action);
}

fn with_fixture_scope_and_proofs(
    f: &Mixed,
    proof: Option<&crate::BucketWriteReservationProof>,
    appended: bool,
    history: &str,
    outcome: ScopeProofOutcome,
    additional: &[crate::BucketWriteReservationProof],
    action: impl FnOnce(
        &Mixed,
        &UnixStorageNodeClient,
        &UnixStorageNodeMetadataCommandSession,
        crate::node_runtime::pg_store::RemoteStreamPartPreparation<'_, '_>,
    ),
) {
    let owner = fresh_capture::template(multipart_target());
    let creation = super::super::proof(&owner.subject, owner.subject.creation_operation());
    for n in 0..5 {
        let mut nodes = vec![Arc::clone(f.map.node(NodeId::new(n)).unwrap().test_node())];
        if f.remote(NodeId::new(n)).is_some() {
            nodes.push(f.node(NodeId::new(n)));
        }
        for node in nodes {
            terminal_release::seed_pg_reservations(
                &node
                    .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
                    .unwrap(),
                &creation,
                None,
            );
            for proof in additional {
                let pg = node
                    .get_pg(topology().bucket_pg_for(&proof.bucket))
                    .unwrap();
                let record = pg
                    .acquire_durable_bucket_write_reservation(
                        crate::traits::DurableBucketWriteReservationAcquire {
                            name: &proof.bucket,
                            reservation_id: &proof.reservation_id,
                            owner_token: &proof.owner_token,
                            cluster_epoch: proof.cluster_epoch,
                            operation_kind: &proof.operation_kind,
                            created_at: proof.created_at,
                            lease_deadline: proof.lease_deadline,
                            target_context: proof.target_context.as_deref(),
                        },
                    )
                    .unwrap();
                assert!(proof.matches_record(&record));
                pg.refresh_metadata_command_state_digest().unwrap();
            }
        }
    }
    let reservations = || {
        f.node(NodeId::new(4))
            .get_pg(topology().bucket_pg_for(&owner.subject.bucket))
            .unwrap()
            .durable_bucket_write_reservations(&owner.subject.bucket)
            .unwrap()
    };
    let before = reservations();
    let _servers: Vec<_> = f
        .remote
        .iter()
        .map(|remote| {
            application_sender::RunningReplica::start_concurrent(
                Arc::clone(&remote.server),
                remote.tls,
            )
        })
        .collect();
    let after_creation_release = |mut records: Vec<crate::BucketWriteReservationRecord>| {
        if let Some(proof) = proof {
            records.retain(|r| r.reservation_id != proof.reservation_id);
        }
        records
    };
    let admission = f.handle.admit_current_route().unwrap();
    let route = admission
        .active_multipart_object_route(&owner.subject.bucket, &owner.subject.key)
        .unwrap();
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &owner.subject.target
    else {
        unreachable!()
    };
    let input = crate::StreamPartFinalizeInput {
        upload_id,
        session_id: &owner.subject.id.attempt,
        part_number: *part_number,
        total_size: if appended { 4 } else { 0 },
        payload_crc64: if appended {
            checksum::crc64::checksum(&[1; 4])
        } else {
            0
        },
    };
    let mut retained_records = None;
    route
        .with_stream_part_finalization_scope(&input, |scope| {
            let held = reservations();
            retained_records = Some(after_creation_release(held.clone()));
            assert_eq!(held.len(), before.len() + 1);
            let foreign = f.handle.admit_current_route().unwrap();
            let foreign_route = foreign
                .complete_fanout_route(f.context.id().pg_id(), f.context.id().cluster_epoch())
                .unwrap();
            let error = scope
                .bind_remote(&foreign_route, &input)
                .err()
                .expect("same-PG foreign admission");
            assert!(
                error
                    .to_string()
                    .contains("original admitted primary route"),
                "{error}"
            );
            run_terminal_on_admission(f, proof, history, &admission, |f, primary, mut terminal| {
                primary.retire(&mut terminal);
                let window = primary
                    .confirm(terminal, deadline(), |_| {})
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let Primary::Remote(client, session) = primary else {
                    unreachable!()
                };
                let (_, _, expected) = allocation_remote::inputs(f, multipart_target());
                let mut snapshot = window
                    .prepare_stream_part_remote(client, session, &expected)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let original = snapshot.test_binding_state();
                // This is a metadata-only append specimen, not ciphertext
                // for [1; 4]. Derive its declared plaintext summary from the
                // authenticated snapshot rather than inventing payload bytes.
                let input = crate::StreamPartFinalizeInput {
                    upload_id: input.upload_id,
                    session_id: input.session_id,
                    part_number: input.part_number,
                    total_size: snapshot.logical().staged_size,
                    payload_crc64: snapshot.logical().staged_payload_crc64,
                };
                let crossed_upload = crate::tests::multipart_upload_id("other");
                let crossed_session = crate::tests::stream_session_id("other");
                for case in ["upload", "session", "part", "size", "crc"] {
                    let crossed = crate::StreamPartFinalizeInput {
                        upload_id: if case == "upload" {
                            &crossed_upload
                        } else {
                            input.upload_id
                        },
                        session_id: if case == "session" {
                            &crossed_session
                        } else {
                            input.session_id
                        },
                        part_number: input.part_number + u32::from(case == "part"),
                        total_size: input.total_size + u64::from(case == "size"),
                        payload_crc64: input.payload_crc64 ^ u64::from(case == "crc"),
                    };
                    let failure = snapshot
                        .bind_remote_terminal(&crossed, None, scope)
                        .err()
                        .expect(case);
                    assert!(
                        failure.error().to_string().contains("input correspondence"),
                        "{}",
                        failure.error()
                    );
                    snapshot = failure.into_snapshot();
                    assert_eq!(snapshot.test_binding_state(), original);
                }
                let prepared = snapshot
                    .bind_remote_terminal(
                        &input,
                        Some(&crate::ChecksumBytes::new([8; 8]).unwrap()),
                        scope,
                    )
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                action(f, client, session, prepared);
                assert_eq!(
                    reservations(),
                    after_creation_release(if matches!(outcome, ScopeProofOutcome::Released) {
                        before.clone()
                    } else {
                        held.clone()
                    }),
                    "only terminal release may remove the scope's exact proof"
                );
            });
            Ok::<_, ()>(())
        })
        .unwrap()
        .unwrap();
    assert_eq!(
        reservations(),
        if matches!(outcome, ScopeProofOutcome::Retained) {
            retained_records.unwrap()
        } else {
            after_creation_release(before)
        },
        "scope cannot repeat terminal release or release uncertain custody"
    );
}

#[test]
fn staging_remote_stream_part_terminal_sender_preserves_scope_and_exact_command() {
    for tls in [false, true] {
        for appended in [false, true] {
            for history in ["installed", "inspected", "uncertain"] {
                with_scope(tls, appended, history, |f, client, session, prepared| {
                    let bounds = prepared.test_binding_state();
                    let request = prepared.remote_request().unwrap();
                    let request =
                        rpc::complete_stream_part_prepare::decode_request(request.bytes()).unwrap();
                    let before = (f.observe(), f.shadows());
                    let start = crate::clock::current_time_millis();
                    let terminal = prepared
                        .prepare(client, session)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let command = terminal.test_command();
                    let crate::metadata_command::MetadataCommandPayload::CommitStreamPart(part) =
                        command.payload()
                    else {
                        unreachable!()
                    };
                    assert_eq!(part.bucket_write_reservation, request.proof);
                    assert_eq!(part.part.checksum, request.checksum);
                    assert_eq!(part.part.size, request.total_size);
                    assert_eq!(part.part.payload_crc64, request.payload_crc64);
                    assert_eq!(part.segments.len(), usize::from(appended));
                    assert!((start..=crate::clock::current_time_millis())
                        .contains(&part.part.last_modified));
                    assert_eq!(
                        terminal.id().log_index().get(),
                        f.context.id().log_index().get() + 1
                    );
                    assert_eq!(terminal.test_binding_state(), bounds);
                    drop(terminal);
                    assert_eq!((f.observe(), f.shadows()), before);
                });
            }
        }
    }
}

#[test]
fn staging_remote_stream_part_terminal_sender_rejection_retries_same_scope_without_effects() {
    for tls in [false, true] {
        with_scope(tls, true, "uncertain", |f, client, session, prepared| {
            let bounds = prepared.test_binding_state();
            let before = (f.observe(), f.shadows());
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = Arc::clone(&calls);
            f.remote(NodeId::new(4))
                .unwrap()
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == Kind::StagingStreamPartPrepare
                        && seen.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        assert!(
                            rpc::decode_storage_rpc_response_payload_with_connection_disposition(
                                &frame.payload
                            )
                            .unwrap()
                            .connection_reusable
                        );
                        frame.payload =
                            rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                code: rpc::StorageRpcErrorCode::MetadataCommandContention,
                                message: "injected read-only preparation rejection".into(),
                            })
                            .unwrap();
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }
                }));
            let failure = prepared.prepare(client, session).err().unwrap();
            let crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                StoreError::StorageRpc { detail, .. },
            ) = failure.error()
            else {
                panic!("{}", failure.error())
            };
            assert!(detail.as_str().contains("injected read-only"));
            let prepared = failure.into_preparation();
            assert_eq!(prepared.test_binding_state(), bounds);
            let terminal = prepared
                .prepare(client, session)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(terminal.test_binding_state(), bounds);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
            drop(terminal);
            assert_eq!((f.observe(), f.shadows()), before);
        });
    }
}

#[test]
fn staging_remote_stream_part_terminal_sender_invalid_success_closes_session() {
    for tls in [false, true] {
        for field in [
            "correlation",
            "truncated",
            "part",
            "proof",
            "segment",
            "index",
            "lost",
        ] {
            with_scope(tls, true, "uncertain", |f, client, session, prepared| {
                let before = (f.observe(), f.shadows());
                let bounds = prepared.test_binding_state();
                let calls = Arc::new(AtomicUsize::new(0));
                let seen = Arc::clone(&calls);
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind != Kind::StagingStreamPartPrepare {
                            return;
                        }
                        seen.fetch_add(1, Ordering::SeqCst);
                        assert!(
                            rpc::decode_storage_rpc_response_payload_with_connection_disposition(
                                &frame.payload
                            )
                            .unwrap()
                            .connection_reusable
                        );
                        if field == "lost" {
                            StorageNodeServer::test_lose_stream_part_snapshot_reply();
                            return;
                        }
                        let mut bytes = rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        if field == "correlation" {
                            bytes[6] ^= 1;
                        } else if field == "truncated" {
                            bytes.pop();
                        } else {
                            let reply = rpc::complete_applied::decode(&bytes[38..]).unwrap();
                            let context = ContextualCommand::decode_command(
                                reply.command,
                                reply.checksum,
                                &topology(),
                            )
                            .unwrap()
                            .test_cross_stream_part_terminal(field);
                            let encoded = context.encode_command().unwrap();
                            let nested = rpc::complete_applied::encode(
                                rpc::complete_applied::BorrowedRequest {
                                    node_id: reply.node_id,
                                    epoch: reply.epoch,
                                    pg_id: reply.pg_id,
                                    checksum: encoded.checksum_crc64(),
                                    command: encoded.bytes(),
                                },
                            )
                            .unwrap();
                            bytes.truncate(38);
                            bytes.extend_from_slice(&nested);
                        }
                        frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }));
                let failure = prepared.prepare(client, session).err().expect(field);
                assert_eq!(
                    failure
                        .into_preparation()
                        .prepare(client, session)
                        .err()
                        .expect("closed session")
                        .into_preparation()
                        .test_binding_state(),
                    bounds
                );
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert_eq!((f.observe(), f.shadows()), before);
            });
        }
    }
}

#[test]
fn staging_remote_stream_part_terminal_sender_rejects_reconnect_foreign_client_and_expiry() {
    for tls in [false, true] {
        for case in ["client", "reconnect", "expiry"] {
            with_scope(tls, true, "installed", |f, client, session, prepared| {
                let before = (f.observe(), f.shadows());
                let bounds = prepared.test_binding_state();
                f.remote(NodeId::new(4))
                    .unwrap()
                    .server
                    .set_response_frame_test_hook(Arc::new(|kind, _| {
                        assert_ne!(kind, Kind::StagingStreamPartPrepare)
                    }));
                let replacement = if case == "reconnect" {
                    session.test_close_primary_section();
                    Some(
                        client
                            .open_metadata_command_critical_section_until(
                                f.context.id().pg_id(),
                                deadline(),
                            )
                            .unwrap(),
                    )
                } else {
                    None
                };
                let _clock = (case == "expiry").then(|| {
                    crate::clock::test_time_and_monotonic_override_guard(u64::MAX, u64::MAX)
                });
                let client = if case == "client" {
                    &f.remote(NodeId::new(0)).unwrap().client
                } else {
                    client
                };
                let failure = prepared
                    .prepare(client, replacement.as_ref().unwrap_or(session))
                    .err()
                    .expect(case);
                assert_eq!(failure.into_preparation().test_binding_state(), bounds);
                drop(_clock);
                assert_eq!((f.observe(), f.shadows()), before);
            });
        }
    }
}
