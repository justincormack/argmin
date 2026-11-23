// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real contender proof release and slot retirement, not waiting-PUT cleanup.
use super::super::super::fixture;
use super::*;
use crate::node_runtime::traits::{DurableBucketWriteReservationAcquire, PgMetadataStore};

fn part_template(pg: PgId) -> StagingOwnerRecord {
    let mut owner = fixture(multipart_target());
    owner.subject.id.attempt = crate::tests::stream_session_id("remote-part");
    owner.subject.key = (0..1000)
        .map(|i| crate::tests::object_key(format!("remote-part-{i}")))
        .find(|key| topology().object_pg_for(&owner.subject.bucket, key) == pg.get())
        .unwrap();
    assert_ne!(
        owner.subject.key,
        fixture(StagingTarget::DirectPut).subject.key
    );
    assert_eq!(owner.subject.object_pg, pg);
    owner
}

pub(super) fn seed_upload(f: &fanout_mixed::Mixed) {
    for member in 0..5 {
        let node = f.node(NodeId::new(member));
        let pg = node.get_pg(f.context.id().pg_id().get()).unwrap();
        crate::clock::with_time_override(2_000, || {
            introduction::seed_upload(&pg, &mut part_template(f.context.id().pg_id()));
        });
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
}

pub(super) fn install_creation(f: &fanout_mixed::Mixed) -> ContextualCommand {
    creation(f, true).0
}

pub(super) fn creation(
    f: &fanout_mixed::Mixed,
    install: bool,
) -> (
    ContextualCommand,
    StagingOwnerRecord,
    BucketWriteReservationProof,
) {
    let mut owner = part_template(f.context.id().pg_id());
    let node = f.node(NodeId::new(4));
    let pg = node.get_pg(owner.subject.object_pg.get()).unwrap();
    let StagingTarget::UploadPart {
        upload_id,
        upload_generation,
        ..
    } = &mut owner.subject.target
    else {
        unreachable!()
    };
    *upload_generation = pg
        .get_multipart_upload(upload_id)
        .unwrap()
        .object_generation_id;
    owner.subject.payload_generation = pg
        .next_generation_id(&owner.subject.bucket, &owner.subject.key)
        .unwrap();
    owner.subject.issuer = pg.stream_allocation_issuer(NodeId::new(4)).unwrap();
    let state = pg.metadata_command_replica_state().unwrap();
    owner.subject.id.introduction = MetadataCommandId::new(
        state.cluster_epoch,
        owner.subject.object_pg,
        crate::metadata_command::MetadataCommandLogIndex::new(state.applied_log_index + 1).unwrap(),
    );
    let command = introduction::command(&owner);
    let proof = command
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap()
        .clone();
    let context =
        ContextualCommand::from_described(candidate::capture(&pg, &owner, command, false));
    let encoded = context.encode_command().unwrap();
    let copy =
        ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology())
            .unwrap();
    if install {
        complete_pending::install(&mut copy.into_submission(), &pg).unwrap();
    }
    drop(pg);
    let pg = node
        .get_pg(topology().bucket_pg_for(&proof.bucket))
        .unwrap();
    let record = pg
        .acquire_durable_bucket_write_reservation(DurableBucketWriteReservationAcquire {
            name: &proof.bucket,
            reservation_id: &proof.reservation_id,
            owner_token: &proof.owner_token,
            cluster_epoch: proof.cluster_epoch,
            operation_kind: &proof.operation_kind,
            created_at: proof.created_at,
            lease_deadline: proof.lease_deadline,
            target_context: proof.target_context.as_deref(),
        })
        .unwrap();
    assert!(proof.matches_record(&record));
    (context, owner, proof)
}

macro_rules! check_remote_contender_terminal {
    ($f:ident, $primary:ident, $drain:ident, $held:ident, $bounds:ident, $case:ident, $route:ident, $id:ident, $proofs:ident, $input:ident) => {{
        use crate::node_runtime::pg_store::{
            TerminalReservationObservation as Reservation,
            TerminalSlotRetirementObservation as Retirement,
        };
        let witness = $f.remote(NodeId::new(0)).unwrap();
        let drain = $drain
            .into_remote_terminal(&witness.client, &$held)
            .err()
            .expect("crossed primary")
            .into_writer();
        let mut terminal = drain
            .into_remote_terminal(&$primary.client, &$held)
            .unwrap_or_else(|e| panic!("{}", e.error()));
        assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
        terminal = terminal
            .into_payload()
            .err()
            .expect("cannot detach waiting request before retirement")
            .into_writer();
        let before = $f.observe();
        terminal
            .retire_remote(&$primary.client, &$held)
            .unwrap_err();
        assert_eq!(terminal.retirement(), Retirement::NoAttemptObserved);
        assert_eq!($f.observe(), before);
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let primary = Arc::downgrade(&$primary.server);
        let pg_id = $id.pg_id();
        let loss = match $case {
            "terminal-release" => Some(Kind::ProofRelease),
            "terminal-retire" => Some(Kind::MetadataCommandPendingSlotRemove),
            _ => None,
        };
        let fired = std::sync::atomic::AtomicBool::new(false);
        $primary
            .server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if matches!(
                    kind,
                    Kind::ProofRelease | Kind::MetadataCommandPendingSlotRemove
                ) {
                    primary
                        .upgrade()
                        .unwrap()
                        .test_require_window_primary_held(pg_id);
                    count.fetch_add(1, Ordering::SeqCst);
                    if loss == Some(kind) && !fired.swap(true, Ordering::SeqCst) {
                        frame.payload = rpc::encode_storage_rpc_success_response(&[0xff]);
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }
                }
            }));
        let attempts = terminal.test_attempts();
        assert!(terminal
            .release_reservation_remote(&witness.client, &$held)
            .is_err());
        assert!(terminal.retire_remote(&witness.client, &$held).is_err());
        assert_eq!(terminal.test_attempts(), attempts);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        if $case == "terminal-reconnect" {
            $held
                .borrow_complete_primary(
                    &$primary.client,
                    $id.pg_id(),
                    $id.cluster_epoch(),
                    $bounds.0,
                )
                .unwrap()
                .release_until()
                .unwrap();
            let replacement = $primary
                .client
                .open_complete_fanout_primary(&$route, deadline())
                .unwrap();
            assert!(terminal
                .release_reservation_remote(&$primary.client, &replacement)
                .is_err());
            assert!(terminal
                .retire_remote(&$primary.client, &replacement)
                .is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(terminal.test_attempts(), attempts);
            assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
            assert_eq!($f.observe(), before);
            let before_drop = $f.observe();
            drop(terminal);
            assert_eq!($f.observe(), before_drop);
            // The caller checks the waiting proof; this uncompleted contender's
            // proof must remain too, so it has a separate final assertion.
        } else {
            if matches!($case, "terminal-expired" | "terminal-budget") {
                if $case == "terminal-budget" {
                    terminal.test_limit_attempts(attempts);
                }
                let cutoff = if $case == "terminal-expired" {
                    $bounds.1
                } else {
                    crate::clock::current_time_millis()
                };
                crate::clock::with_time_and_monotonic_override(
                    cutoff,
                    crate::clock::monotonic_time_millis(),
                    || {
                        assert!(terminal
                            .release_reservation_remote(&$primary.client, &$held)
                            .is_err());
                        assert!(terminal.retire_remote(&$primary.client, &$held).is_err());
                    },
                );
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                assert_eq!(terminal.reservation(), Reservation::NoAttemptObserved);
                assert_eq!(terminal.retirement(), Retirement::NoAttemptObserved);
                assert_eq!(terminal.test_attempts(), attempts);
                assert_eq!($f.observe(), before);
                terminal.test_limit_attempts(usize::MAX); // owner-test restoration only
            }
            if $case == "terminal-release" {
                terminal
                    .release_reservation_remote(&$primary.client, &$held)
                    .unwrap_err();
                assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
                assert_eq!(reservations(&$f, &$proofs[0].bucket), $proofs);
                let changed = $f.observe();
                let sent = calls.load(Ordering::SeqCst);
                assert_eq!(
                    sent, 1,
                    "the proof-release response was actually intercepted"
                );
                assert!(crate::clock::with_time_override($bounds.1, || terminal
                    .release_reservation_remote(&$primary.client, &$held))
                .is_err());
                assert_eq!(calls.load(Ordering::SeqCst), sent);
                assert_eq!(terminal.reservation(), Reservation::Unconfirmed);
                assert_eq!($f.observe(), changed);
                terminal
                    .retire_remote(&$primary.client, &$held)
                    .unwrap_err();
                assert_eq!(terminal.retirement(), Retirement::NoAttemptObserved);
            }
            let bucket_changes = || {
                let node = $f.node($primary.node);
                let pg = node
                    .get_pg(topology().bucket_pg_for(&$proofs[0].bucket))
                    .unwrap();
                pg.conn.total_changes()
            };
            let changes = bucket_changes();
            terminal
                .release_reservation_remote(&$primary.client, &$held)
                .unwrap();
            if $case == "terminal-release" {
                assert_eq!(
                    bucket_changes(),
                    changes,
                    "lost-release reply retry does not delete again"
                );
            }
            assert_eq!(terminal.reservation(), Reservation::Released);
            assert_eq!(reservations(&$f, &$proofs[0].bucket), $proofs);
            let attempts = terminal.test_attempts();
            let sent = calls.load(Ordering::SeqCst);
            terminal
                .release_reservation_remote(&$primary.client, &$held)
                .unwrap();
            assert_eq!(terminal.test_attempts(), attempts);
            assert_eq!(calls.load(Ordering::SeqCst), sent);
            if $case == "terminal-retire" {
                terminal
                    .retire_remote(&$primary.client, &$held)
                    .unwrap_err();
                assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
                terminal = terminal
                    .into_payload()
                    .err()
                    .expect("unconfirmed slot removal retains waiting payload")
                    .into_writer();
                let changed = $f.observe();
                let sent = calls.load(Ordering::SeqCst);
                assert!(crate::clock::with_time_override($bounds.1, || terminal
                    .retire_remote(&$primary.client, &$held))
                .is_err());
                assert_eq!(terminal.retirement(), Retirement::Unconfirmed);
                assert_eq!(calls.load(Ordering::SeqCst), sent);
                terminal.retire_remote(&$primary.client, &$held).unwrap();
                assert_eq!(
                    $f.observe(),
                    changed,
                    "exact retirement retry is a SQL no-op"
                );
            } else {
                terminal.retire_remote(&$primary.client, &$held).unwrap();
            }
            assert_eq!(terminal.retirement(), Retirement::Retired);
            assert_eq!(
                calls.load(Ordering::SeqCst),
                2 + usize::from(matches!($case, "terminal-release" | "terminal-retire")),
                "one release and one retirement, plus only the explicit lost-reply retry"
            );
            {
                let node = $f.node($primary.node);
                let pg = node.get_pg($id.pg_id().get()).unwrap();
                let slots: u64 = pg
                    .conn
                    .query_row(
                        "SELECT count(*) FROM metadata_command_pending_slot",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(slots, 0, "only exact pending slot has retired");
            }
            let attempts = terminal.test_attempts();
            let sent = calls.load(Ordering::SeqCst);
            let after = $f.observe();
            terminal.retire_remote(&$primary.client, &$held).unwrap();
            assert_eq!(terminal.test_attempts(), attempts);
            assert_eq!(calls.load(Ordering::SeqCst), sent);
            'refresh: {
                let mut ready = terminal
                    .into_payload()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(ready.test_terminal_bounds(), $bounds);
                assert_eq!(ready.test_attempts(), attempts);
                if $case == "terminal-successor" {
                    let next = {
                        let node = $f.node($primary.node);
                        let pg = node.get_pg($id.pg_id().get()).unwrap();
                        let command = complete_node_startup::next(&pg, $id.cluster_epoch());
                        let next = command.id();
                        complete_pending::install(&mut command.into_submission(), &pg).unwrap();
                        next
                    };
                    let reads = Arc::new(AtomicUsize::new(0));
                    let counter = Arc::clone(&reads);
                    $primary.server.set_response_frame_test_hook(Arc::new(move |_, _| {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }));
                    let before = $f.observe();
                    for _ in 0..2 {
                        let failure = ready.inspect_contender_remote(&$primary.client, &$held)
                            .err().expect("post-drain capture must fail before RPC");
                        assert!(failure.error().to_string().contains("must reinspect the winner"));
                        ready = failure.into_writer();
                        assert_eq!(ready.test_attempts(), attempts);
                        assert_eq!(ready.test_terminal_bounds(), $bounds);
                        assert_eq!(reads.load(Ordering::SeqCst), 0);
                    }
                    ready = ready.inspect_remote(&$primary.client, &$held).err()
                        .expect("successor prevents settled winner inspection").into_writer();
                    let sent = reads.load(Ordering::SeqCst);
                    assert!(sent > 0, "exercise real remote reinspection failure");
                    let failure = ready.inspect_contender_remote(&$primary.client, &$held)
                        .err().expect("failed reinspection cannot unlock another drain");
                    assert!(failure.error().to_string().contains("must reinspect the winner"));
                    assert_eq!(failure.into_writer().test_attempts(), attempts + 1);
                    assert_eq!(reads.load(Ordering::SeqCst), sent);
                    assert_eq!($f.observe(), before);
                    let node = $f.node($primary.node);
                    let pg = node.get_pg($id.pg_id().get()).unwrap();
                    let slot: (u64, bool) = pg.conn.query_row(
                        "SELECT log_index, publication_started FROM metadata_command_pending_slot",
                        [], |row| Ok((row.get(0)?, row.get(1)?)),
                    ).unwrap();
                    assert_eq!(slot, (next.log_index().get(), false));
                    break 'refresh;
                }
                let previous = ready.test_refresh_evidence();
                assert!(previous.0.applied_log_index < $id.log_index().get());
                let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
                for peer in [$primary, witness] {
                    let seen = Arc::clone(&seen);
                    let primary = Arc::downgrade(&$primary.server);
                    let is_primary = peer.node == $primary.node;
                    let case = $case.to_owned();
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind != Kind::MetadataCommandReplicaState {
                                return;
                            }
                            primary
                                .upgrade()
                                .unwrap()
                                .test_require_window_primary_held(pg_id);
                            let mut bytes =
                                rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .unwrap()
                                    .to_vec();
                            let offset = if is_primary { 4 } else { 0 };
                            let request = rpc::complete_settled_prefix::decode_request(
                                &bytes
                                    [offset..offset + rpc::complete_settled_prefix::REQUEST_BYTES],
                            )
                            .unwrap();
                            seen.lock()
                                .unwrap()
                                .push((is_primary, request.deadline.portable_wall_valid_until_ms));
                            if case == "terminal-refresh-malformed" && is_primary {
                                bytes = vec![0xff];
                            } else if case == "terminal-refresh-disagreement" && !is_primary {
                                let mut prefix =
                                    rpc::complete_settled_prefix::decode_response(&bytes, request)
                                        .unwrap();
                                prefix.applied_log_index -= 1;
                                bytes =
                                    rpc::complete_settled_prefix::encode_response(request, prefix);
                            }
                            frame.payload = rpc::encode_storage_rpc_success_response(&bytes);
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }));
                }
                if $case == "terminal-refresh-reconnect" {
                    $held
                        .borrow_complete_primary(
                            &$primary.client,
                            $id.pg_id(),
                            $id.cluster_epoch(),
                            $bounds.0,
                        )
                        .unwrap()
                        .release_until()
                        .unwrap();
                    let replacement = $primary
                        .client
                        .open_complete_fanout_primary(&$route, deadline())
                        .unwrap();
                    let ready = ready
                        .inspect_remote(&$primary.client, &replacement)
                        .err()
                        .expect("refresh cannot replace the original held session")
                        .into_writer();
                    assert_eq!(ready.test_refresh_evidence(), previous);
                    assert_eq!(ready.test_terminal_bounds(), $bounds);
                    assert!(
                        seen.lock().unwrap().is_empty(),
                        "reconnect rejection precedes witness/primary inspection"
                    );
                    drop(ready);
                    assert_eq!($f.observe(), after);
                    break 'refresh;
                }
                if matches!(
                    $case,
                    "terminal-refresh-expired"
                        | "terminal-refresh-budget"
                        | "terminal-refresh-malformed"
                        | "terminal-refresh-disagreement"
                ) {
                    let before_attempt = ready.test_attempts();
                    if $case == "terminal-refresh-budget" {
                        ready.test_limit_attempts(before_attempt);
                    }
                    let failed = if $case == "terminal-refresh-expired" {
                        crate::clock::with_time_override($bounds.1, || {
                            ready.inspect_remote(&$primary.client, &$held)
                        })
                    } else {
                        ready.inspect_remote(&$primary.client, &$held)
                    };
                    ready = failed
                        .err()
                        .expect("refresh fault must retain the original owner")
                        .into_writer();
                    assert_eq!(
                        ready.test_refresh_evidence(),
                        previous,
                        "failed refresh cannot install a new observation"
                    );
                    assert_eq!(ready.test_terminal_bounds(), $bounds);
                    assert_eq!($f.observe(), after);
                    if matches!(
                        $case,
                        "terminal-refresh-expired" | "terminal-refresh-budget"
                    ) {
                        assert!(
                            seen.lock().unwrap().is_empty(),
                            "expired/budget rejection before transport"
                        );
                    }
                    ready.test_limit_attempts(usize::MAX);
                    // Keep observing exact cutoff bytes on the successful retry.
                    for peer in [$primary, witness] {
                        let seen = Arc::clone(&seen);
                        let is_primary = peer.node == $primary.node;
                        peer.server
                            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                if kind == Kind::MetadataCommandReplicaState {
                                    let bytes =
                                        rpc::decode_storage_rpc_response_payload(&frame.payload)
                                            .unwrap()
                                            .unwrap();
                                    let offset = if is_primary { 4 } else { 0 };
                                    let request = rpc::complete_settled_prefix::decode_request(
                                        &bytes[offset
                                            ..offset + rpc::complete_settled_prefix::REQUEST_BYTES],
                                    )
                                    .unwrap();
                                    seen.lock().unwrap().push((
                                        is_primary,
                                        request.deadline.portable_wall_valid_until_ms,
                                    ));
                                }
                            }));
                    }
                }
                let attempts = ready.test_attempts();
                let inspected = crate::clock::with_time_and_monotonic_override(
                    crate::clock::current_time_millis() + 100,
                    crate::clock::monotonic_time_millis(),
                    || ready.inspect_remote(&$primary.client, &$held),
                )
                .unwrap_or_else(|e| panic!("refresh {}: {}", $case, e.error()));
                assert_eq!(inspected.test_attempts(), attempts + 1);
                assert_eq!(inspected.test_terminal_bounds(), $bounds);
                assert!(
                    inspected.auth_snapshot().existing_etag.is_none(),
                    "another key's creation is not this PUT's winner"
                );
                let refreshed = inspected.test_refresh_evidence();
                assert_eq!(refreshed.0.applied_log_index, $id.log_index().get());
                assert_eq!(
                    (refreshed.1, refreshed.2, refreshed.3),
                    (previous.1, previous.2, previous.3)
                );
                let observed = seen.lock().unwrap();
                assert!(observed.iter().any(|(primary, _)| *primary));
                assert!(observed.iter().any(|(primary, _)| !primary));
                assert!(
                    observed.iter().all(|(_, cutoff)| *cutoff <= $bounds.1),
                    "neither participant may receive renewed authority"
                );
                let prepared = inspected
                    .prepare_terminal_remote(&$primary.client, &$held, &$input)
                    .unwrap_or_else(|e| panic!("post-refresh preparation: {}", e.error()));
                assert_eq!(prepared.id().log_index().get(), $id.log_index().get() + 1);
                drop(prepared);
                assert_eq!($f.observe(), after, "Drop must not release waiting custody");
            }
        }
    }};
}

#[test]
fn staging_direct_contender_remote_refresh_unix_tls_preserves_authority_and_failed_observations() {
    for case in [
        "terminal-refresh-malformed",
        "terminal-refresh-disagreement",
        "terminal-refresh-expired",
        "terminal-refresh-budget",
        "terminal-refresh-reconnect",
    ] {
        super::encrypted_request_case(false, Some(case));
    }
}

#[test]
fn staging_direct_contender_remote_terminal_unix_tls_releases_exact_proof_and_slot() {
    for case in [
        "terminal-none",
        "terminal-release",
        "terminal-retire",
        "terminal-expired",
        "terminal-budget",
        "terminal-reconnect",
    ] {
        super::encrypted_request_case(false, Some(case));
    }
}

#[test]
fn staging_direct_contender_remote_unix_tls_requires_winner_before_successor_capture() {
    super::encrypted_request_case(false, Some("terminal-successor"));
}
