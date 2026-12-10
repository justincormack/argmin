// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn fixture() -> (
    ClusterControlSnapshot,
    ClusterControlSnapshot,
    RetirePeeringMarkerAuthorization,
) {
    let (pending, ack, reporter, pg) =
        ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let acknowledged = pending
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(ack))
        .unwrap()
        .into_snapshot();
    let receipt = PeeringRetirementReceiptQuery {
        pg,
        source: ack.identity.source,
        successor: ack.identity.successor,
        prefix: ack.identity.prefix,
    };
    let prune = super::super::tests::prune_input(&acknowledged, receipt, ack.accepted_at_ms + 1);
    let (authorized, changed) = prune.apply(&acknowledged).unwrap();
    assert!(changed);
    let node = authorized.node(reporter).unwrap();
    let command = RetirePeeringMarkerAuthorization {
        receipt,
        prune_sha256: checksum::sha256::digest(&prune.encode()),
        access_epoch: authorized.cluster_epoch(),
        authority: authorized.authority_incarnation,
        reporter_incarnation: node.node_incarnation(),
        endpoint_sha256: checksum::sha256::digest(node.endpoint().as_bytes()),
        accepted_at_ms: ack.accepted_at_ms + 2,
        valid_until_ms: ack.valid_until_ms,
    };
    (acknowledged, authorized, command)
}

#[test]
fn peering_receipt_completion_is_exact_and_replays_after_history_and_lease_loss() {
    let (acknowledged, authorized, command) = fixture();
    let receipt = command.receipt;
    let source_epoch = receipt.source.pending().cluster_epoch();
    let reporter = receipt.source.reporting_node_id();
    let bytes = command.encode();
    assert!(PeeringCompletionTrial::prepare(&acknowledged, command).is_err());
    let crossed = [
        RetirePeeringMarkerAuthorization {
            prune_sha256: [0x11; 32],
            ..command
        },
        RetirePeeringMarkerAuthorization {
            reporter_incarnation: command.reporter_incarnation + 1,
            ..command
        },
        RetirePeeringMarkerAuthorization {
            endpoint_sha256: [0x11; 32],
            ..command
        },
        RetirePeeringMarkerAuthorization {
            authority: AuthorityIncarnation::new(command.authority.get() + 1).unwrap(),
            ..command
        },
        RetirePeeringMarkerAuthorization {
            access_epoch: source_epoch,
            ..command
        },
        RetirePeeringMarkerAuthorization {
            accepted_at_ms: command.valid_until_ms,
            ..command
        },
        RetirePeeringMarkerAuthorization {
            accepted_at_ms: command.accepted_at_ms - 2,
            ..command
        },
        RetirePeeringMarkerAuthorization {
            valid_until_ms: authorized
                .node(reporter)
                .unwrap()
                .lease_deadline_ms()
                .unwrap(),
            ..command
        },
    ];
    for bad in crossed {
        assert!(
            PeeringCompletionTrial::prepare(&authorized, bad).is_err(),
            "{bad:?}"
        );
    }
    let mut damaged = authorized.clone();
    damaged
        .history
        .retain(|entry| entry.cluster_epoch() != source_epoch);
    assert!(PeeringCompletionTrial::prepare(&damaged, command).is_err());
    let mut damaged = authorized.clone();
    damaged
        .nodes
        .get_mut(&reporter)
        .unwrap()
        .pg_observations
        .get_mut(&receipt.pg)
        .unwrap()
        .pending_metadata_command = Some(receipt.source.pending());
    assert!(PeeringCompletionTrial::prepare(&damaged, command).is_err());

    let mut trial = PeeringCompletionTrial::prepare(&authorized, command).unwrap();
    assert!(authorized.test_authorizes_peering_marker_deletion(receipt));
    assert!(!trial.retains_active_authorization(receipt));
    assert!(trial.completed(receipt, command.prune_sha256));
    assert!(!trial.pins_route(source_epoch, receipt.pg));
    assert!(!trial.pins_route(receipt.successor.cluster_epoch(), receipt.pg));
    assert_eq!(
        trial.snapshot.max_committed_timestamp_ms(),
        Some(command.accepted_at_ms)
    );
    trial.snapshot.history.clear();
    trial
        .snapshot
        .nodes
        .get_mut(&reporter)
        .unwrap()
        .lease_deadline_ms = None;
    trial
        .snapshot
        .record_committed_timestamp(command.valid_until_ms + 1);
    let after = trial.clone();
    assert!(!trial.replay(&bytes).unwrap());
    for bad in crossed
        .into_iter()
        .chain([RetirePeeringMarkerAuthorization {
            accepted_at_ms: command.accepted_at_ms + 1,
            ..command
        }])
    {
        assert!(trial.replay(&bad.encode()).is_err());
    }
    assert_eq!(trial, after);
}

// Supply an already-authorized later retirement with the same valid route
// layout. This isolates the completion transition from acknowledgement/prune.
fn install_later_authorization(
    trial: &mut PeeringCompletionTrial,
    template: RecordedRetirement,
    reporter: NodeId,
) -> RetirePeeringMarkerAuthorization {
    let snapshot = &mut trial.snapshot;
    let source_epoch = ClusterEpoch::new(snapshot.cluster_epoch.get() + 1).unwrap();
    let destination = ClusterEpoch::new(source_epoch.get() + 1).unwrap();
    let pg = template.identity.pg;
    let mut history = snapshot.clone();
    history.cluster_epoch = source_epoch;
    let route = history.pgs.get_mut(&pg).unwrap();
    route.state = PgState::Active;
    route.active_primary = Some(reporter);
    snapshot
        .history
        .push(ClusterMapHistoryRecord::from_snapshot(&history));
    snapshot.cluster_epoch = destination;
    let now = snapshot.max_committed_timestamp_ms().unwrap() + 1;
    let node = snapshot.nodes.get_mut(&reporter).unwrap();
    node.last_observed_epoch = Some(destination);
    node.last_heartbeat_ms = Some(now);
    node.lease_deadline_ms = Some(now + 5000);
    let source = PendingMetadataCommandRecovery::new(
        reporter,
        PendingMetadataCommandObservation::new(source_epoch, NonZeroU64::MIN, 51, [0x51; 32]),
    );
    let successor =
        PendingMetadataCommandObservation::new(destination, NonZeroU64::MIN, 55, [0x55; 32]);
    let hash = crate::metadata_command::metadata_command_log_hash(
        destination,
        pg,
        crate::metadata_command::MetadataCommandLogIndex::new(1).unwrap(),
        0,
        55,
    );
    let prefix = PgMetadataProof::current(1, hash.value(), 44);
    let prune_sha256 = [0x4a; 32];
    let entry = RecordedRetirement {
        identity: RetirementIdentity {
            source,
            successor,
            prefix,
            ..template.identity
        },
        phase: RetirementLedgerPhase::MarkerDeletionAuthorized {
            prune_command_sha256: prune_sha256,
        },
        ..template
    };
    snapshot
        .peering_retirement_acknowledgements
        .0
        .insert(pg, entry);
    RetirePeeringMarkerAuthorization {
        receipt: PeeringRetirementReceiptQuery {
            pg,
            source,
            successor,
            prefix,
        },
        prune_sha256,
        access_epoch: destination,
        authority: snapshot.authority_incarnation,
        reporter_incarnation: node.node_incarnation(),
        endpoint_sha256: checksum::sha256::digest(node.endpoint().as_bytes()),
        accepted_at_ms: now,
        valid_until_ms: now + 500,
    }
}

#[test]
fn peering_receipt_completion_rotates_only_the_same_reporter_and_preserves_new_work() {
    let (_, authorized, first) = fixture();
    let pg = first.receipt.pg;
    let reporter = first.receipt.source.reporting_node_id();
    let another = authorized
        .pg(pg)
        .unwrap()
        .acting_set()
        .iter()
        .copied()
        .find(|node| *node != reporter)
        .unwrap();
    let template = authorized.peering_retirement_acknowledgements.0[&pg];
    let mut trial = PeeringCompletionTrial::prepare(&authorized, first).unwrap();
    let second = install_later_authorization(&mut trial, template, another);
    let live = trial.clone();
    assert!(!trial.replay(&first.encode()).unwrap());
    assert_eq!(
        trial, live,
        "old replay must not touch the new live authorization"
    );
    assert!(trial.replay(&second.encode()).unwrap());
    assert!(trial.completed(first.receipt, first.prune_sha256));
    let third = install_later_authorization(&mut trial, template, reporter);
    assert!(trial.replay(&third.encode()).unwrap());
    assert!(!trial.completed(first.receipt, first.prune_sha256));
    assert!(trial.completed(second.receipt, second.prune_sha256));
    assert!(trial.completed(third.receipt, third.prune_sha256));
    assert_eq!(trial.ledger.terminal.len(), 2);
    assert_eq!(trial.ledger.retired_source_epochs.len(), 1);
    assert_eq!(
        trial.ledger.retired_source_epochs[&pg],
        third.receipt.source.pending().cluster_epoch()
    );
    let rotated = trial.clone();
    assert!(trial.replay(&first.encode()).is_err());
    assert!(!trial.replay(&second.encode()).unwrap());
    assert_eq!(trial, rotated);
}

fn heartbeat(
    snapshot: &ClusterControlSnapshot,
    node: NodeId,
    observed_epoch: ClusterEpoch,
    observation: NodePgHeartbeatObservation,
) -> NodeHeartbeat {
    let process = snapshot.node(node).unwrap();
    NodeHeartbeat::test_fixture(
        node,
        process.node_incarnation(),
        process.endpoint().to_owned(),
        observed_epoch,
        MAX_HEARTBEAT_LEASE_MS,
        Default::default(),
        vec![observation],
    )
}

#[test]
fn peering_receipt_completion_fences_stale_reports_even_if_sparse_history_rebinds_the_reporter() {
    let (_, authorized, command) = fixture();
    let receipt = command.receipt;
    let pg = receipt.pg;
    let source = receipt.source.pending();
    let source_epoch = source.cluster_epoch();
    let reporter = receipt.source.reporting_node_id();
    let mut trial = PeeringCompletionTrial::prepare(&authorized, command).unwrap();
    let current = trial.snapshot.cluster_epoch();
    let renamed_reporter = {
        let route = trial.snapshot.pgs.get_mut(&pg).unwrap();
        let another = *route
            .acting_set()
            .iter()
            .find(|&&node| node != reporter)
            .unwrap();
        route.state = PgState::Active;
        route.active_primary = Some(another);
        route.active_metadata_proof = Some(receipt.prefix);
        route.active_metadata_proof_epoch = Some(current);
        route.active_metadata_log_epoch = Some(current);
        another
    };
    // Retain only the source epoch marker, not its exact PG route. Ordinary
    // route reconstruction can now use the current Active primary.
    trial
        .snapshot
        .history
        .retain(|entry| entry.cluster_epoch() == source_epoch);
    trial.snapshot.history[0].pgs.clear();
    assert_eq!(
        trial
            .snapshot
            .reconstructed_pg_route_at_epoch(pg, source_epoch)
            .unwrap()
            .primary_node_id(),
        renamed_reporter
    );

    let now = command.accepted_at_ms + 1;
    let observation = NodePgHeartbeatObservation {
        pg_id: pg,
        state: PgState::Active,
        metadata_proof: receipt.prefix,
        metadata_log_epoch: current,
        pending_metadata_command: Some(source),
    };
    let would_rebind = heartbeat(&trial.snapshot, renamed_reporter, current, observation);
    let lease_deadline_ms = trial
        .snapshot
        .heartbeat_lease_deadline(
            renamed_reporter,
            now,
            would_rebind.requested_lease_duration_ms,
        )
        .unwrap();
    let unguarded = trial
        .snapshot
        .apply_control_plane_command(ControlPlaneCommand::RecordNodeHeartbeat {
            heartbeat: would_rebind,
            heartbeat_at_ms: now,
            lease_deadline_ms,
            lease_horizon_authority: None,
        })
        .unwrap()
        .into_snapshot();
    assert_eq!(
        unguarded
            .pending_metadata_command_recovery_for_pg(unguarded.pg(pg).unwrap())
            .unwrap(),
        Some(PendingMetadataCommandRecovery::new(
            renamed_reporter,
            source
        )),
        "the ordinary path must demonstrate the route-rebinding gap",
    );

    let crossed = PendingMetadataCommandObservation::new(
        source_epoch,
        NonZeroU64::new(source.log_index()).unwrap(),
        source.command_checksum(),
        [0xa5; 32],
    );
    let before = trial.clone();
    for node in [reporter, renamed_reporter] {
        for observed in [source_epoch, current] {
            for pending in [source, crossed] {
                let mut report = heartbeat(
                    &trial.snapshot,
                    node,
                    observed,
                    NodePgHeartbeatObservation {
                        pending_metadata_command: Some(pending),
                        ..observation
                    },
                );
                // A restarted process cannot reset a PG-wide fence.
                report.node_incarnation += 1;
                assert!(matches!(
                    trial.apply_heartbeat(report, now),
                    Err(ControlPlaneError::PeeringRetirementRejected { reason })
                        if reason.contains("retired through epoch")
                ));
                assert_eq!(trial, before);
            }
        }
    }
    // Discovery also fails closed on an inconsistent retained observation,
    // before treating the reconstructed route as recovery authority.
    let mut damaged = trial.clone();
    damaged.snapshot = unguarded;
    assert!(matches!(
        damaged.pending_recovery(pg),
        Err(ControlPlaneError::PeeringRetirementRejected { reason })
            if reason.contains("retired through epoch")
    ));
    assert!(trial.pending_recovery(pg).unwrap().is_none());

    // A genuine absence is still accepted, then a new command from the
    // current primary can enter ordinary recovery unchanged.
    let absent = heartbeat(
        &trial.snapshot,
        renamed_reporter,
        current,
        NodePgHeartbeatObservation {
            pending_metadata_command: None,
            ..observation
        },
    );
    trial.apply_heartbeat(absent, now).unwrap();
    assert!(trial.pending_recovery(pg).unwrap().is_none());
    let new = receipt.successor;
    let new_report = heartbeat(
        &trial.snapshot,
        renamed_reporter,
        current,
        NodePgHeartbeatObservation {
            pending_metadata_command: Some(new),
            ..observation
        },
    );
    trial.apply_heartbeat(new_report, now + 1).unwrap();
    assert_eq!(
        trial.pending_recovery(pg).unwrap(),
        Some(PendingMetadataCommandRecovery::new(renamed_reporter, new))
    );
}

#[test]
fn peering_receipt_completion_fence_survives_receipt_loss_and_is_pg_scoped() {
    let (_, authorized, command) = fixture();
    let pg = command.receipt.pg;
    let source = command.receipt.source.pending();
    let source_epoch = source.cluster_epoch();
    let node = command.receipt.source.reporting_node_id();
    let mut trial = PeeringCompletionTrial::prepare(&authorized, command).unwrap();
    // Model loss of the replay receipt separately. This is not permission
    // to collect it: the admission fence must not depend on its retention.
    trial.ledger.terminal.clear();
    let other_pg = PgId::new(pg.get() + 1);
    let history = &mut trial.snapshot.history[0];
    let mut other = trial.snapshot.pgs[&pg].clone();
    other.pg_id = other_pg;
    other.state = PgState::Active;
    other.active_primary = Some(node);
    history.pgs.push(HistoricalPgRouteRecord::from(&other));
    trial.snapshot.pgs.insert(other_pg, other);
    let observation = NodePgHeartbeatObservation {
        pg_id: pg,
        state: PgState::Peering,
        metadata_proof: PgMetadataProof::current(source.log_index(), 23, 42),
        metadata_log_epoch: source_epoch,
        pending_metadata_command: Some(source),
    };
    let now = command.accepted_at_ms + 1;
    let blocked = heartbeat(&trial.snapshot, node, source_epoch, observation);
    assert!(matches!(trial.apply_heartbeat(blocked, now),
        Err(ControlPlaneError::PeeringRetirementRejected { reason })
            if reason.contains("retired through epoch")
    ));
    let unrelated = heartbeat(
        &trial.snapshot,
        node,
        source_epoch,
        NodePgHeartbeatObservation {
            pg_id: other_pg,
            ..observation
        },
    );
    trial.apply_heartbeat(unrelated, now).unwrap();
    assert_eq!(
        trial.pending_recovery(other_pg).unwrap(),
        Some(PendingMetadataCommandRecovery::new(node, source))
    );
}

#[test]
fn peering_receipt_completion_snapshot_v1_is_exact_and_rejects_damaged_carriers() {
    let frozen = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_terminal_cptx_v1_state_v35_cptl_v1.hex"
    ));
    let command_bytes = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_retirement_completion_input_v1.hex"
    ));
    let command = RetirePeeringMarkerAuthorization::decode(&command_bytes).unwrap();
    let mut restored = PeeringCompletionTrial::restore_candidate_snapshot(&frozen).unwrap();
    assert_eq!(restored.encode_candidate_snapshot().unwrap(), frozen);
    assert!(restored.completed(command.receipt, command.prune_sha256));
    assert!(!restored.replay(&command_bytes).unwrap());
    assert!(crate::control_plane_command::decode_control_plane_snapshot(&frozen).is_err());
    for end in 0..frozen.len() {
        assert!(PeeringCompletionTrial::restore_candidate_snapshot(&frozen[..end]).is_err());
    }
    let mut corrupt = frozen.clone();
    *corrupt.last_mut().unwrap() ^= 1;
    assert!(PeeringCompletionTrial::restore_candidate_snapshot(&corrupt)
        .unwrap_err()
        .to_string()
        .contains("terminal Peering snapshot checksum"));

    let (base, ledger) = snapshot::open(&frozen).unwrap();
    let reseal = |ledger: &[u8]| snapshot::seal(base, ledger).unwrap();
    let mut excessive = ledger.to_vec();
    excessive[6..10].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(
        PeeringCompletionTrial::restore_candidate_snapshot(&reseal(&excessive))
            .unwrap_err()
            .to_string()
            .contains("terminal Peering ledger row count or length")
    );
    let mut duplicate_floor = ledger.to_vec();
    duplicate_floor[6..10].copy_from_slice(&2u32.to_be_bytes());
    duplicate_floor.splice(26..26, ledger[14..26].iter().copied());
    assert!(
        PeeringCompletionTrial::restore_candidate_snapshot(&reseal(&duplicate_floor))
            .unwrap_err()
            .to_string()
            .contains("terminal Peering floor order or subject")
    );
    for (offset, replacement, diagnostic) in [
        (
            14,
            u32::MAX.to_be_bytes().to_vec(),
            "terminal Peering floor order or subject",
        ),
        (
            18,
            6u64.to_be_bytes().to_vec(),
            "terminal Peering floor order or subject",
        ),
        (26, 4u32.to_be_bytes().to_vec(), "successor prefix"),
        (
            30,
            u32::MAX.to_be_bytes().to_vec(),
            "terminal Peering receipt order or subject",
        ),
    ] {
        let mut crossed = ledger.to_vec();
        crossed[offset..offset + replacement.len()].copy_from_slice(&replacement);
        assert!(
            PeeringCompletionTrial::restore_candidate_snapshot(&reseal(&crossed))
                .unwrap_err()
                .to_string()
                .contains(diagnostic)
        );
    }
    let mut no_floor = ledger[..14].to_vec();
    no_floor[6..10].copy_from_slice(&0u32.to_be_bytes());
    no_floor.extend_from_slice(&ledger[26..]);
    assert!(PeeringCompletionTrial::restore_candidate_snapshot(&reseal(&no_floor)).is_err());
}

#[test]
fn peering_receipt_completion_snapshot_fences_canonical_stale_reports_on_restore() {
    use crate::control_plane_command::{
        decode_cptx_historical_snapshot as decode_control_plane_snapshot,
        encode_cptx_historical_snapshot as encode_control_plane_snapshot,
    };
    let (acknowledged, authorized, command) = fixture();
    let source = command.receipt.source.pending();
    let reporter = command.receipt.source.reporting_node_id();
    let pg = command.receipt.pg;
    let mut trial = PeeringCompletionTrial::prepare(&authorized, command).unwrap();
    let mut stale = trial.snapshot.clone();
    stale
        .nodes
        .get_mut(&reporter)
        .unwrap()
        .pg_observations
        .get_mut(&pg)
        .unwrap()
        .pending_metadata_command = Some(source);
    let terminal = trial.encode_terminal_ledger().unwrap();
    let base = encode_control_plane_snapshot(&stale).unwrap();
    let ordinarily_restored = decode_control_plane_snapshot(&base).unwrap();
    assert_eq!(
        ordinarily_restored
            .pending_metadata_command_recovery_for_pg(ordinarily_restored.pg(pg).unwrap())
            .unwrap(),
        Some(command.receipt.source),
        "the base snapshot alone must accept the stale report",
    );
    assert!(PeeringCompletionTrial::restore_candidate_snapshot(
        &snapshot::seal(&base, &terminal).unwrap()
    )
    .unwrap_err()
    .to_string()
    .contains("retired through epoch"));

    for live in [acknowledged, authorized] {
        let base = encode_control_plane_snapshot(&live).unwrap();
        decode_control_plane_snapshot(&base).unwrap();
        assert!(PeeringCompletionTrial::restore_candidate_snapshot(
            &snapshot::seal(&base, &terminal).unwrap()
        )
        .unwrap_err()
        .to_string()
        .contains("live Peering retirement authorization crosses terminal floor"));
    }
    trial.snapshot.history.clear();
    let exact = trial.encode_candidate_snapshot().unwrap();
    let mut restored = PeeringCompletionTrial::restore_candidate_snapshot(&exact).unwrap();
    assert!(restored.snapshot.history.is_empty());
    assert!(restored.completed(command.receipt, command.prune_sha256));
    assert!(!restored.replay(&command.encode()).unwrap());
    assert_eq!(restored.encode_candidate_snapshot().unwrap(), exact);

    trial.ledger.terminal.clear();
    let restored = PeeringCompletionTrial::restore_candidate_snapshot(
        &trial.encode_candidate_snapshot().unwrap(),
    )
    .unwrap();
    assert!(!restored.completed(command.receipt, command.prune_sha256));
    assert_eq!(
        restored.ledger.retired_source_epochs[&pg],
        source.cluster_epoch()
    );
}

#[test]
fn peering_receipt_completion_v36_ordinary_snapshot_is_exact() {
    use crate::control_plane_command::{
        decode_control_plane_snapshot, encode_control_plane_snapshot,
    };
    let v36 = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/state_v36_cptl_v1_snapshot_v1_terminal_candidate.hex"
    ));
    let mut trial = PeeringCompletionTrial::restore_v36_trial(&v36).unwrap();
    assert_eq!(trial.encode_v36_trial().unwrap(), v36);
    let command = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_retirement_completion_input_v1.hex"
    ));
    assert!(!trial.replay(&command).unwrap());
    decode_control_plane_snapshot(&v36).unwrap();
    let v35 = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/state_v35_cpts_v4_snapshot_v1_acknowledged.hex"
    ));
    assert!(matches!(decode_control_plane_snapshot(&v35),
        Err(ControlPlaneError::Parse { message, .. })
            if message == "unsupported control-plane state version 35"
    ));

    let (_, authorized, command) = fixture();
    let trial = PeeringCompletionTrial::prepare(&authorized, command).unwrap();
    let bytes = trial.encode_v36_trial().unwrap();
    let mut restored = decode_control_plane_snapshot(&bytes).unwrap();
    let receipt = command.receipt;
    let reporter = receipt.source.reporting_node_id();
    let source = receipt.source.pending();
    let pg = receipt.pg;
    let report = NodePgHeartbeatObservation {
        pg_id: pg,
        state: PgState::Peering,
        metadata_proof: receipt.prefix,
        metadata_log_epoch: receipt.successor.cluster_epoch(),
        pending_metadata_command: Some(source),
    };
    let now = command.accepted_at_ms + 1;
    let heartbeat = heartbeat(&restored, reporter, restored.cluster_epoch(), report);
    let lease_deadline_ms = restored
        .heartbeat_lease_deadline(reporter, now, heartbeat.requested_lease_duration_ms)
        .unwrap();
    assert!(
        matches!(restored.apply_control_plane_command(ControlPlaneCommand::RecordNodeHeartbeat {
            heartbeat, heartbeat_at_ms: now, lease_deadline_ms, lease_horizon_authority: None,
        }), Err(ControlPlaneError::PeeringRetirementRejected { reason })
            if reason.contains("retired through epoch")
        )
    );
    restored
        .nodes
        .get_mut(&reporter)
        .unwrap()
        .pg_observations
        .get_mut(&pg)
        .unwrap()
        .pending_metadata_command = Some(source);
    assert!(
        matches!(restored.pending_metadata_command_recovery_for_pg(restored.pg(pg).unwrap()),
            Err(ControlPlaneError::PeeringRetirementRejected { reason })
                if reason.contains("retired through epoch")
        )
    );
    let stale = encode_control_plane_snapshot(&restored).unwrap();
    assert!(matches!(PeeringCompletionTrial::restore_v36_trial(&stale),
        Err(ControlPlaneError::Parse { message, .. }) if message.contains("retired through epoch")
    ));
}
