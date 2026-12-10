// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

impl ClusterControlSnapshot {
    pub(crate) fn test_peering_retirement_raft_fixture(
    ) -> (Self, AcknowledgePeeringRetirement, NodeId, PgId) {
        let (mut snapshot, command, _) = fixture();
        let pg = command.identity.pg;
        let primary = command.identity.source.reporting_node_id();
        snapshot.max_committed_timestamp_ms = Some(command.observed_at_ms);
        let members = snapshot.pg(pg).unwrap().acting_set().to_vec();
        for (node_id, node) in &mut snapshot.nodes {
            node.last_heartbeat_ms = Some(command.observed_at_ms);
            if !members.contains(node_id) {
                node.pg_observations.clear();
            }
        }
        (snapshot, command, primary, pg)
    }
}

fn fixture() -> (ClusterControlSnapshot, AcknowledgePeeringRetirement, NodeId) {
    let (mut snapshot, source, _) = super::super::tests::setup();
    let pg = *snapshot.pgs.keys().next().unwrap();
    let witness = snapshot.pg(pg).unwrap().acting_set()[1];
    let now = 10_001;
    let epoch = snapshot.cluster_epoch();
    for process in snapshot.nodes.values_mut() {
        process.lease_deadline_ms = Some(20_000);
    }
    let successor = PendingMetadataCommandObservation::new(epoch, NonZeroU64::MIN, 55, [0xb7; 32]);
    let hash = crate::metadata_command::metadata_command_log_hash(
        epoch,
        pg,
        crate::metadata_command::MetadataCommandLogIndex::new(1).unwrap(),
        0,
        55,
    );
    let prefix = PgMetadataProof::current(1, hash.value(), 42);
    let node = snapshot.nodes.get_mut(&source.reporting_node_id()).unwrap();
    let observed = node.pg_observations.get_mut(&pg).unwrap();
    observed.metadata_log_epoch = epoch;
    observed.metadata_proof = prefix;
    // The integration test mints this from a real RPC. These unit cases
    // construct a candidate log record to exercise deterministic apply.
    let (cohort_sha256, _) = bound_cohort(&snapshot, snapshot.pg(pg).unwrap(), now).unwrap();
    let command = AcknowledgePeeringRetirement {
        identity: RetirementIdentity {
            pg,
            source,
            successor,
            prefix,
            authority: snapshot.authority_incarnation,
            cohort_sha256,
        },
        observed_at_ms: 10_000,
        accepted_at_ms: now,
        valid_until_ms: 10_500,
    };
    (snapshot, command, witness)
}

#[test]
fn peering_retirement_authority_selection_wraps_once_and_respects_limit() {
    let (snapshot, command, _, _) = ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let mut snapshot = snapshot
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(command))
        .unwrap()
        .into_snapshot();
    let template = snapshot.peering_retirement_acknowledgements.0[&command.identity.pg];
    let ledger = &mut snapshot.peering_retirement_acknowledgements.0;
    ledger.clear();
    for id in [1, 3, 7] {
        let pg = PgId::new(id);
        let mut entry = template;
        entry.identity.pg = pg;
        if id == 7 {
            entry.phase = RetirementLedgerPhase::MarkerDeletionAuthorized {
                prune_command_sha256: [7; 32],
            };
        }
        ledger.insert(pg, entry);
    }
    let pgs = |after, limit| {
        snapshot
            .peering_retirement_authority_work(after, limit)
            .into_iter()
            .map(|work| work.pg().get())
            .collect::<Vec<_>>()
    };
    assert!(pgs(None, 0).is_empty());
    assert_eq!(pgs(None, 2), [1, 3]);
    assert_eq!(pgs(Some(PgId::new(3)), 2), [7, 1]);
    assert_eq!(pgs(Some(PgId::new(2)), 16), [3, 7, 1]);
    assert!(matches!(
        snapshot.peering_retirement_authority_work(Some(PgId::new(3)), 1).as_slice(),
        [PeeringRetirementAuthorityWork::Complete(_, digest)] if *digest == [7; 32]
    ));
}

#[test]
fn peering_receipt_removal_requires_retained_history_and_current_reporter() {
    let (snapshot, command, _, _) = ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let identity = command.identity;
    let query = PeeringRetirementReceiptQuery {
        pg: identity.pg,
        source: identity.source,
        successor: identity.successor,
        prefix: identity.prefix,
    };
    let acknowledged = snapshot
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(command))
        .unwrap()
        .into_snapshot();
    let (aged, primary) = acknowledged.test_advance_peering_receipt_access(query);
    let reporter = query.source.reporting_node_id();
    assert_ne!(primary, reporter);
    assert!(aged
        .validate_live_peering_retirement_acknowledgement(query)
        .unwrap());
    let deadline = Instant::now() + std::time::Duration::from_secs(3);
    let probe = aged
        .prepare_peering_receipt_removal_probe(query, deadline)
        .unwrap();
    assert_eq!(probe.validate(&aged).unwrap(), query);
    assert!(probe.validate(&acknowledged).is_err());
    let mut shortened = aged.clone();
    let cutoff = probe
        .transport()
        .0
        .route()
        .deadline
        .portable_wall_valid_until_ms;
    let now = crate::clock::current_time_millis();
    let access_epoch = shortened.cluster_epoch();
    let reporter_state = shortened.nodes.get_mut(&reporter).unwrap();
    reporter_state.lease_deadline_ms = Some(cutoff + CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS - 1);
    assert!(reporter_state.can_serve_primary(access_epoch, now));
    assert!(probe.validate_at(&shortened, now).is_err());
    assert!(shortened
        .prepare_peering_receipt_removal_probe(query, deadline)
        .is_ok());
    for epoch in [
        query.source.pending().cluster_epoch(),
        query.successor.cluster_epoch(),
    ] {
        let mut crossed = aged.clone();
        crossed
            .history
            .retain(|record| record.cluster_epoch() != epoch);
        assert!(crossed.acknowledges_peering_retirement(query));
        assert!(crossed
            .validate_live_peering_retirement_acknowledgement(query)
            .is_err());
        assert!(crossed
            .prepare_peering_receipt_removal_probe(query, deadline)
            .is_err());
        assert!(probe.validate(&crossed).is_err());
    }
    let mut replaced = aged;
    replaced.nodes.get_mut(&reporter).unwrap().node_incarnation += 1;
    assert!(probe.validate(&replaced).is_err());
    replaced.nodes.get_mut(&reporter).unwrap().lease_deadline_ms = None;
    assert!(replaced
        .prepare_peering_receipt_removal_probe(query, deadline)
        .is_err());
}

fn with_different_digest(
    original: PendingMetadataCommandObservation,
) -> PendingMetadataCommandObservation {
    PendingMetadataCommandObservation::new(
        original.cluster_epoch(),
        NonZeroU64::new(original.log_index()).unwrap(),
        original.command_checksum(),
        [0x31; 32],
    )
}

pub(super) fn prune_input(
    snapshot: &ClusterControlSnapshot,
    receipt: PeeringRetirementReceiptQuery,
    accepted_at_ms: u64,
) -> PrunePeeringRetirement {
    let node = snapshot.node(receipt.source.reporting_node_id()).unwrap();
    PrunePeeringRetirement {
        receipt,
        acknowledgement_sha256: snapshot.peering_retirement_acknowledgements.0[&receipt.pg]
            .acknowledgement_sha256(),
        access_epoch: snapshot.cluster_epoch(),
        authority: snapshot.authority_incarnation,
        reporter_incarnation: node.node_incarnation(),
        endpoint_sha256: checksum::sha256::digest(node.endpoint().as_bytes()),
        accepted_at_ms,
        valid_until_ms: accepted_at_ms + 500,
    }
}

#[test]
fn peering_receipt_prune_replay_requires_exact_committed_acknowledgement_and_access() {
    let (pending, ack, reporter, pg) =
        ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let acknowledged = pending
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(ack))
        .unwrap()
        .into_snapshot();
    let query = PeeringRetirementReceiptQuery {
        pg,
        source: ack.identity.source,
        successor: ack.identity.successor,
        prefix: ack.identity.prefix,
    };
    let node = acknowledged.node(reporter).unwrap();
    let command = prune_input(&acknowledged, query, ack.accepted_at_ms + 1);
    let bytes = command.encode();
    let (applied, changed) = acknowledged.test_replay_peering_prune(&bytes).unwrap();
    assert!(changed);
    assert_eq!(
        applied.max_committed_timestamp_ms(),
        Some(command.accepted_at_ms)
    );
    assert!(applied.test_authorizes_peering_marker_deletion(query));
    assert_eq!(
        applied.test_replay_peering_prune(&bytes).unwrap(),
        (applied.clone(), false)
    );

    let mut altered_ack = acknowledged.clone();
    altered_ack
        .peering_retirement_acknowledgements
        .0
        .get_mut(&pg)
        .unwrap()
        .identity
        .cohort_sha256[0] ^= 1;
    assert!(altered_ack.acknowledges_peering_retirement(query));
    assert!(altered_ack.test_replay_peering_prune(&bytes).is_err());
    let carrier = applied
        .peering_retirement_acknowledgements
        .encode_phased_ledger()
        .unwrap();
    let (mut later, _) = acknowledged.test_advance_peering_receipt_access(query);
    later.nodes.get_mut(&reporter).unwrap().node_incarnation += 1;
    later.test_set_peering_member_endpoint(reporter, "/rotated/reporter.sock");
    later.authority_incarnation = AuthorityIncarnation::new(command.authority.get() + 1).unwrap();
    later.record_committed_timestamp(command.valid_until_ms + 1);
    later.peering_retirement_acknowledgements =
        PeeringRetirementAcknowledgements::decode_phased_ledger(&later, &carrier).unwrap();
    assert_eq!(
        later.test_replay_peering_prune(&bytes).unwrap(),
        (later.clone(), false)
    );

    let crossed = [
        PrunePeeringRetirement {
            access_epoch: ClusterEpoch::new(command.access_epoch.get() + 1).unwrap(),
            ..command
        },
        PrunePeeringRetirement {
            authority: AuthorityIncarnation::new(command.authority.get() + 1).unwrap(),
            ..command
        },
        PrunePeeringRetirement {
            reporter_incarnation: command.reporter_incarnation + 1,
            ..command
        },
        PrunePeeringRetirement {
            endpoint_sha256: [0xff; 32],
            ..command
        },
        PrunePeeringRetirement {
            accepted_at_ms: ack.accepted_at_ms - 1,
            ..command
        },
        PrunePeeringRetirement {
            valid_until_ms: node.lease_deadline_ms().unwrap(),
            ..command
        },
    ];
    for bad in crossed {
        assert!(
            acknowledged
                .test_replay_peering_prune(&bad.encode())
                .is_err(),
            "{bad:?}"
        );
        assert!(acknowledged.acknowledges_peering_retirement(query));
        for pruned in [&applied, &later] {
            assert!(matches!(bad.apply(pruned), Err(Error::Changed)), "{bad:?}");
            assert!(pruned.test_replay_peering_prune(&bad.encode()).is_err());
        }
    }
    // These are otherwise legal fresh inputs. Once applied, their different
    // time bindings must not be mistaken for an exact replay.
    for different in [
        PrunePeeringRetirement {
            accepted_at_ms: command.accepted_at_ms + 1,
            ..command
        },
        PrunePeeringRetirement {
            valid_until_ms: command.valid_until_ms - 1,
            ..command
        },
    ] {
        assert!(different.apply(&acknowledged).unwrap().1);
        for pruned in [&applied, &later] {
            assert!(matches!(different.apply(pruned), Err(Error::Changed)));
        }
    }
    assert!(matches!(
        PrunePeeringRetirement {
            acknowledgement_sha256: [0; 32],
            ..command
        }
        .apply(&later),
        Err(Error::Changed)
    ));
}

#[test]
fn peering_retirement_prune_retains_exact_marker_authority_and_history() {
    let (pending, command, primary, pg) =
        ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let identity = command.identity;
    let query = PeeringRetirementReceiptQuery {
        pg,
        source: identity.source,
        successor: identity.successor,
        prefix: identity.prefix,
    };
    let acknowledged = pending
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(command))
        .unwrap()
        .into_snapshot();
    let (aged, _) = acknowledged.test_advance_peering_receipt_access(query);
    let now = crate::clock::current_time_millis();
    let prune = prune_input(&aged, query, now);
    let replay = |snapshot: &ClusterControlSnapshot, receipt| {
        PrunePeeringRetirement { receipt, ..prune }.apply(snapshot)
    };
    assert!(matches!(replay(&pending, query), Err(Error::Changed)));
    let source = identity.source.pending().cluster_epoch();
    let destination = identity.successor.cluster_epoch();
    let before = &aged.peering_retirement_acknowledgements;
    assert!(aged.acknowledges_peering_retirement(query));
    assert!(!pending
        .reconcile_peering_retirement_acknowledgement(
            query,
            identity.authority,
            identity.cohort_sha256
        )
        .unwrap());
    assert!(aged
        .reconcile_peering_retirement_acknowledgement(
            query,
            identity.authority,
            identity.cohort_sha256
        )
        .unwrap());
    assert!(!before.authorizes_marker_deletion(query));
    let crossed = [
        PeeringRetirementReceiptQuery {
            source: PendingMetadataCommandRecovery::new(
                primary,
                with_different_digest(identity.source.pending()),
            ),
            ..query
        },
        PeeringRetirementReceiptQuery {
            successor: with_different_digest(identity.successor),
            ..query
        },
        PeeringRetirementReceiptQuery {
            prefix: PgMetadataProof::current(
                1,
                identity.prefix.applied_log_hash().value(),
                identity.prefix.state_digest().value() ^ 1,
            ),
            ..query
        },
    ];
    for bad in crossed {
        assert!(matches!(replay(&aged, bad), Err(Error::Changed)));
    }
    let (pruned, changed) = replay(&aged, query).unwrap();
    assert!(changed);
    let after = &pruned.peering_retirement_acknowledgements;
    assert!(!pruned.acknowledges_peering_retirement(query));
    assert!(after.authorizes_marker_deletion(query));
    assert!(pruned
        .reconcile_peering_retirement_acknowledgement(
            query,
            identity.authority,
            identity.cohort_sha256
        )
        .unwrap());
    for bad in crossed {
        assert!(!after.authorizes_marker_deletion(bad));
        assert!(matches!(replay(&pruned, bad), Err(Error::Changed)));
        assert!(!pruned
            .reconcile_peering_retirement_acknowledgement(
                bad,
                identity.authority,
                identity.cohort_sha256
            )
            .unwrap());
    }
    assert_eq!(replay(&pruned, query).unwrap(), (pruned.clone(), false));
    assert_eq!(
        before.history_route_keys().collect::<Vec<_>>(),
        after.history_route_keys().collect::<Vec<_>>()
    );
    assert!(after.pins_successor_route(pg, destination));
    let mut comparison = aged.clone();
    comparison.peering_retirement_acknowledgements = after.clone();
    comparison.record_committed_timestamp(now);
    assert_eq!(
        comparison, pruned,
        "only the row phase and timestamp advance"
    );
    assert!(
        after.encode_candidate_ledger().is_err(),
        "V34 must not discard the phase"
    );

    let carrier = after.encode_phased_ledger().unwrap();
    let mut restored = pruned.clone();
    restored.peering_retirement_acknowledgements = PeeringRetirementAcknowledgements::default();
    restored.peering_retirement_acknowledgements =
        PeeringRetirementAcknowledgements::decode_phased_ledger(&restored, &carrier).unwrap();
    restored.prune_retained_cluster_map_history();
    assert_eq!(restored, pruned);
    for epoch in [source, destination] {
        let mut damaged = restored.clone();
        damaged
            .history
            .retain(|entry| entry.cluster_epoch() != epoch);
        assert!(
            PeeringRetirementAcknowledgements::decode_phased_ledger(&damaged, &carrier).is_err()
        );
        assert!(matches!(replay(&damaged, query), Err(Error::Changed)));
    }
    let ledger = &restored.peering_retirement_acknowledgements;
    let stale = NodePgHeartbeatObservation {
        pg_id: pg,
        state: PgState::Peering,
        metadata_log_epoch: destination,
        metadata_proof: identity.prefix,
        pending_metadata_command: Some(identity.source.pending()),
    };
    assert!(matches!(
        ledger.check_retired_source_report(primary, &stale),
        Err(Error::RetiredSourceReported { .. })
    ));
    let (same, _, changed) = ledger.apply(&restored, command).unwrap();
    assert!(!changed);
    assert_eq!(same, restored);
    let mut different_ack = command;
    different_ack.identity.successor = with_different_digest(identity.successor);
    assert!(matches!(
        ledger.apply(&restored, different_ack),
        Err(Error::RetirementAlreadyAcknowledged)
    ));
}

#[test]
fn peering_retirement_pins_exact_history_through_snapshot_restore() {
    use crate::control_plane_command::{
        decode_control_plane_snapshot, encode_control_plane_snapshot,
    };
    let (mut pending, command, primary, pg) =
        ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let source = command.identity.source.pending().cluster_epoch();
    let destination = pending.cluster_epoch();
    let unrelated = PgId::new(pg.get() + 1);
    let unrelated_record = PgControlRecord::new(unrelated, vec![primary]);
    pending.history[0]
        .pgs
        .push(HistoricalPgRouteRecord::from(&unrelated_record));
    pending.pgs.insert(unrelated, unrelated_record);
    let source_route = pending.reconstructed_pg_route_at_epoch(pg, source).unwrap();
    let destination_route = pending
        .reconstructed_pg_route_at_epoch(pg, destination)
        .unwrap();
    let aged_epoch =
        ClusterEpoch::new(destination.get() + CLUSTER_MAP_HISTORY_LIMIT as u64 + 2).unwrap();
    let age = |before: &ClusterControlSnapshot| {
        let mut raw = before.clone();
        raw.cluster_epoch = aged_epoch;
        // Model observations in the new map. Reporting the old command
        // again does not change its command epoch or its exact identity.
        for node in raw.nodes.values_mut() {
            node.last_observed_epoch = Some(aged_epoch);
            for observation in node.pg_observations.values_mut() {
                observation.observed_epoch = aged_epoch;
            }
        }
        // Force real reverse deltas at the destination epoch for both PGs.
        raw.pgs.get_mut(&pg).unwrap().acting_set.reverse();
        raw.pgs.get_mut(&unrelated).unwrap().acting_set.push(
            *before
                .pg(pg)
                .unwrap()
                .acting_set()
                .iter()
                .find(|node| **node != primary)
                .unwrap(),
        );
        raw.history
            .push(ClusterMapHistoryRecord::delta_between(before, &raw));
        assert!(raw
            .cluster_map_at_epoch(destination)
            .unwrap()
            .pg(unrelated)
            .is_some());
        let mut live = raw.clone();
        live.record_history_from(before);
        let bytes = encode_control_plane_snapshot(&raw).unwrap();
        let restarted = decode_control_plane_snapshot(&bytes).unwrap();
        assert_eq!(
            restarted, live,
            "writer, reader and live pruning must agree"
        );
        restarted
    };

    let before_ack = age(&pending);
    assert_eq!(
        before_ack
            .pending_metadata_command_recoveries()
            .tasks()
            .len(),
        1
    );
    assert_eq!(
        before_ack
            .reconstructed_pg_route_at_epoch(pg, source)
            .unwrap(),
        source_route
    );
    assert!(before_ack
        .cluster_map_at_epoch(source)
        .unwrap()
        .pg(unrelated)
        .is_none());
    assert!(before_ack.cluster_map_at_epoch(destination).is_none());

    let acknowledged = pending
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(command))
        .unwrap()
        .into_snapshot();
    assert!(acknowledged
        .pending_metadata_command_recoveries()
        .tasks()
        .is_empty());
    let after_ack = age(&acknowledged);
    for (epoch, expected) in [(source, source_route), (destination, destination_route)] {
        assert_eq!(
            after_ack
                .reconstructed_pg_route_at_epoch(pg, epoch)
                .unwrap(),
            expected
        );
        assert!(after_ack
            .cluster_map_at_epoch(epoch)
            .unwrap()
            .pg(unrelated)
            .is_none());
    }
    for (epoch, role) in [(source, "source"), (destination, "successor")] {
        for remove_epoch in [true, false] {
            let mut damaged = after_ack.clone();
            if remove_epoch {
                damaged
                    .history
                    .retain(|record| record.cluster_epoch() != epoch);
            } else {
                let record = damaged
                    .history
                    .iter_mut()
                    .find(|record| record.cluster_epoch() == epoch)
                    .unwrap();
                assert!(record.pg(pg).is_some());
                record.pgs.retain(|record| record.pg_id() != pg);
            }
            // Re-encode with a valid outer checksum. Validate after pruning,
            // including the case where an epoch marker remains but swapping
            // in the next route would identify a different subject.
            let bytes = encode_control_plane_snapshot(&damaged).unwrap();
            let err = decode_control_plane_snapshot(&bytes).unwrap_err();
            assert!(
                matches!(&err, ControlPlaneError::Parse { message, .. }
                if message.contains(&format!(
                    "Peering retirement acknowledgement {role} route for PG {} at epoch {}",
                    pg.get(), epoch.get()
                ))),
                "{err}"
            );
        }
    }
    let mut unpinned = acknowledged;
    // Negative control for pruning only, not a receipt removal API.
    unpinned.peering_retirement_acknowledgements = PeeringRetirementAcknowledgements::default();
    let unpinned = age(&unpinned);
    assert!(unpinned.cluster_map_at_epoch(source).is_none());
    assert!(unpinned.cluster_map_at_epoch(destination).is_none());
}

#[test]
fn peering_retirement_accepts_preferred_primary_later_in_cohort() {
    use crate::control_plane_command::{
        decode_control_plane_snapshot, encode_control_plane_snapshot,
    };
    let (mut snapshot, mut command, primary, pg) =
        ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let destination = snapshot.cluster_epoch();
    let endpoint = snapshot.nodes[&primary].endpoint.clone();
    let record = snapshot.pgs.get_mut(&pg).unwrap();
    record.acting_set.swap(0, 1);
    record.previous_primary_lease = Some(PreviousPrimaryLease {
        node_id: primary,
        node_incarnation: 1,
        endpoint,
        lease_deadline_ms: command.valid_until_ms + 1,
        prefer_reactivation: true,
    });
    let order = record.acting_set.clone();
    assert_ne!(order[0], primary);
    assert_eq!(order[1], primary);
    command.identity.cohort_sha256 =
        bound_cohort(&snapshot, snapshot.pg(pg).unwrap(), command.accepted_at_ms)
            .unwrap()
            .0;

    // Membership and the correct ordered digest are not enough to apply:
    // the reporter must actually be selected at the committed timestamp.
    let mut not_preferred = snapshot.clone();
    not_preferred
        .pgs
        .get_mut(&pg)
        .unwrap()
        .previous_primary_lease = None;
    assert!(matches!(
        not_preferred
            .peering_retirement_acknowledgements
            .apply(&not_preferred, command),
        Err(Error::Placement)
    ));

    let acknowledged = snapshot
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(command))
        .unwrap()
        .into_snapshot();
    assert!(!acknowledged.peering_retirement_acknowledgements.is_empty());
    assert!(acknowledged
        .pending_metadata_command_recoveries()
        .tasks()
        .is_empty());
    let restore = |state: &ClusterControlSnapshot| {
        assert_eq!(
            decode_control_plane_snapshot(&encode_control_plane_snapshot(state).unwrap()).unwrap(),
            *state
        );
    };
    restore(&acknowledged);

    let mut aged = acknowledged.clone();
    aged.cluster_epoch =
        ClusterEpoch::new(destination.get() + CLUSTER_MAP_HISTORY_LIMIT as u64 + 2).unwrap();
    aged.pgs.get_mut(&pg).unwrap().previous_primary_lease = None;
    for node in aged.nodes.values_mut() {
        node.pg_observations.clear();
    }
    aged.record_history_from(&acknowledged);
    let historical = aged
        .reconstructed_pg_route_at_epoch(pg, destination)
        .unwrap();
    assert_eq!(historical.acting_set(), order);
    assert_eq!(historical.primary_node_id(), order[0]);
    restore(&aged);
}

#[test]
fn peering_retirement_restore_requires_exact_ordered_successor_route() {
    use crate::control_plane_command::{
        decode_control_plane_snapshot, encode_control_plane_snapshot,
    };
    let (mut snapshot, mut command, primary, pg) =
        ClusterControlSnapshot::test_peering_retirement_raft_fixture();
    let destination = snapshot.cluster_epoch();
    let extra = *snapshot
        .nodes
        .keys()
        .find(|node| !snapshot.pg(pg).unwrap().acting_set().contains(node))
        .unwrap();
    let route = &mut snapshot.pgs.get_mut(&pg).unwrap().acting_set;
    route.push(extra);
    let expected_order = route.clone();
    let source = snapshot.history[0]
        .pgs
        .iter_mut()
        .find(|route| route.pg_id() == pg)
        .unwrap();
    source.acting_set = expected_order.clone();
    source.acting_set.swap(1, 2);
    // Source membership agrees, but the source's order cannot stand in for the
    // destination order. Rebind the authenticated cohort to all three members.
    command.identity.cohort_sha256 =
        bound_cohort(&snapshot, snapshot.pg(pg).unwrap(), command.accepted_at_ms)
            .unwrap()
            .0;
    let acknowledged = snapshot
        .apply_control_plane_command(ControlPlaneCommand::AcknowledgePeeringRetirement(command))
        .unwrap()
        .into_snapshot();

    for swap_non_primary in [false, true] {
        let mut aged = acknowledged.clone();
        aged.cluster_epoch =
            ClusterEpoch::new(destination.get() + CLUSTER_MAP_HISTORY_LIMIT as u64 + 2).unwrap();
        for node in aged.nodes.values_mut() {
            node.pg_observations.clear();
            node.node_incarnation += 1;
            node.endpoint.push_str("-replacement");
        }
        if swap_non_primary {
            aged.pgs.get_mut(&pg).unwrap().acting_set.swap(1, 2);
        }
        aged.record_history_from(&acknowledged);
        let historical = aged.cluster_map_at_epoch(destination).unwrap();
        assert_eq!(historical.pg(pg).unwrap().acting_set(), expected_order);
        let bytes = encode_control_plane_snapshot(&aged).unwrap();
        assert_eq!(decode_control_plane_snapshot(&bytes).unwrap(), aged);
        if swap_non_primary {
            let mut altered = aged.clone();
            let entry = altered
                .history
                .iter_mut()
                .find(|record| record.cluster_epoch() == destination)
                .unwrap()
                .pgs
                .iter_mut()
                .find(|route| route.pg_id() == pg)
                .unwrap();
            entry.acting_set.swap(1, 2);
            assert_eq!(entry.acting_set.first(), Some(&primary));
            assert_eq!(
                entry.acting_set.iter().copied().collect::<BTreeSet<_>>(),
                expected_order.iter().copied().collect()
            );
            assert_ne!(entry.acting_set, expected_order);
            let bytes = encode_control_plane_snapshot(&altered).unwrap();
            assert!(matches!(
                decode_control_plane_snapshot(&bytes),
                Err(ControlPlaneError::Parse { message, .. })
                    if message.contains("acknowledgement successor route")
                        && message.contains("different acting-set order")
            ));

            aged.history
                .iter_mut()
                .find(|record| record.cluster_epoch() == destination)
                .unwrap()
                .pgs
                .retain(|route| route.pg_id() != pg);
            let fallback = aged
                .reconstructed_pg_route_at_epoch(pg, destination)
                .unwrap();
            assert_eq!(fallback.primary_node_id(), primary);
            assert_eq!(
                fallback
                    .acting_set()
                    .iter()
                    .copied()
                    .collect::<BTreeSet<_>>(),
                expected_order.iter().copied().collect()
            );
            assert_ne!(fallback.acting_set(), expected_order);
            let damaged = encode_control_plane_snapshot(&aged).unwrap();
            assert!(matches!(
                decode_control_plane_snapshot(&damaged),
                Err(ControlPlaneError::Parse { message, .. })
                    if message.contains("acknowledgement successor route")
                        && message.contains("lacks an exact historical route")
            ));
        }
    }
}

#[test]
fn peering_retirement_acknowledgement_is_exact_idempotent_and_non_resurrecting() {
    let (snapshot, command, witness) = fixture();
    let expected = command.identity;
    let primary = expected.source.reporting_node_id();
    let ledger = PeeringRetirementAcknowledgements::default();
    let (applied, ledger, changed) = ledger.apply(&snapshot, command).unwrap();
    assert!(changed);
    assert_eq!(
        snapshot.pending_metadata_command_recoveries().tasks().len(),
        1
    );
    assert!(applied
        .pending_metadata_command_recoveries()
        .tasks()
        .is_empty());
    let before = snapshot
        .node(primary)
        .unwrap()
        .pg_observation(expected.pg)
        .unwrap();
    let after = applied
        .node(primary)
        .unwrap()
        .pg_observation(expected.pg)
        .unwrap();
    assert_eq!(before.metadata_proof(), after.metadata_proof());
    assert_eq!(before.metadata_log_epoch(), after.metadata_log_epoch());
    assert_eq!(applied.cluster_epoch(), snapshot.cluster_epoch());
    assert_eq!(
        applied.max_committed_timestamp_ms(),
        Some(command.accepted_at_ms)
    );

    let original = expected.source.pending();
    let crossed = with_different_digest(original);
    let observation = |pg, pending| NodePgHeartbeatObservation {
        pg_id: pg,
        state: PgState::Peering,
        metadata_log_epoch: expected.successor.cluster_epoch(),
        metadata_proof: expected.prefix,
        pending_metadata_command: Some(pending),
    };
    let at_destination = observation(expected.pg, original);
    let at_historical_prefix = NodePgHeartbeatObservation {
        metadata_log_epoch: original.cluster_epoch(),
        metadata_proof: PgMetadataProof::current(original.log_index(), 23, 42),
        ..at_destination
    };
    for heartbeat in [at_destination, at_historical_prefix] {
        assert!(matches!(
            ledger.check_retired_source_report(primary, &heartbeat),
            Err(Error::RetiredSourceReported { pg, node }) if pg == expected.pg && node == primary
        ));
        assert_eq!(heartbeat.pending_metadata_command, Some(original));
    }
    assert!(ledger
        .check_retired_source_report(witness, &at_destination)
        .is_ok());
    let other_pg = observation(PgId::new(expected.pg.get() + 1), original);
    assert!(ledger
        .check_retired_source_report(primary, &other_pg)
        .is_ok());
    let other = observation(expected.pg, crossed);
    assert!(ledger.check_retired_source_report(primary, &other).is_ok());
    assert_eq!(other.pending_metadata_command, Some(crossed));
    let absent = NodePgHeartbeatObservation {
        pending_metadata_command: None,
        ..at_destination
    };
    assert!(ledger.check_retired_source_report(primary, &absent).is_ok());

    let mut later = applied;
    later
        .nodes
        .get_mut(&primary)
        .unwrap()
        .pg_observations
        .get_mut(&expected.pg)
        .unwrap()
        .pending_metadata_command = Some(crossed);
    later.record_committed_timestamp(command.valid_until_ms + 1);
    let (replayed, same, changed) = ledger.apply(&later, command).unwrap();
    assert!(!changed);
    assert_eq!(same, ledger);
    assert_eq!(replayed, later);
    let mut different = command;
    different.identity.successor = with_different_digest(expected.successor);
    assert!(matches!(
        ledger.apply(&later, different),
        Err(Error::RetirementAlreadyAcknowledged)
    ));
}

#[test]
fn peering_retirement_acknowledgement_fails_closed_at_apply_time() {
    let (snapshot, command, witness) = fixture();
    let expected = command.identity;
    let primary = expected.source.reporting_node_id();
    let ledger = PeeringRetirementAcknowledgements::default();
    for case in 0..8 {
        let mut crossed = snapshot.clone();
        let mut command = command;
        match case {
            0 => crossed.authority_incarnation = AuthorityIncarnation::new(2).unwrap(),
            1 => crossed.nodes.get_mut(&primary).unwrap().node_incarnation += 1,
            2 => crossed
                .nodes
                .get_mut(&witness)
                .unwrap()
                .endpoint
                .push_str("-replacement"),
            3 => {
                crossed
                    .nodes
                    .get_mut(&primary)
                    .unwrap()
                    .pg_observations
                    .get_mut(&expected.pg)
                    .unwrap()
                    .pending_metadata_command =
                    Some(with_different_digest(expected.source.pending()))
            }
            4 => {
                crossed
                    .nodes
                    .get_mut(&primary)
                    .unwrap()
                    .pg_observations
                    .get_mut(&expected.pg)
                    .unwrap()
                    .metadata_proof =
                    PgMetadataProof::current(1, expected.prefix.applied_log_hash().value(), 43)
            }
            5 => command.accepted_at_ms = command.valid_until_ms,
            6 => {
                crossed.record_committed_timestamp(command.accepted_at_ms + 1);
            }
            _ => {
                crossed.nodes.get_mut(&witness).unwrap().lease_deadline_ms =
                    Some(command.accepted_at_ms)
            }
        }
        let before = crossed.clone();
        let error = ledger.apply(&crossed, command).unwrap_err();
        assert!(
            match case {
                0..=2 => matches!(error, Error::Changed),
                3 => matches!(error, Error::Report),
                4 => matches!(error, Error::SuccessorPrefix(node) if node == primary),
                5..=6 => matches!(error, Error::Expired),
                _ => matches!(error, Error::Lease(node) if node == witness),
            },
            "case {case}: {error:?}"
        );
        assert_eq!(crossed, before);
        assert!(ledger.0.is_empty());
    }
}
