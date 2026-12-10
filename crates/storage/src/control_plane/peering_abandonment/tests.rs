// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::time::Duration;
use PeeringAbandonmentDestinationError as Error;

const PG: PgId = PgId::new(4);
const PRIMARY: NodeId = NodeId::new(4);
const WITNESS: NodeId = NodeId::new(2);
const OTHER: NodeId = NodeId::new(0);
const NOW: u64 = 10_000;

impl ClusterControlSnapshot {
    pub(crate) fn test_peering_selection_authority_client(
        self,
        socket: &std::path::Path,
        node: NodeId,
        run_before_reply: impl FnOnce() + Send + 'static,
    ) -> (
        crate::ControlPlaneStorageNodeClient,
        std::thread::JoinHandle<()>,
    ) {
        let listener = std::os::unix::net::UnixListener::bind(socket).unwrap();
        let cluster_id = "complete-log-rpc-test";
        let input = || ControlPlaneStorageNodeAuthCredentialInput {
            node_id: node,
            credential_id: "peering-node".into(),
            credential_version: 1,
            secret: b"test-peering-node-selection-secret".to_vec(),
        };
        let verifier = crate::control_plane::tests::storage_node_auth_verifier(
            cluster_id,
            vec![ControlPlaneStorageNodeAuthCredential::new(input()).unwrap()],
        );
        let client = crate::ControlPlaneStorageNodeClient::with_socket_paths(
            [socket.to_owned()],
            Some(cluster_id),
            node.as_u32(),
            1,
            vec![input()],
            Some(("peering-node".into(), 1)),
        )
        .unwrap();
        let authority_state = socket.with_extension("state");
        let server = std::thread::spawn(move || {
            let mut authority =
                SingleAuthorityControlPlane::open(FileControlPlaneStore::new(authority_state))
                    .unwrap();
            authority.snapshot = self;
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let request = read_control_plane_unix_request(&mut stream).unwrap();
            let response = build_control_plane_unix_response_with_auth_and_response_clock(
                &mut authority,
                request,
                crate::clock::current_time_millis(),
                Some(&verifier),
                || Ok(crate::clock::current_time_millis()),
            )
            .unwrap();
            run_before_reply();
            write_control_plane_unix_response(&mut stream, response).unwrap();
        });
        (client, server)
    }
}

impl ClusterControlSnapshot {
    pub(crate) fn test_retain_earlier_peering_fixture_routes(
        &mut self,
        references: &crate::PgClusterMapHistoryRouteReferences,
    ) {
        // This fixture used the same placement before the source epoch.
        // Keep those actual route keys when testing real heartbeat ingest.
        let earliest = self.history.first().unwrap().clone();
        for epoch in references
            .iter()
            .map(|reference| reference.cluster_epoch())
            .filter(|epoch| *epoch < earliest.cluster_epoch)
            .collect::<BTreeSet<_>>()
        {
            self.history.push(ClusterMapHistoryRecord {
                cluster_epoch: epoch,
                ..earliest.clone()
            });
        }
        self.history
            .sort_by_key(ClusterMapHistoryRecord::cluster_epoch);
    }

    pub(crate) fn test_set_peering_member_endpoint(&mut self, node: NodeId, endpoint: &str) {
        self.nodes.get_mut(&node).unwrap().endpoint = endpoint.to_owned();
    }

    pub(crate) fn test_remove_peering_object_replica(
        &mut self,
        pg: PgId,
        source_epoch: ClusterEpoch,
        replica: NodeId,
    ) {
        let historical = self
            .history
            .iter_mut()
            .find(|row| row.cluster_epoch() == source_epoch)
            .unwrap()
            .pgs
            .iter_mut()
            .find(|row| row.pg_id == pg)
            .unwrap();
        assert_ne!(historical.active_primary, Some(replica));
        assert!(historical.acting_set.contains(&replica));
        historical.acting_set.retain(|&member| member != replica);
        let current = self.pgs.get_mut(&pg).unwrap();
        assert!(current.acting_set.contains(&replica));
        current.acting_set.retain(|&member| member != replica);
    }

    pub(crate) fn test_peering_restart_authority(
        request: wire::Request,
        endpoint: &str,
        observed: NodePgHeartbeatObservation,
        topology: &crate::PgTopology,
        old_bucket_primary: Option<(PgId, NodeId)>,
    ) -> Self {
        let route = request.route();
        let source = request.source().pending();
        assert_eq!(observed.pg_id, route.pg);
        assert_eq!(observed.state, PgState::Peering);
        let mut snapshot = Self::empty();
        let members = [4, 2, 0, 3, 1].map(NodeId::new);
        assert_eq!(members[0], route.node);
        let now = crate::clock::current_time_millis();
        for node_id in members {
            let mut node = NodeControlRecord::new(node_id, NodeMembershipState::Active);
            node.observed_availability = NodeAvailabilityState::Healthy;
            node.node_incarnation = 1;
            node.endpoint = if node_id == route.node {
                endpoint.to_owned()
            } else {
                format!("/test-node-{}", node_id.as_u32())
            };
            node.lease_deadline_ms = Some(now + MAX_HEARTBEAT_LEASE_MS);
            node.last_heartbeat_ms = Some(now);
            node.last_observed_epoch = Some(route.epoch);
            if node_id == route.node || observed.metadata_log_epoch == source.cluster_epoch() {
                node.pg_observations.insert(
                    route.pg,
                    NodePgObservationRecord {
                        pg_id: route.pg,
                        state: PgState::Peering,
                        observed_epoch: route.epoch,
                        observed_at_ms: now,
                        metadata_proof: observed.metadata_proof,
                        metadata_log_epoch: observed.metadata_log_epoch,
                        pending_metadata_command: if node_id == route.node {
                            observed.pending_metadata_command
                        } else {
                            None
                        },
                    },
                );
            }
            snapshot.nodes.insert(node_id, node);
        }
        snapshot.cluster_epoch = source.cluster_epoch();
        topology
            .for_each_pg::<std::convert::Infallible>(|pg| {
                let pg = PgId::new(pg);
                snapshot
                    .pgs
                    .insert(pg, PgControlRecord::new(pg, members.to_vec()));
                Ok(())
            })
            .unwrap();
        snapshot.pgs.insert(
            route.pg,
            PgControlRecord {
                state: PgState::Active,
                active_primary: Some(route.node),
                active_metadata_proof: Some(PgMetadataProof::empty()),
                active_metadata_proof_epoch: Some(source.cluster_epoch()),
                ..PgControlRecord::new(route.pg, members.to_vec())
            },
        );
        if let Some((bucket_pg, primary)) = old_bucket_primary {
            assert_ne!(bucket_pg, route.pg);
            snapshot.pgs.insert(
                bucket_pg,
                PgControlRecord {
                    state: PgState::Active,
                    active_primary: Some(primary),
                    active_metadata_proof: Some(PgMetadataProof::empty()),
                    active_metadata_proof_epoch: Some(source.cluster_epoch()),
                    ..PgControlRecord::new(bucket_pg, members.to_vec())
                },
            );
        }
        snapshot
            .history
            .push(ClusterMapHistoryRecord::from_snapshot(&snapshot));
        snapshot.cluster_epoch = route.epoch;
        if let Some((bucket_pg, _)) = old_bucket_primary {
            // The current route is deliberately not the historical bucket
            // primary that owns the reservation.
            snapshot
                .pgs
                .insert(bucket_pg, PgControlRecord::new(bucket_pg, members.to_vec()));
        }
        snapshot
            .pgs
            .insert(route.pg, PgControlRecord::new(route.pg, members.to_vec()));
        snapshot.max_committed_timestamp_ms = Some(now);
        assert!(validate_pg_heartbeat_observations(&snapshot, route.node, &[observed]).is_ok());
        assert_eq!(
            snapshot
                .pending_metadata_command_recovery_for_pg(snapshot.pg(route.pg).unwrap())
                .unwrap(),
            Some(request.source()),
        );
        snapshot
    }
}

#[test]
fn peering_abandonment_restart_qualification_rechecks_authority_after_reply() {
    let (mut before, source, _) = setup();
    let now = crate::clock::current_time_millis();
    let prefix = PgMetadataProof::current(0, 0, 42);
    for node in before.nodes.values_mut() {
        node.lease_deadline_ms = Some(now + 120_000);
        node.pg_observations.get_mut(&PG).unwrap().observed_at_ms = now;
    }
    let observation = before
        .nodes
        .get_mut(&PRIMARY)
        .unwrap()
        .pg_observations
        .get_mut(&PG)
        .unwrap();
    observation.metadata_log_epoch = observation.observed_epoch;
    observation.metadata_proof = prefix;
    let successor = PendingMetadataCommandObservation::new(
        before.cluster_epoch(),
        NonZeroU64::MIN,
        42,
        [0xb7; 32],
    );
    let observed = wire::Observation::Successor {
        successor,
        prefix,
        phase: PeeringSuccessorPhase::Installed,
    };
    let begin = |snapshot: &ClusterControlSnapshot| {
        snapshot
            .prepare_peering_abandonment_restart(
                PG,
                source,
                Instant::now() + Duration::from_secs(30),
            )
            .map(|probe| probe.request())
    };
    let receipt = || {
        let probe = before
            .prepare_peering_abandonment_restart(
                PG,
                source,
                Instant::now() + Duration::from_secs(30),
            )
            .unwrap();
        AuthenticatedPeeringAbandonmentRestart::for_test(probe, observed)
    };
    let PeeringAbandonmentRestartDiscovery::Successor(task) = before
        .qualify_peering_abandonment_restart(receipt())
        .unwrap()
    else {
        panic!("expected a successor")
    };
    assert_eq!(task.successor, successor);

    let mut expired = before
        .prepare_peering_abandonment_restart(PG, source, Instant::now() + Duration::from_secs(30))
        .unwrap();
    expired.deadline = Instant::now();
    assert!(matches!(
        before.qualify_peering_abandonment_restart(
            AuthenticatedPeeringAbandonmentRestart::for_test(expired, observed)
        ),
        Err(Error::Expired)
    ));

    let mut selected_other = before.clone();
    selected_other
        .pgs
        .get_mut(&PG)
        .unwrap()
        .acting_set
        .swap(0, 1);
    assert!(matches!(begin(&selected_other), Err(Error::Placement)));
    assert!(matches!(
        selected_other.qualify_peering_abandonment_restart(receipt()),
        Err(Error::Placement)
    ));

    let mut changed = before.clone();
    changed.nodes.get_mut(&PRIMARY).unwrap().node_incarnation += 1;
    assert!(matches!(
        changed.qualify_peering_abandonment_restart(receipt()),
        Err(Error::Changed)
    ));
    let mut changed = before.clone();
    changed
        .nodes
        .get_mut(&PRIMARY)
        .unwrap()
        .endpoint
        .push_str("-replacement");
    assert!(matches!(
        changed.qualify_peering_abandonment_restart(receipt()),
        Err(Error::Changed)
    ));
    let mut changed = before.clone();
    changed.nodes.get_mut(&PRIMARY).unwrap().lease_deadline_ms = Some(now + 119_999);
    assert!(matches!(
        changed.qualify_peering_abandonment_restart(receipt()),
        Err(Error::Changed)
    ));
    let mut changed = before.clone();
    let peer = before
        .pg(PG)
        .unwrap()
        .acting_set()
        .iter()
        .copied()
        .find(|node| *node != PRIMARY)
        .unwrap();
    changed.nodes.get_mut(&peer).unwrap().node_incarnation += 1;
    assert!(matches!(
        changed.qualify_peering_abandonment_restart(receipt()),
        Err(Error::Changed)
    ));
    let mut changed = before.clone();
    changed
        .nodes
        .get_mut(&PRIMARY)
        .unwrap()
        .pg_observations
        .get_mut(&PG)
        .unwrap()
        .metadata_proof = PgMetadataProof::current(0, 0, 43);
    assert!(matches!(
        changed.qualify_peering_abandonment_restart(receipt()),
        Err(Error::SuccessorPrefix(PRIMARY))
    ));
    let mut changed = before.clone();
    changed
        .nodes
        .get_mut(&PRIMARY)
        .unwrap()
        .pg_observations
        .get_mut(&PG)
        .unwrap()
        .pending_metadata_command = None;
    assert!(matches!(
        changed.qualify_peering_abandonment_restart(receipt()),
        Err(Error::Report)
    ));
}

pub(super) fn setup() -> (
    ClusterControlSnapshot,
    PendingMetadataCommandRecovery,
    PgMetadataProof,
) {
    let mut snapshot = ClusterControlSnapshot::empty();
    let old_epoch = snapshot.cluster_epoch();
    for node in [PRIMARY, WITNESS, OTHER] {
        snapshot.nodes.insert(
            node,
            NodeControlRecord::new(node, NodeMembershipState::Active),
        );
    }
    snapshot.pgs.insert(
        PG,
        PgControlRecord {
            state: PgState::Active,
            active_primary: Some(PRIMARY),
            active_metadata_proof: Some(PgMetadataProof::empty()),
            active_metadata_proof_epoch: Some(old_epoch),
            ..PgControlRecord::new(PG, vec![PRIMARY, WITNESS])
        },
    );
    snapshot
        .history
        .push(ClusterMapHistoryRecord::from_snapshot(&snapshot));
    snapshot.cluster_epoch = ClusterEpoch::new(old_epoch.get() + 1).unwrap();
    snapshot.pgs.insert(
        PG,
        PgControlRecord {
            state: PgState::Peering,
            ..PgControlRecord::new(PG, vec![PRIMARY, WITNESS])
        },
    );
    let pending = PendingMetadataCommandObservation::new(
        old_epoch,
        NonZeroU64::new(7).unwrap(),
        42,
        [0x93; 32],
    );
    let tip = PgMetadataProof::current(7, 23, 42);
    for (id, node) in &mut snapshot.nodes {
        node.observed_availability = NodeAvailabilityState::Healthy;
        node.node_incarnation = 1;
        node.endpoint = format!("/test-node-{}", id.as_u32());
        node.last_observed_epoch = Some(snapshot.cluster_epoch);
        node.lease_deadline_ms = Some(NOW + if *id == WITNESS { 1_000 } else { 2_000 });
        node.pg_observations.insert(
            PG,
            NodePgObservationRecord {
                pg_id: PG,
                state: PgState::Peering,
                observed_epoch: snapshot.cluster_epoch,
                observed_at_ms: NOW,
                metadata_proof: tip,
                metadata_log_epoch: old_epoch,
                pending_metadata_command: (*id == PRIMARY).then_some(pending),
            },
        );
    }
    (
        snapshot,
        PendingMetadataCommandRecovery::new(PRIMARY, pending),
        tip,
    )
}

#[test]
fn peering_restart_candidate_walk_is_bounded_and_historical_only() {
    let (mut snapshot, source, _) = setup();
    let earlier = PgId::new(PG.get() - 1);
    let later = PgId::new(PG.get() + 1);
    let mut active = PgControlRecord::new(earlier, vec![PRIMARY, WITNESS]);
    active.state = PgState::Active;
    snapshot.pgs.insert(earlier, active);
    snapshot
        .pgs
        .insert(later, PgControlRecord::new(later, vec![PRIMARY, WITNESS]));
    let node = snapshot.nodes.get_mut(&PRIMARY).unwrap();
    let mut prior = *node.pg_observation(PG).unwrap();
    let mut current = prior;
    prior.pg_id = earlier;
    current.pg_id = later;
    current.pending_metadata_command = Some(PendingMetadataCommandObservation::new(
        snapshot.cluster_epoch,
        NonZeroU64::MIN,
        47,
        [0x41; 32],
    ));
    node.pg_observations.insert(earlier, prior);
    node.pg_observations.insert(later, current);
    assert_eq!(snapshot.peering_restart_candidates(None, 0), []);
    assert_eq!(
        snapshot.peering_restart_candidates(None, 1),
        [(earlier, None)]
    );
    assert_eq!(
        snapshot.peering_restart_candidates(Some(PG), 4),
        [(later, None), (earlier, None), (PG, Some(source)),]
    );
}

#[test]
fn peering_abandonment_successor_discovery_keeps_the_historical_report_separate() {
    let (mut snapshot, source, _) = setup();
    let epoch = snapshot.cluster_epoch();
    let pending = PendingMetadataCommandObservation::new(epoch, NonZeroU64::MIN, 42, [0xb7; 32]);
    let prefix = PgMetadataProof::current(0, 0, 42);
    let change_primary = |snapshot: &mut ClusterControlSnapshot,
                          change: fn(&mut NodePgObservationRecord)| {
        change(
            snapshot
                .nodes
                .get_mut(&PRIMARY)
                .unwrap()
                .pg_observations
                .get_mut(&PG)
                .unwrap(),
        );
    };
    change_primary(&mut snapshot, |observation| {
        observation.metadata_log_epoch = observation.observed_epoch;
        observation.metadata_proof = PgMetadataProof::current(0, 0, 42);
    });
    let make_report = |pg, source, successor, prefix| {
        PeeringAbandonmentSuccessorReport::installed_for_test(pg, source, successor, prefix)
    };
    let report = make_report(PG, source, pending, prefix);
    // The witness is still at the historical prefix. This does not make the
    // primary's successor disappear, nor does discovery prove witness apply.
    assert_eq!(
        snapshot
            .node(WITNESS)
            .unwrap()
            .pg_observation(PG)
            .unwrap()
            .metadata_log_epoch(),
        source.pending().cluster_epoch()
    );
    let task = snapshot
        .discover_peering_abandonment_successor(report, NOW)
        .unwrap();
    assert_eq!(
        (
            task.pg,
            task.source,
            task.successor,
            task.prefix,
            task.phase
        ),
        (
            PG,
            source,
            pending,
            prefix,
            PeeringSuccessorPhase::Installed
        )
    );
    assert_eq!(
        snapshot
            .pending_metadata_command_recovery_for_pg(snapshot.pg(PG).unwrap())
            .unwrap(),
        Some(source)
    );
    let crossed_source = PendingMetadataCommandRecovery::new(
        PRIMARY,
        PendingMetadataCommandObservation::new(
            source.pending().cluster_epoch(),
            NonZeroU64::new(source.pending().log_index()).unwrap(),
            source.pending().command_checksum(),
            [0xba; 32],
        ),
    );
    for wrong in [
        make_report(PG, crossed_source, pending, prefix),
        make_report(
            PG,
            PendingMetadataCommandRecovery::new(WITNESS, source.pending()),
            pending,
            prefix,
        ),
        make_report(PG, source, source.pending(), prefix),
        make_report(PgId::new(PG.get() + 1), source, pending, prefix),
    ] {
        assert!(matches!(
            snapshot.discover_peering_abandonment_successor(wrong, NOW),
            Err(Error::Report)
        ));
    }
    assert!(matches!(
        snapshot.discover_peering_abandonment_successor(
            make_report(PG, source, pending, PgMetadataProof::current(0, 0, 43)),
            NOW
        ),
        Err(Error::SuccessorPrefix(PRIMARY))
    ));
    let mut changed = snapshot.clone();
    changed.nodes.get_mut(&PRIMARY).unwrap().lease_deadline_ms = Some(NOW);
    assert!(matches!(
        changed.discover_peering_abandonment_successor(report, NOW),
        Err(Error::Lease(PRIMARY))
    ));
    let mut changed = snapshot.clone();
    changed.pgs.get_mut(&PG).unwrap().acting_set = vec![PRIMARY, OTHER];
    assert!(matches!(
        changed.discover_peering_abandonment_successor(report, NOW),
        Err(Error::Placement)
    ));
    let mut changed = snapshot.clone();
    // A successor cannot stand in for the historical reporter in the
    // ordinary pending field, even if the destination prefix agrees.
    changed
        .nodes
        .get_mut(&PRIMARY)
        .unwrap()
        .pg_observations
        .get_mut(&PG)
        .unwrap()
        .pending_metadata_command = Some(pending);
    assert!(matches!(
        changed.discover_peering_abandonment_successor(report, NOW),
        Err(Error::Source(
            ControlPlaneError::PgPeeringPendingMetadataCommandReporterNotHistoricalPrimary { .. }
        ))
    ));
}

#[test]
fn peering_abandonment_destination_is_exact_and_cannot_renew_its_earliest_lease() {
    let (snapshot, source, tip) = setup();
    let destination = snapshot
        .nominate_peering_abandonment_destination(PG, source, NOW)
        .unwrap();
    assert_eq!(destination.source, source);
    assert!(destination.snapshot.cluster_epoch() > source.pending().cluster_epoch());
    assert_eq!(
        destination
            .members
            .iter()
            .map(|node| node.node_id())
            .collect::<Vec<_>>(),
        [PRIMARY, WITNESS]
    );
    assert_eq!(destination.tip, tip);
    assert_eq!(destination.valid_until_ms, NOW + 1_000);
    let map = snapshot.runtime_map(NOW).unwrap();
    destination
        .require_map(
            map.cluster_epoch(),
            *map.freshness_proof(),
            map.content_digest(),
        )
        .unwrap();
    let reconstructed = RuntimeMapFreshnessProof::Reconstructed {
        authority_incarnation: snapshot.authority_incarnation(),
    };
    assert!(matches!(
        destination.require_map(map.cluster_epoch(), reconstructed, map.content_digest()),
        Err(Error::Changed)
    ));
    assert!(matches!(
        destination.require_current(&snapshot, NOW - 1),
        Err(Error::Expired)
    ));
    let mut current = snapshot.clone();
    current.nodes.get_mut(&WITNESS).unwrap().lease_deadline_ms = Some(NOW + 500);
    assert!(matches!(
        destination.require_current(&current, NOW),
        Err(Error::Changed)
    ));
    current.nodes.get_mut(&WITNESS).unwrap().lease_deadline_ms = Some(NOW + 3_000);
    destination.require_current(&current, NOW + 999).unwrap();
    // A freshly issued nomination can use the renewed lease, the existing one cannot.
    assert!(current
        .nominate_peering_abandonment_destination(PG, source, NOW + 1_000)
        .is_ok());
    assert!(matches!(
        destination.require_current(&current, NOW + 1_000),
        Err(Error::Expired)
    ));
    current.nodes.get_mut(&WITNESS).unwrap().node_incarnation += 1;
    assert!(current
        .nominate_peering_abandonment_destination(PG, source, NOW)
        .is_ok());
    assert!(matches!(
        destination.require_current(&current, NOW),
        Err(Error::Changed)
    ));
}

#[test]
fn peering_abandonment_destination_uses_primary_preference_and_previous_process_fence() {
    let (mut snapshot, source, _) = setup();
    let record = snapshot.pgs.get_mut(&PG).unwrap();
    record.acting_set.swap(0, 1);
    record.previous_primary_lease = Some(PreviousPrimaryLease {
        node_id: PRIMARY,
        node_incarnation: 1,
        endpoint: snapshot.nodes[&PRIMARY].endpoint.clone(),
        lease_deadline_ms: NOW + 900,
        prefer_reactivation: true,
    });
    assert_eq!(
        snapshot.pg_route(PG, NOW).unwrap().primary_node_id(),
        WITNESS
    );
    assert!(snapshot
        .nominate_peering_abandonment_destination(PG, source, NOW)
        .is_ok());
    snapshot.nodes.get_mut(&PRIMARY).unwrap().node_incarnation += 1;
    assert!(matches!(
        snapshot.nominate_peering_abandonment_destination(PG, source, NOW),
        Err(Error::CompetingTransition)
    ));
}

#[test]
fn peering_abandonment_primary_selection_binds_actual_primary_and_exact_query() {
    use super::primary_selection::PrimarySelectionQuery;

    let (mut snapshot, source, tip) = setup();
    let record = snapshot.pgs.get_mut(&PG).unwrap();
    record.acting_set.swap(0, 1);
    record.previous_primary_lease = Some(PreviousPrimaryLease {
        node_id: PRIMARY,
        node_incarnation: 1,
        endpoint: snapshot.nodes[&PRIMARY].endpoint.clone(),
        lease_deadline_ms: NOW + 900,
        prefer_reactivation: true,
    });
    assert_eq!(
        snapshot.pg_route(PG, NOW).unwrap().primary_node_id(),
        WITNESS
    );
    let query = PrimarySelectionQuery {
        pg: PG,
        destination_epoch: snapshot.cluster_epoch(),
        node_incarnation: NonZeroU64::MIN,
        source: source.pending(),
        not_after_ms: NOW + 800,
    };
    let issue = |node, query, now| snapshot.issue_peering_primary_selection(node, query, now);
    let issued = issue(PRIMARY, query, NOW).unwrap();
    let fields = issued.fields();
    assert_eq!(fields.primary, PRIMARY);
    assert_eq!(fields.authority_incarnation, snapshot.authority_incarnation);
    assert_eq!(fields.historical_tip, tip);
    assert_eq!(fields.query, query);
    assert_eq!(fields.issued_at_ms, NOW);
    assert_eq!(fields.valid_until_ms, NOW + 800);
    // Independent canonical digest for [2, 4], both incarnation one.
    assert_eq!(
        fields.cohort_sha256,
        [
            0xc6, 0x32, 0x80, 0xf1, 0x5a, 0xd0, 0x5e, 0xc3, 0x72, 0xf9, 0x59, 0xc6, 0x62, 0xdb,
            0xec, 0xbd, 0x6c, 0x50, 0x84, 0xab, 0xff, 0xf1, 0x20, 0x29, 0xa1, 0xe6, 0x06, 0x6e,
            0x23, 0xfb, 0x65, 0xcc,
        ]
    );
    assert!(issue(WITNESS, query, NOW).is_err());
    assert!(matches!(
        issue(
            PRIMARY,
            PrimarySelectionQuery {
                node_incarnation: NonZeroU64::new(2).unwrap(),
                ..query
            },
            NOW
        ),
        Err(Error::Process)
    ));
    assert!(matches!(
        issue(
            PRIMARY,
            PrimarySelectionQuery {
                destination_epoch: source.pending().cluster_epoch(),
                ..query
            },
            NOW
        ),
        Err(Error::Changed)
    ));
    let mut crossed = source.pending();
    crossed.command_sha256[0] ^= 1;
    assert!(matches!(
        issue(
            PRIMARY,
            PrimarySelectionQuery {
                source: crossed,
                ..query
            },
            NOW
        ),
        Err(Error::Report)
    ));
    assert!(matches!(
        issue(PRIMARY, query, NOW + 800),
        Err(Error::Expired)
    ));
    assert_eq!(
        issue(PRIMARY, query, NOW + 1)
            .unwrap()
            .fields()
            .valid_until_ms,
        fields.valid_until_ms,
        "reissuing the same query cannot extend its original cutoff"
    );
    let after_preference = PrimarySelectionQuery {
        not_after_ms: NOW + 1_500,
        ..query
    };
    assert_eq!(
        issue(PRIMARY, after_preference, NOW)
            .unwrap()
            .fields()
            .valid_until_ms,
        NOW + 900,
        "the preference cannot outlive its own lease"
    );
    assert!(matches!(
        issue(PRIMARY, after_preference, NOW + 900),
        Err(Error::Placement)
    ));
}

#[test]
fn peering_abandonment_primary_selection_is_bounded_by_the_whole_cohort() {
    use super::primary_selection::PrimarySelectionQuery;

    let (mut snapshot, source, _) = setup();
    let query = PrimarySelectionQuery {
        pg: PG,
        destination_epoch: snapshot.cluster_epoch(),
        node_incarnation: NonZeroU64::MIN,
        source: source.pending(),
        not_after_ms: NOW + 1_500,
    };
    let issued = snapshot
        .issue_peering_primary_selection(PRIMARY, query, NOW)
        .unwrap();
    assert_eq!(issued.fields().valid_until_ms, NOW + 1_000);

    let witness = snapshot.nodes.get_mut(&WITNESS).unwrap();
    witness.node_incarnation += 1;
    let replacement = snapshot
        .issue_peering_primary_selection(PRIMARY, query, NOW)
        .unwrap();
    assert_ne!(
        issued.fields().cohort_sha256,
        replacement.fields().cohort_sha256
    );

    let mut replacement_pending = snapshot.clone();
    replacement_pending.initial_topology = Some(
        InitialClusterTopologyCertificate::new(
            1,
            [1; CONTROL_PLANE_TOPOLOGY_DIGEST_LEN],
            [2; CONTROL_PLANE_BOOTSTRAP_MAP_DIGEST_LEN],
            vec![1],
            test_certified_storage_placement_policy([OTHER, WITNESS, PRIMARY], 2, 500),
        )
        .unwrap(),
    );
    // A retained unavailability observation can make placement eligible
    // before the current leases expire.
    replacement_pending.unavailable_node_observations.insert(
        WITNESS,
        NodeUnavailableObservation {
            node_id: WITNESS,
            node_incarnation: 1,
            endpoint: snapshot.nodes[&WITNESS].endpoint.clone(),
            lease_deadline_ms: NOW - 1,
            observed_at_ms: NOW,
        },
    );
    assert_eq!(
        replacement_pending
            .issue_peering_primary_selection(PRIMARY, query, NOW)
            .unwrap()
            .fields()
            .valid_until_ms,
        NOW + 500
    );
    assert!(matches!(
        replacement_pending.issue_peering_primary_selection(PRIMARY, query, NOW + 500),
        Err(Error::CompetingTransition)
    ));

    let witness = snapshot.nodes.get_mut(&WITNESS).unwrap();
    witness.lease_deadline_ms = Some(NOW);
    assert!(matches!(
        snapshot.issue_peering_primary_selection(PRIMARY, query, NOW),
        Err(Error::Lease(WITNESS))
    ));
}

fn selection_query(
    snapshot: &ClusterControlSnapshot,
    source: PendingMetadataCommandRecovery,
) -> super::primary_selection::PrimarySelectionQuery {
    super::primary_selection::PrimarySelectionQuery {
        pg: PG,
        destination_epoch: snapshot.cluster_epoch(),
        node_incarnation: NonZeroU64::MIN,
        source: source.pending(),
        not_after_ms: NOW + 800,
    }
}

#[test]
fn peering_abandonment_selection_wire_pins_request_and_initial_proof_composite() {
    use super::primary_selection::wire::{issue_reply, Request};

    let (snapshot, source, tip) = setup();
    let query = selection_query(&snapshot, source);
    let request = Request::new(query, [0x12; 16]).unwrap();
    let frozen_request = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_primary_selection_request_v1.hex"
    ));
    let frozen_reply = crate::tests::frozen_hex_fixture(include_str!(
        "../testdata/peering_primary_selection_reply_v1_log_v1_state_v10.hex"
    ));
    assert_eq!(request.encode(), frozen_request);
    let issued_bytes = issue_reply(&snapshot, PRIMARY, 1, &frozen_request, || NOW).unwrap();
    assert_eq!(issued_bytes, frozen_reply);
    let fields = request.decode_reply(&frozen_reply, PRIMARY).unwrap();
    assert_eq!(fields.query, query);
    assert_eq!(fields.historical_tip, tip);
    assert_eq!(fields.primary, PRIMARY);
    assert_eq!(
        fields.authority_incarnation,
        snapshot.authority_incarnation()
    );
    assert_eq!(fields.issued_at_ms, NOW);
    assert_eq!(fields.valid_until_ms, NOW + 800);
}

#[test]
fn peering_abandonment_selection_wire_rejects_crossed_and_malformed_exchanges() {
    use super::primary_selection::wire::{issue_reply, Request, WireError};

    let (snapshot, source, _) = setup();
    let query = selection_query(&snapshot, source);
    let request = Request::new(query, [0x12; 16]).unwrap();
    let bytes = request.encode();
    let issue = |input: &[u8]| issue_reply(&snapshot, PRIMARY, 1, input, || NOW);
    let reply = issue(&bytes).unwrap();
    let decode = |input: &[u8]| request.decode_reply(input, PRIMARY);
    for len in 0..bytes.len() {
        assert!(matches!(
            issue(&bytes[..len]),
            Err(WireError::Invalid("payload length"))
        ));
    }
    for len in 0..reply.len() {
        assert!(matches!(
            decode(&reply[..len]),
            Err(WireError::Invalid("payload length"))
        ));
    }
    assert!(issue(&[bytes.as_slice(), &[0]].concat()).is_err());
    assert!(decode(&[reply.as_slice(), &[0]].concat()).is_err());
    assert!(issue(&reply).is_err());
    assert!(decode(&bytes).is_err());
    assert!(Request::new(query, [0; 16]).is_err());
    for (offset, malformed) in [
        (4, &[2][..]), // outer version
        (5, &[0; 16]), // attempt
        (25, &[0; 8]), // destination epoch
        (33, &[0; 8]), // process incarnation
        (41, &[0; 8]), // source epoch
        (49, &[0; 8]), // source index
        (97, &[0; 8]), // attempt cutoff
    ] {
        let mut crossed = bytes.clone();
        crossed[offset..][..malformed.len()].copy_from_slice(malformed);
        assert!(
            matches!(issue(&crossed), Err(WireError::Invalid(_))),
            "offset {offset}"
        );
    }
    for (offset, malformed) in [
        (4, &[2][..]),                     // outer version
        (41, &[0; 8]),                     // authority incarnation
        (49, &[0; 8]),                     // historical tip index
        (57, &[0]),                        // log hash encoding
        (58, &[0; 8]),                     // genesis hash
        (66, &[0]),                        // state digest encoding
        (115, &(NOW + 801).to_be_bytes()), // beyond query
        (115, &NOW.to_be_bytes()),         // not after issue
    ] {
        let mut crossed = reply.clone();
        crossed[offset..][..malformed.len()].copy_from_slice(malformed);
        assert!(
            matches!(decode(&crossed), Err(WireError::Invalid(_))),
            "offset {offset}"
        );
    }
    let mut crossed_sha = query.source;
    crossed_sha.command_sha256[0] ^= 1;
    for other in [
        Request::new(query, [0x13; 16]).unwrap(),
        Request::new(
            super::primary_selection::PrimarySelectionQuery {
                source: crossed_sha,
                ..query
            },
            [0x12; 16],
        )
        .unwrap(),
    ] {
        assert!(matches!(
            other.decode_reply(&reply, PRIMARY),
            Err(WireError::Invalid("reply request binding"))
        ));
    }
    assert!(matches!(
        request.decode_reply(&reply, WITNESS),
        Err(WireError::Invalid("reply fields"))
    ));
    assert!(matches!(
        issue_reply(&snapshot, PRIMARY, 2, &bytes, || NOW),
        Err(WireError::Invalid("request principal incarnation"))
    ));
    assert!(issue_reply(&snapshot, WITNESS, 1, &bytes, || NOW).is_err());
    for invalid_final_sample in [NOW - 1, NOW + 800] {
        let mut clock = [NOW, invalid_final_sample].into_iter();
        assert!(matches!(
            issue_reply(&snapshot, PRIMARY, 1, &bytes, || clock.next().unwrap()),
            Err(WireError::Nomination(Error::Expired))
        ));
        assert_eq!(clock.next(), None);
    }
}

#[test]
fn peering_abandonment_selection_rpc_authenticates_the_storage_process_over_unix() {
    use crate::control_plane::tests::{
        frontend_auth_credential, storage_node_auth_credential, storage_node_auth_node_credential,
        storage_node_auth_verifier,
    };
    let dir = test_util::tempdir();
    let path = dir.path().join("authority.sock");
    let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
    let (mut snapshot, source, tip) = setup();
    for node in snapshot.nodes.values_mut() {
        node.lease_deadline_ms = Some(NOW + 4_000);
    }
    let subject = PeeringPrimarySelectionSubject {
        pg: PG,
        destination_epoch: snapshot.cluster_epoch(),
        source: source.pending(),
        not_after_ms: NOW + 2_000,
    };
    let mut authority =
        SingleAuthorityControlPlane::open(FileControlPlaneStore::new(dir.path().join("state")))
            .unwrap();
    authority.snapshot = snapshot.clone();
    let verifier = storage_node_auth_verifier(
        "auth-cluster",
        vec![
            storage_node_auth_node_credential(PRIMARY.as_u32()),
            storage_node_auth_node_credential(WITNESS.as_u32()),
        ],
    );
    let server = std::thread::spawn(move || {
        for case in 0..5 {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let result = handle_control_plane_unix_stream_with_auth(
                &mut authority,
                &mut stream,
                NOW,
                &verifier,
            );
            if case >= 3 {
                assert!(result.is_err(), "unauthenticated case {case}");
            } else {
                result.unwrap();
            }
            assert_eq!(authority.snapshot(), &snapshot);
        }
    });
    let client = |node, incarnation| {
        AuthenticatedUnixControlPlaneClient::new(
            UnixControlPlaneClient::new(&path),
            storage_node_auth_credential("auth-cluster", node, incarnation),
        )
    };
    let deadline = || Instant::now() + Duration::from_secs(3);
    let valid = client(PRIMARY.as_u32(), 1)
        .peering_primary_selection_with_clock(subject, deadline(), || NOW)
        .unwrap();
    assert_eq!(valid.fields.primary, PRIMARY);
    assert_eq!(valid.fields.historical_tip, tip);
    assert_eq!(valid.fields.valid_until_ms, NOW + 2_000);
    assert!(valid.deadline <= Instant::now() + Duration::from_secs(1));
    let local = || PeeringPrimarySelectionLocalSubject {
        cluster_id: "auth-cluster",
        authority: AuthorityIncarnation::INITIAL,
        incarnation: 1,
        pg: PG,
        destination: subject.destination_epoch,
        report: source,
        cohort: peering_primary_cohort_sha256(
            [(PRIMARY, 1, "/test-node-4"), (WITNESS, 1, "/test-node-2")].into_iter(),
        ),
    };
    let local_selection = valid.require_local_subject(local()).unwrap();
    assert_eq!(local_selection.tip, tip);
    assert_eq!(local_selection.deadline, valid.deadline);
    assert_eq!(local_selection.portable_valid_until_ms, NOW + 1_000);
    for crossed in [
        PeeringPrimarySelectionLocalSubject {
            cluster_id: "other-cluster",
            ..local()
        },
        PeeringPrimarySelectionLocalSubject {
            authority: AuthorityIncarnation::new(2).unwrap(),
            ..local()
        },
        PeeringPrimarySelectionLocalSubject {
            incarnation: 2,
            ..local()
        },
        PeeringPrimarySelectionLocalSubject {
            pg: PgId::new(5),
            ..local()
        },
        PeeringPrimarySelectionLocalSubject {
            destination: source.pending().cluster_epoch(),
            ..local()
        },
        PeeringPrimarySelectionLocalSubject {
            report: PendingMetadataCommandRecovery::new(WITNESS, source.pending()),
            ..local()
        },
        PeeringPrimarySelectionLocalSubject {
            cohort: peering_primary_cohort_sha256(
                [(PRIMARY, 1, "/test-node-4"), (WITNESS, 2, "/test-node-2")].into_iter(),
            ),
            ..local()
        },
    ] {
        assert!(matches!(
            valid.require_local_subject(crossed),
            Err(ControlPlaneError::RpcProtocol { .. })
        ));
    }

    for (node, incarnation, diagnostic) in [
        (PRIMARY, 2, "current process"),
        (WITNESS, 1, "exact current historical recovery report"),
    ] {
        let error = client(node.as_u32(), incarnation)
            .peering_primary_selection_with_clock(subject, deadline(), || NOW)
            .unwrap_err();
        assert!(
            error.retained_diagnostic_message().contains(diagnostic),
            "{error:?}"
        );
    }
    let inner = UnixControlPlaneClient::new(&path);
    let kind = ControlPlaneRpcKind::PeeringPrimarySelection;
    let query = super::primary_selection::wire::Request::new(
        super::primary_selection::PrimarySelectionQuery {
            not_after_ms: subject.not_after_ms,
            ..selection_query(&setup().0, source)
        },
        [7; 16],
    )
    .unwrap();
    assert!(inner
        .send_request_raw_response_until(kind, &query.encode(), deadline())
        .is_err());
    let frontend = AuthenticatedUnixControlPlaneClient::new(
        inner,
        frontend_auth_credential("auth-cluster", "frontend"),
    );
    // A legitimate frontend envelope with the inner discriminator for a
    // different operation must also be rejected at the selection listener.
    let signed = frontend
        .sign_read_only_request(ControlPlaneRpcKind::RuntimeMapStatus, NOW, Vec::new())
        .unwrap();
    assert!(frontend
        .inner
        .send_request_raw_response_until(kind, &signed, deadline())
        .is_err());
    server.join().unwrap();
}

#[test]
fn peering_abandonment_selection_rpc_rechecks_expiry_after_signing() {
    use crate::control_plane::tests::{
        storage_node_auth_credential, storage_node_auth_node_credential, storage_node_auth_verifier,
    };
    let (snapshot, source, _) = setup();
    let dir = test_util::tempdir();
    let mut authority =
        SingleAuthorityControlPlane::open(FileControlPlaneStore::new(dir.path().join("state")))
            .unwrap();
    let query = selection_query(&snapshot, source);
    authority.snapshot = snapshot.clone();
    let input = super::primary_selection::wire::Request::new(query, [1; 16])
        .unwrap()
        .encode();
    let verifier = storage_node_auth_verifier(
        "auth-cluster",
        vec![storage_node_auth_node_credential(PRIMARY.as_u32())],
    );
    let client = AuthenticatedUnixControlPlaneClient::new(
        UnixControlPlaneClient::new("unused"),
        storage_node_auth_credential("auth-cluster", PRIMARY.as_u32(), 1),
    );
    let kind = ControlPlaneRpcKind::PeeringPrimarySelection;
    let signed = client.sign_read_only_request(kind, NOW, input).unwrap();
    let mut samples = [NOW, query.not_after_ms].into_iter();
    let reply = build_control_plane_unix_response_with_auth_and_response_clock(
        &mut authority,
        ControlPlaneRpcRequest {
            kind,
            payload: signed,
        },
        NOW,
        Some(&verifier),
        || Ok(samples.next().unwrap()),
    )
    .unwrap();
    assert_eq!(samples.next(), None);
    let error = decode_control_plane_rpc_response(
        client
            .verify_runtime_map_response(kind, query.not_after_ms, &reply.payload)
            .unwrap(),
    )
    .unwrap_err();
    assert!(
        error
            .retained_diagnostic_message()
            .contains("expired before response"),
        "{error:?}"
    );
    assert_eq!(authority.snapshot(), &snapshot);
}

#[test]
fn peering_abandonment_destination_requires_the_current_report_and_complete_matching_cohort() {
    for fault in [
        "sha",
        "reporter",
        "active",
        "placement",
        "different-primary",
        "transfer",
        "lease",
        "member-epoch",
        "log-epoch",
        "metadata-proof",
        "hash",
        "past-source",
        "missing-observation",
    ] {
        let (mut snapshot, mut source, _) = setup();
        let pg = snapshot.pgs.get_mut(&PG).unwrap();
        let member = snapshot.nodes.get_mut(&WITNESS).unwrap();
        let observation = member.pg_observations.get_mut(&PG).unwrap();
        match fault {
            "sha" => source.pending.command_sha256[0] ^= 1,
            "reporter" => source.reporting_node_id = WITNESS,
            "active" => pg.state = PgState::Active,
            "placement" => pg.acting_set = vec![PRIMARY, OTHER],
            "different-primary" => pg.acting_set.swap(0, 1),
            "transfer" => pg.metadata_transfer_fenced = true,
            "lease" => member.lease_deadline_ms = Some(NOW),
            "member-epoch" => observation.observed_epoch = source.pending().cluster_epoch(),
            "log-epoch" => observation.metadata_log_epoch = snapshot.cluster_epoch,
            "metadata-proof" => observation.metadata_proof = PgMetadataProof::current(7, 23, 99),
            "hash" => observation.metadata_proof = PgMetadataProof::current(7, 24, 42),
            "past-source" => {
                for id in [PRIMARY, WITNESS] {
                    snapshot
                        .nodes
                        .get_mut(&id)
                        .unwrap()
                        .pg_observations
                        .get_mut(&PG)
                        .unwrap()
                        .metadata_proof = PgMetadataProof::current(8, 24, 42);
                }
            }
            "missing-observation" => {
                member.pg_observations.remove(&PG);
            }
            _ => unreachable!(),
        }
        let error = snapshot
            .nominate_peering_abandonment_destination(PG, source, NOW)
            .err()
            .expect(fault);
        assert!(
            match fault {
                "sha" | "reporter" | "active" => matches!(error, Error::Report),
                "placement" | "different-primary" => matches!(error, Error::Placement),
                "transfer" => matches!(error, Error::CompetingTransition),
                "lease" => matches!(error, Error::Lease(id) if id == WITNESS),
                "past-source" => matches!(error, Error::Tip(id) if id == PRIMARY),
                _ => matches!(error, Error::Tip(id) if id == WITNESS),
            },
            "{fault}: {error}"
        );
    }
}
