// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Construct durable states for future cross-epoch installation. No test setup
//! is evidence that the reset and replacement are already atomic in production.

use super::*;
use crate::control_plane::{
    MetadataCommandLogHash, PendingMetadataCommandObservation, PendingMetadataCommandRecovery,
};
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandId, MetadataCommandPayload};
use crate::node_runtime::pg_store::command_log::{
    PeeringAbandonmentRestart as Recovery, PeeringSuccessorPhase as Phase,
    RetiredRemoteFinalizerSubject,
};
use crate::node_runtime::pg_store::CompletePendingInspectionError;
use crate::node_runtime::pg_store::PgStoreRecoveryContext;
use crate::types::AdmittedRouteEffectFence;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn observation(context: &ContextualCommand) -> PendingMetadataCommandObservation {
    let command = context.encode_command().unwrap();
    PendingMetadataCommandObservation::new(
        command.id().cluster_epoch(),
        NonZeroU64::new(command.id().log_index().get()).unwrap(),
        command.checksum_crc64(),
        command.command_sha256(),
    )
}

fn reject_digest_drift(
    pg: &PgStore,
    inspect: &impl Fn(&PgStore) -> Result<Recovery, CompletePendingInspectionError>,
    expected: Recovery,
) {
    let prefix = pg.metadata_command_replica_state().unwrap();
    // Neither mutation changes the command, slot, or applied-log position.
    // The MPU remains available to the same staging owner.
    for (damage, restore) in [
        (
            "UPDATE metadata_command_replica_state SET state_digest = ~state_digest",
            "UPDATE metadata_command_replica_state SET state_digest = ~state_digest",
        ),
        (
            "UPDATE multipart_uploads SET initiated_at = initiated_at + 1",
            "UPDATE multipart_uploads SET initiated_at = initiated_at - 1",
        ),
    ] {
        assert_eq!(pg.conn.execute(damage, []).unwrap(), 1);
        let drifted = pg.metadata_command_replica_state().unwrap();
        assert_eq!(drifted.applied_log_index, prefix.applied_log_index);
        assert_eq!(drifted.applied_log_hash, prefix.applied_log_hash);
        let error = inspect(pg).unwrap_err();
        assert!(
            matches!(
                error,
                CompletePendingInspectionError::Store(
                    StoreError::MetadataStateDigestMismatch { .. }
                )
            ),
            "{damage}: {error}"
        );
        assert_eq!(pg.conn.execute(restore, []).unwrap(), 1);
        assert_eq!(inspect(pg).unwrap(), expected);
    }
}

fn reject_expired_history(
    inspect: impl Fn() -> Result<Recovery, CompletePendingInspectionError>,
    expire_on_link: usize,
) {
    let seen = std::rc::Rc::new(std::cell::Cell::new(0));
    let count = seen.clone();
    let error = PgStore::test_before_historical_validation_link(
        move || {
            count.set(count.get() + 1);
            if count.get() == expire_on_link {
                PgStore::test_expire_prefix_validation_deadline();
            }
        },
        inspect,
    )
    .unwrap_err();
    assert!(
        matches!(
            error,
            CompletePendingInspectionError::Store(StoreError::OperationDeadlineExceeded { .. })
        ),
        "{error}"
    );
    assert_eq!(seen.get(), expire_on_link, "walk must stop at expiry");
}

#[test]
fn peering_receipt_inspection_serves_only_exact_durable_evidence_on_ordinary_dispatch() {
    use crate::node_runtime::clients::{
        LocalUnixStorageNodeClientAdmissionSettings, UnixStorageNodeClient,
    };
    use crate::storage_rpc::{
        complete_peering_receipt_removal::Request, complete_settled_prefix,
        decode_storage_rpc_frame, encode_metadata_command_state_response, StorageRpcMessageKind,
        StorageRpcMetadataCommandStateResponse, StorageRpcOperationDeadline,
    };
    use crate::storage_rpc_transport::StorageRpcClientEndpoint;
    let fixture = include_str!("../storage_rpc/testdata/peering_receipt_removal_rpc_v38_v2.hex")
        .lines()
        .next()
        .unwrap();
    let fixture = Request::decode(
        &decode_storage_rpc_frame(&crate::tests::frozen_hex_fixture(fixture))
            .unwrap()
            .payload,
    )
    .unwrap();
    let query = fixture.query();
    let route = fixture.route();
    let node = route.node;
    let dir = test_util::tempdir();
    let mut config = capture::config(&super::fixture(StagingTarget::DirectPut));
    config.cluster_epoch = route.epoch;
    config.node_id = node;
    config.route_map_validity = crate::RouteMapValidity::Until(
        crate::RouteMapValidUntilMs::new(crate::clock::current_time_millis() + 120_000).unwrap(),
    );
    for entry in &mut config.pg_routes {
        entry.cluster_epoch = route.epoch;
    }
    let (server, _, config) = super::complete_log_rpc::installed_config(&dir, config, false);
    let incarnation = server.advance_control_plane_node_incarnation().unwrap();
    server
        .install_control_plane_runtime_config(config.clone())
        .unwrap();
    let client = UnixStorageNodeClient::with_endpoint_rpc_admission_settings_and_auth(
        node,
        route.epoch,
        StorageRpcClientEndpoint::unpooled_unix_for_test(config.socket_path.clone()),
        LocalUnixStorageNodeClientAdmissionSettings::DEFAULT,
        Some(Arc::new(
            crate::StorageRpcClientAuthConfig::PeeringReceiptReader(
                super::complete_log_rpc::peering_receipt_reader_capability(route.epoch),
            ),
        )),
    );
    let request = |incarnation| {
        Request::new(
            complete_settled_prefix::Request {
                deadline: StorageRpcOperationDeadline::from_instant(
                    Instant::now() + Duration::from_secs(5),
                ),
                topology: complete_settled_prefix::topology_digest(&topology()),
                ..route
            },
            incarnation,
            [3; 16],
            query,
        )
        .unwrap()
    };
    let inspect = |request: Request| {
        std::thread::scope(|scope| {
            let listener = scope.spawn(|| server.accept_one());
            let reply = client.rpc_request(
                StorageRpcMessageKind::StagingPeeringReceiptRemovalInspect,
                request.encode(),
            );
            listener.join().unwrap().unwrap();
            reply
        })
    };
    assert!(
        inspect(request(incarnation)).is_err(),
        "absence is not evidence"
    );
    let storage = server.test_storage_node();
    let pg = query.pg.get();
    let source = query.source.pending();
    let applied_proof =
        encode_metadata_command_state_response(&StorageRpcMetadataCommandStateResponse {
            state: crate::metadata_command::MetadataCommandReplicaState {
                cluster_epoch: query.successor.cluster_epoch(),
                applied_log_index: query.prefix.applied_log_index(),
                applied_log_hash: query.prefix.applied_log_hash(),
                state_digest: query.prefix.state_digest(),
            },
        });
    storage.get_pg(pg).unwrap().conn.execute(
        "INSERT INTO metadata_command_peering_retirement_removals VALUES (0, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, NULL)",
        rusqlite::params![
            pg, node.as_u32(), source.cluster_epoch().get(), source.log_index(), source.command_checksum() as i64,
            source.command_sha256().as_slice(), query.successor.cluster_epoch().get(),
            query.successor.command_checksum() as i64, query.successor.command_sha256().as_slice(), applied_proof
        ],
    ).unwrap();
    let before = storage.get_pg(pg).unwrap().conn.total_changes();
    let exact = request(incarnation);
    exact.require_reply(&inspect(exact).unwrap()).unwrap();
    assert!(inspect(request(incarnation + 1)).is_err());
    let pg = storage.get_pg(pg).unwrap();
    assert_eq!(pg.conn.total_changes(), before);
    assert!(pg.conn.is_autocommit());
}

#[test]
fn staging_peering_abandonment_primary_installs_prefix_and_slot_atomically() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let node = NodeId::new(4);
        let topo = topology();
        let pg_id = fixture(multipart_target()).subject.object_pg;
        let open = || PgStore::open(dir.path(), pg_id.get()).unwrap();
        let pg = open();
        let owner = part::initialize(&pg, count);
        let raw = part::command(&pg, &owner);
        let source = abandonment::source_context(&raw);
        let report = PendingMetadataCommandRecovery::new(node, observation(&source));
        let origin = source.id().cluster_epoch();
        let destination = ClusterEpoch::new(origin.get() + 1).unwrap();
        let fence = AdmittedRouteEffectFence::unbounded(destination);
        let deadline = || Instant::now() + Duration::from_secs(60);
        let load = |pg: &PgStore| {
            pg.inspect_peering_abandonment_restart(
                node,
                &topo,
                report,
                destination,
                deadline(),
                fence,
            )
            .unwrap()
        };
        complete_application::anchor(&pg, source.id());
        install(&pg, &source);
        pg.test_record_complete_command_abandoned(node.as_u32(), &source.encode_command().unwrap())
            .unwrap();
        let prefix = pg.metadata_command_replica_state().unwrap();
        let tip = crate::control_plane::PgMetadataProof::from_carriers(
            prefix.applied_log_index,
            prefix.applied_log_hash,
            prefix.state_digest,
        );
        let install = |pg: &PgStore, tip| {
            pg.test_install_peering_abandonment_primary(
                &topo,
                &source,
                report,
                tip,
                deadline(),
                fence,
            )
        };
        let old = snapshot(&pg);
        assert_eq!(load(&pg), Recovery::OriginalSourcePending);
        let wrong_tip = crate::control_plane::PgMetadataProof {
            state_digest: crate::control_plane::CanonicalStateDigest::genesis(),
            ..tip
        };
        assert_ne!(wrong_tip, tip);
        let writes = pg.conn.total_changes();
        assert!(matches!(
            install(&pg, wrong_tip),
            Err(StoreError::MetadataCommandLogConflict { .. })
        ));
        assert_eq!(pg.conn.total_changes(), writes);

        // Route-sidecar failure comes after both the epoch reset and the
        // pending-slot UPDATE. Rollback must preserve the exact old holder.
        pg.conn
            .execute_batch(
                "CREATE TEMP TRIGGER reject_restart_sidecar
             BEFORE INSERT ON metadata_command_pending_route_dependencies
             BEGIN SELECT RAISE(ABORT, 'injected restart sidecar failure'); END",
            )
            .unwrap();
        let error = install(&pg, tip).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("injected restart sidecar failure"),
            "{error}"
        );
        assert_eq!(snapshot(&pg), old);
        assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
        assert_eq!(load(&pg), Recovery::OriginalSourcePending);
        assert!(pg.conn.is_autocommit());

        // Closing/reopening after the rollback drops the injected trigger
        // and proves that both the prefix and the old slot survived.
        drop(pg);
        let pg = open();
        pg.recover_complete_command_state(PgStoreRecoveryContext::for_node(node), &topo)
            .unwrap();
        assert_eq!(load(&pg), Recovery::OriginalSourcePending);
        let materialized = introduction::state(&pg);
        let history = complete_maintenance::log_state(&pg);
        install(&pg, tip).unwrap(); // Do not use the return value to discover custody.
        drop(pg);
        let pg = open();
        pg.recover_complete_command_state(PgStoreRecoveryContext::for_node(node), &topo)
            .unwrap();
        let Recovery::Successor(successor) = load(&pg) else {
            panic!("restart must discover the installed successor");
        };
        assert_eq!(successor.source(), report);
        assert_eq!(successor.successor().cluster_epoch(), destination);
        assert_eq!(successor.successor().log_index(), 1);
        assert_eq!(successor.phase(), Phase::Installed);
        assert_eq!(successor.prefix().applied_log_index(), 0);
        assert_eq!(
            successor.prefix().applied_log_hash(),
            MetadataCommandLogHash::genesis()
        );
        assert_eq!(successor.prefix().state_digest(), prefix.state_digest);
        assert_eq!(introduction::state(&pg), materialized);
        assert_eq!(complete_maintenance::log_state(&pg), history);
        let installed = snapshot(&pg);
        assert!(
            install(&pg, tip).is_err(),
            "the old source cannot install again"
        );
        assert_eq!(snapshot(&pg), installed);
        assert_eq!(load(&pg), Recovery::Successor(successor));
    }
}

#[test]
fn staging_peering_abandonment_primary_write_requires_current_selection_and_exact_store() {
    signed_peering_primary_write(0, ReplicaMode::InProcess);
}

#[test]
fn staging_peering_abandonment_primary_write_preserves_signed_cutoff_after_wall_step() {
    signed_peering_primary_write(
        3 * crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS,
        ReplicaMode::InProcess,
    );
}

#[test]
fn staging_peering_abandonment_accepts_only_current_primary_peer_over_unix() {
    signed_peering_primary_write(0, ReplicaMode::Converge);
}

#[test]
fn staging_peering_abandonment_rejects_disagreement_between_confirmed_replicas() {
    signed_peering_primary_write(0, ReplicaMode::Divergent);
}

#[test]
fn staging_peering_abandonment_releases_from_the_held_bucket_pg() {
    signed_peering_primary_write(0, ReplicaMode::LocalSamePg);
}

#[test]
fn staging_peering_abandonment_releases_from_a_distinct_local_bucket_pg() {
    signed_peering_primary_write(0, ReplicaMode::LocalOtherPg);
}

#[test]
fn staging_peering_abandonment_waits_for_lower_bucket_before_locking_object_pg() {
    signed_peering_primary_write(0, ReplicaMode::LocalLowerPg);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReplicaMode {
    InProcess,
    Converge,
    Divergent,
    LocalSamePg,
    LocalOtherPg,
    LocalLowerPg,
}

fn signed_peering_primary_write(wall_step_ms: u64, mode: ReplicaMode) {
    signed_peering_primary_write_with_terminal_restart(wall_step_ms, mode, TerminalRestart::Skip);
}

#[test]
fn staging_peering_abandonment_restart_finishes_remote_historical_release() {
    signed_peering_primary_write_with_terminal_restart(
        0,
        ReplicaMode::Converge,
        TerminalRestart::Current,
    );
}

#[test]
fn staging_peering_abandonment_restart_removes_live_receipt_after_map_advance() {
    signed_peering_primary_write_with_terminal_restart(
        0,
        ReplicaMode::Converge,
        TerminalRestart::Advanced,
    );
}

#[test]
fn staging_peering_abandonment_restart_finishes_ordered_local_historical_release() {
    for mode in [
        ReplicaMode::LocalSamePg,
        ReplicaMode::LocalOtherPg,
        ReplicaMode::LocalLowerPg,
    ] {
        signed_peering_primary_write_with_terminal_restart(0, mode, TerminalRestart::Current);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TerminalRestart {
    Skip,
    Current,
    Advanced,
}

fn signed_peering_primary_write_with_terminal_restart(
    wall_step_ms: u64,
    mode: ReplicaMode,
    terminal: TerminalRestart,
) {
    let restart_terminal = terminal != TerminalRestart::Skip;
    use crate::storage_rpc::{
        complete_abandoned_part_prepare, complete_peering_abandonment as preflight,
        complete_peering_abandonment_restart, complete_settled_prefix, StorageRpcOperationDeadline,
    };
    let dir = test_util::tempdir();
    let copy_dir = test_util::tempdir();
    let replica_dir = test_util::tempdir();
    let node = NodeId::new(4);
    let replica = NodeId::new(2);
    let topo = topology();
    let mut template = fixture(multipart_target());
    let local_release = matches!(
        mode,
        ReplicaMode::LocalSamePg | ReplicaMode::LocalOtherPg | ReplicaMode::LocalLowerPg
    );
    if local_release {
        // Select both strict orderings independently of the default key.
        template.subject.bucket = (0..256)
            .map(|index| {
                crate::BucketName::try_from(format!("peering-lock-order-{index}").as_str()).unwrap()
            })
            .find(|bucket| (1..7).contains(&topo.bucket_pg_for(bucket)))
            .unwrap();
        let bucket = &template.subject.bucket;
        let bucket_pg = topo.bucket_pg_for(bucket);
        template.subject.key = (0..256)
            .map(|index| crate::tests::object_key(format!("peering-co-located-{index}")))
            .find(|key| {
                let object_pg = topo.object_pg_for(bucket, key);
                match mode {
                    ReplicaMode::LocalSamePg => object_pg == bucket_pg,
                    ReplicaMode::LocalOtherPg => object_pg < bucket_pg,
                    ReplicaMode::LocalLowerPg => object_pg > bucket_pg,
                    _ => unreachable!(),
                }
            })
            .unwrap();
        template.subject.object_pg = PgId::new(topo.object_pg_for(bucket, &template.subject.key));
    }
    let subject = template.subject.clone();
    let pg_id = subject.object_pg;
    let foreign = PgStore::open(dir.path(), pg_id.get()).unwrap();
    let owner = if local_release {
        let (owner, command) = introduction::setup_from_fixture(
            &foreign,
            template,
            crate::tests::metadata_only_test_encryption(),
            |_| {},
        );
        foreign.conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        super::super::super::descriptor::apply_introduction_for_test(
            &foreign, &topo, &command, &owner,
        )
        .unwrap();
        part::append_segments(&foreign, owner, 2)
    } else {
        part::initialize(&foreign, 2)
    };
    let raw = part::command(&foreign, &owner);
    let proof = raw
        .payload()
        .primary_bucket_write_reservation_proof()
        .unwrap()
        .clone();
    let bucket_pg = PgId::new(topo.bucket_pg_for(&proof.bucket));
    let source = abandonment::source_context(&raw);
    let encoded = source.encode_command().unwrap();
    let report = PendingMetadataCommandRecovery::new(node, observation(&source));
    let old_epoch = source.id().cluster_epoch();
    let destination = ClusterEpoch::new(old_epoch.get() + 1).unwrap();
    if mode == ReplicaMode::LocalSamePg {
        terminal_release::seed_pg_reservations(&foreign, &proof, None);
    }
    complete_application::anchor(&foreign, source.id());
    let mut config = capture::config(&owner);
    config.cluster_epoch = destination;
    config.route_map_validity = crate::RouteMapValidity::Until(
        crate::RouteMapValidUntilMs::new(crate::clock::current_time_millis() + 120_000).unwrap(),
    );
    let mut prior = config.pg_routes[pg_id.get() as usize].clone();
    prior.cluster_epoch = old_epoch;
    config.historical_pg_routes.push(prior);
    for route in &mut config.pg_routes {
        route.cluster_epoch = destination;
        if route.pg_id == pg_id.get() {
            route.state = PgState::Peering;
        }
    }
    config
        .pending_metadata_command_recoveries
        .push((pg_id, report));
    let (mut server, client) =
        application_sender::replica_from_pg(false, &foreign, &config, &copy_dir, node);
    let (replica_server, replica_client) =
        application_sender::replica_from_pg(false, &foreign, &config, &replica_dir, replica);
    let other_replicas: Vec<_> = if mode != ReplicaMode::InProcess {
        [0, 3, 1]
            .map(|id| {
                let dir = test_util::tempdir();
                let node = NodeId::new(id);
                let (server, client) =
                    application_sender::replica_from_pg(false, &foreign, &config, &dir, node);
                (node, server, client, dir)
            })
            .into()
    } else {
        Vec::new()
    };
    let replica_storage = replica_server.test_storage_node();
    let storage = server.test_storage_node();
    if matches!(mode, ReplicaMode::Converge | ReplicaMode::Divergent) {
        assert_ne!(bucket_pg, pg_id);
        terminal_release::seed_pg_reservations(
            &replica_storage.get_pg(bucket_pg.get()).unwrap(),
            &proof,
            None,
        );
    }
    let original_prefix = {
        let pg = storage.get_pg(pg_id.get()).unwrap();
        install(&pg, &source);
        pg.test_record_complete_command_abandoned(node.as_u32(), &encoded)
            .unwrap();
        pg.metadata_command_replica_state().unwrap()
    };
    let heartbeat = server
        .control_plane_heartbeat(1, 1_000)
        .unwrap()
        .pg_observations
        .into_iter()
        .find(|observation| observation.pg_id == pg_id)
        .unwrap();
    let cutoff = deadline();
    let route = complete_settled_prefix::Request {
        node,
        pg: pg_id,
        epoch: destination,
        topology: complete_settled_prefix::topology_digest(&topo),
        // Make this the authority's limiting signed bound, distinct
        // from both the local work deadline and the cohort leases.
        deadline: StorageRpcOperationDeadline::from_instant(
            Instant::now() + Duration::from_secs(7),
        ),
    };
    let probe = complete_peering_abandonment_restart::Request::new(route, report).unwrap();
    let new_snapshot = |endpoint, observed| {
        let mut snapshot =
            crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
                probe,
                endpoint,
                observed,
                &topo,
                (mode != ReplicaMode::InProcess && bucket_pg != pg_id)
                    .then_some((bucket_pg, if local_release { node } else { replica })),
            );
        snapshot.test_set_peering_member_endpoint(
            replica,
            &replica_client
                .test_execution_endpoint()
                .advertised_endpoint(),
        );
        for (node, _, peer, _) in &other_replicas {
            snapshot.test_set_peering_member_endpoint(
                *node,
                &peer.test_execution_endpoint().advertised_endpoint(),
            );
        }
        snapshot
    };
    let endpoint = client.test_execution_endpoint().advertised_endpoint();
    let authority = new_snapshot(&endpoint, heartbeat);
    let replaced = new_snapshot("/unused/replaced.sock", heartbeat);
    let nomination = authority
        .nominate_peering_abandonment_destination(
            pg_id,
            report,
            crate::clock::current_time_millis(),
        )
        .unwrap();
    let request = |prefix| preflight::Request {
        prefix,
        source: complete_abandoned_part_prepare::Request {
            route,
            source_index: source.id().log_index(),
            source_checksum: encoded.checksum_crc64(),
            source: encoded.bytes(),
        },
    };
    let original_request = request(original_prefix);
    let state = || {
        let pg = storage.get_pg(pg_id.get()).unwrap();
        (snapshot(&pg), pg.conn.total_changes())
    };
    let before = state();
    assert!(server
        .test_with_peering_primary_write_authority(
            &replaced,
            &nomination,
            &original_request,
            cutoff,
            |_, _| panic!("changed authority must not reach SQLite"),
        )
        .is_err());
    let crossed_request = request(crate::metadata_command::MetadataCommandReplicaState {
        state_digest: crate::control_plane::CanonicalStateDigest::genesis(),
        ..original_prefix
    });
    assert!(server
        .test_with_peering_primary_write_authority(
            &authority,
            &nomination,
            &crossed_request,
            cutoff,
            |_, _| panic!("a crossed prefix must not mint write authority"),
        )
        .is_err());
    assert!(matches!(
        server.test_with_peering_primary_write_authority(
            &authority,
            &nomination,
            &original_request,
            Instant::now(),
            |_, _| panic!("expired authority must not reach SQLite"),
        ),
        Err(StoreError::OperationDeadlineExceeded { .. })
    ));
    assert_eq!(state(), before);
    assert_eq!(server.advance_control_plane_node_incarnation().unwrap(), 1);
    let receipt_authority_socket = copy_dir.path().join("configured-retirement-authority.sock");
    if !local_release {
        let reader = |cluster: &str, node_id: NodeId, incarnation, authenticated| {
            crate::ControlPlaneStorageNodeClient::with_socket_paths(
                [receipt_authority_socket.clone()],
                Some(cluster),
                node_id.as_u32(),
                incarnation,
                if authenticated {
                    vec![
                        crate::control_plane::ControlPlaneStorageNodeAuthCredentialInput {
                            node_id,
                            credential_id: format!("storage-node-{}", node_id.as_u32()),
                            credential_version: 1,
                            secret: format!("storage-node-{}-secret", node_id.as_u32())
                                .into_bytes(),
                        },
                    ]
                } else {
                    Vec::new()
                },
                None,
            )
            .unwrap()
        };
        for crossed in [
            reader("wrong-control-plane-cluster", node, 1, true),
            reader("complete-log-rpc-test", replica, 1, true),
            reader("complete-log-rpc-test", node, 2, true),
            reader("complete-log-rpc-test", node, 1, false),
        ] {
            assert!(matches!(server.test_configure_peering_retirement_reader(crossed), Err(crate::storage_node_server::StorageNodeServerError::PeeringRetirementReaderIdentityMismatch)));
        }
        server
            .test_configure_peering_retirement_reader(reader(
                "complete-log-rpc-test",
                node,
                1,
                true,
            ))
            .unwrap();
    }
    let map = authority
        .runtime_map(crate::clock::current_time_millis())
        .unwrap();
    assert_eq!(
        replica_server
            .advance_control_plane_node_incarnation()
            .unwrap(),
        1
    );
    let crossed_replica_map = replaced
        .runtime_map(crate::clock::current_time_millis())
        .unwrap();
    replica_server
        .test_install_peering_selection_map(&crossed_replica_map)
        .unwrap();
    let installed_config = server.test_install_peering_selection_map(&map).unwrap();

    // Pause after the authority signs a valid selection. A validity-only
    // local publication can complete while selection is in flight, but may
    // not let the returned selection enter the old local route section.
    let (signed, saw_signed) = std::sync::mpsc::channel();
    let (resume, resumed) = std::sync::mpsc::channel();
    let (authority_client, authority_thread) =
        authority.clone().test_peering_selection_authority_client(
            &copy_dir.path().join("authority-race.sock"),
            node,
            move || {
                signed.send(()).unwrap();
                resumed.recv_timeout(Duration::from_secs(4)).unwrap();
            },
        );
    std::thread::scope(|scope| {
        let pending = scope.spawn(|| {
            server.test_with_authenticated_peering_primary_write_authority(
                &authority_client,
                &original_request,
                cutoff,
                |_, _| panic!("selection cannot survive a local publication"),
            )
        });
        saw_signed.recv_timeout(Duration::from_secs(4)).unwrap();
        assert_eq!(
            server.test_install_peering_selection_map(&map).unwrap(),
            installed_config
        );
        resume.send(()).unwrap();
        assert!(pending.join().unwrap().is_err());
    });
    authority_thread.join().unwrap();
    assert_eq!(state(), before);
    // The identical raw config does not retain the full map's authority.
    server
        .install_control_plane_runtime_config(installed_config.clone())
        .unwrap();
    assert!(server
        .test_with_authenticated_peering_primary_write_authority(
            &authority_client,
            &original_request,
            cutoff,
            |_, _| panic!("raw local config must not mint primary authority"),
        )
        .is_err());
    server.test_install_peering_selection_map(&map).unwrap();
    let authority_incarnation = authority.authority_incarnation();
    let (authority_client, authority_thread) = authority.test_peering_selection_authority_client(
        &copy_dir.path().join("authority-install.sock"),
        node,
        || {},
    );
    let run = || {
        server
        .test_with_authenticated_peering_primary_write_authority(
            &authority_client,
            &original_request,
            cutoff,
            |pg, permit| {
                let before = snapshot(&foreign);
                if local_release {
                    assert_eq!(
                        permit.test_prelocked_bucket().map(PgStore::pg_id),
                        (bucket_pg < pg_id).then_some(bucket_pg.get())
                    );
                }
                assert!(matches!(
                    foreign.install_admitted_peering_abandonment_primary(permit),
                    Err(StoreError::RouteCapabilitySubjectMismatch { .. })
                ));
                assert_eq!(snapshot(&foreign), before);
                let skew = crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS;
                let expected_delivery_cutoff = original_request.source.route.deadline
                    .portable_wall_valid_until_ms - skew;
                // Move wall time after the signed selection was verified
                // while keeping the admitted monotonic route unchanged.
                let installed = crate::clock::with_time_and_monotonic_override(
                    crate::clock::current_time_millis() + wall_step_ms,
                    crate::clock::monotonic_time_millis(),
                    || pg.install_admitted_peering_abandonment_primary(permit).unwrap(),
                );
                let prefix = installed.state();
                assert_eq!(prefix.cluster_epoch, destination);
                let inspect = || {
                    let Recovery::Successor(successor) = pg
                    .inspect_peering_abandonment_restart(
                        node,
                        &topo,
                        report,
                        destination,
                        cutoff,
                        AdmittedRouteEffectFence::unbounded(destination),
                    )
                    .unwrap()
                    else {
                        panic!("expected installed custody")
                    };
                    successor
                };
                let successor = inspect();
                assert_eq!(successor.phase(), Phase::Installed);
                assert_eq!(successor.source(), report);

                let (bytes, checksum) = pg.conn.query_row(
                    "SELECT command_bytes, command_checksum FROM metadata_command_pending_slot",
                    [], |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?)),
                ).unwrap();
                let MetadataCommandPayload::AbortStreamUpload(mut abort) =
                    abandonment::cleanup(pg, &owner, &raw).payload().clone() else { unreachable!() };
                assert_eq!(abort.staged_segments.len(), 2);
                abort.staged_segments.pop().unwrap();
                let crossed = MetadataCommandEnvelope::new(
                    MetadataCommandId::new(destination, pg_id, MetadataCommandLogIndex::new(1).unwrap()),
                    MetadataCommandPayload::AbortStreamUpload(abort),
                );
                let crossed = ContextualCommand::abandoned_part(
                    crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource::capture_for_test(&raw)
                        .unwrap().bind_cleanup(crossed, &topo).unwrap(),
                    &topo,
                ).unwrap();
                let crossed = crossed.encode_command().unwrap();
                let write_slot = |bytes: &[u8], crc: i64| {
                    pg.conn.execute(
                        "UPDATE metadata_command_pending_slot SET command_bytes = ?1, command_checksum = ?2",
                        rusqlite::params![bytes, crc],
                    ).unwrap();
                };
                let reject_crossed_slot = || {
                    // Keep the original CRC column in one case so that
                    // matching the position and stored CRC alone cannot pass.
                    for crc in [crossed.checksum_crc64() as i64, checksum] {
                        write_slot(crossed.bytes(), crc);
                        let before = (snapshot(pg), pg.conn.total_changes());
                        assert!(matches!(
                            installed.test_start_publication(|_| panic!("crossed slot reached the publication trial or marker")),
                            Err(StoreError::MetadataCommandLogConflict { .. })
                        ));
                        assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
                    }
                    write_slot(&bytes, checksum);
                };
                reject_crossed_slot();
                let session_exists = |store: &PgStore| store.conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM stream_uploads WHERE session_id = ?1)",
                    [&owner.subject.id.attempt],
                    |row| row.get::<_, bool>(0),
                ).unwrap();
                assert!(session_exists(pg));

                let installed_state = snapshot(pg);
                let injected = |diagnostic: &str| StoreError::Io {
                    context: "test Peering primary publication",
                    source: std::io::Error::other(diagnostic),
                };
                for failure in ["after-trial", "before-commit"] {
                    assert!(matches!(
                        installed.test_start_publication(|stage| {
                            if stage == "after-trial" {
                                assert!(!session_exists(pg), "trial must actually apply the closure");
                            } else if stage == "before-commit" {
                                assert!(session_exists(pg), "trial must roll back before marking");
                            }
                            if stage == failure { Err(injected(failure)) } else { Ok(()) }
                        }),
                        Err(StoreError::Io { source, .. }) if source.to_string() == failure
                    ));
                    assert_eq!(snapshot(pg), installed_state);
                    assert_eq!(inspect().phase(), Phase::Installed);
                }
                let expiry = PgStore::test_with_prefix_validation_bounds(
                    (4096, 100_000, 16 * 1024 * 1024),
                    || {},
                    || installed.test_start_publication(|stage| {
                        if stage == "before-commit" {
                            PgStore::test_expire_prefix_validation_deadline();
                        }
                        Ok(())
                    }),
                );
                assert!(matches!(expiry, Err(StoreError::OperationDeadlineExceeded { .. })));
                assert_eq!(snapshot(pg), installed_state);

                let materialized = introduction::state(pg);
                let history = complete_maintenance::log_state(pg);
                assert!(matches!(
                    installed.test_start_publication(|stage| {
                        if stage == "after-commit" { Err(injected("lost marker reply")) } else { Ok(()) }
                    }),
                    Err(StoreError::Io { source, .. }) if source.to_string() == "lost marker reply"
                ));
                let published = inspect();
                assert_eq!(published.phase(), Phase::PublicationStarted);
                assert_eq!(published.successor(), successor.successor());
                assert_eq!(published.prefix(), successor.prefix());
                assert_eq!(introduction::state(pg), materialized);
                assert_eq!(complete_maintenance::log_state(pg), history);
                reject_crossed_slot();
                let before = (snapshot(pg), pg.conn.total_changes());
                let confirmed = installed
                    .test_start_publication(|_| panic!("exact marker replay must not run trial or write"))
                    .unwrap();
                assert_eq!(confirmed.identity(), successor.successor());
                assert_eq!((snapshot(pg), pg.conn.total_changes()), before);

                assert!(confirmed.replica_delivery(node).is_err());
                assert!(confirmed.replica_delivery(NodeId::new(99)).is_err());
                let delivery = confirmed.replica_delivery(replica).unwrap();
                assert_eq!(
                    delivery.cutoff().portable_wall_valid_until_ms,
                    expected_delivery_cutoff
                );
                let prepared = delivery.test_prepare_remote_payload().unwrap();
                let received = crate::storage_rpc::complete_peering_replica_delivery::ReceivedRequest::decode(
                    prepared.bytes(),
                ).unwrap();
                let wire = received.request();
                assert_eq!(wire.route.node, replica);
                assert_eq!(wire.route.deadline, delivery.cutoff());
                assert_eq!(wire.source, report);
                assert_eq!(wire.old_prefix, original_prefix);
                assert_eq!(wire.successor_checksum, confirmed.identity().command_checksum());
                assert_eq!(wire.successor_sha256, confirmed.identity().command_sha256());
                assert_eq!(wire.successor, bytes);
                assert!(matches!(
                    server.test_receive_peering_replica_delivery(&delivery, |_| panic!("wrong recipient reached apply")),
                    Err(StoreError::RouteCapabilitySubjectMismatch { .. })
                ));
                assert_eq!((snapshot(pg), pg.conn.total_changes()), before);

                let replica_state = || {
                    let store = replica_storage.get_pg(pg_id.get()).unwrap();
                    (snapshot(&store), store.conn.total_changes())
                };
                {
                    let store = replica_storage.get_pg(pg_id.get()).unwrap();
                    // A replica records the tombstone without an old pending slot.
                    store.test_record_complete_command_abandoned(replica.as_u32(), &encoded).unwrap();
                    assert_eq!(store.metadata_command_replica_state().unwrap(), original_prefix);
                }
                let admitted_before = replica_state();
                assert!(matches!(
                    replica_server.test_receive_peering_replica_delivery(&delivery, |_| panic!("crossed full map admitted replica mutation")),
                    Err(StoreError::RouteCapabilitySubjectMismatch { .. })
                ));
                let exact_config = replica_server.test_install_peering_selection_map(&map).unwrap();
                replica_server.install_control_plane_runtime_config(exact_config).unwrap();
                assert!(matches!(
                    replica_server.test_receive_peering_replica_delivery(&delivery, |_| panic!("bare config admitted replica mutation")),
                    Err(StoreError::RouteCapabilitySubjectMismatch { .. })
                ));
                replica_server.test_install_peering_selection_map(&map).unwrap();
                assert_eq!(replica_state(), admitted_before);
                let expired = crate::clock::with_time_and_monotonic_override(
                    delivery.cutoff().portable_wall_valid_until_ms,
                    crate::clock::monotonic_time_millis(),
                    || {
                        permit.require_effect(pg).unwrap();
                        replica_server.test_receive_peering_replica_delivery(&delivery, |_| panic!("expired delivery reached apply"))
                    },
                );
                assert!(matches!(
                    expired,
                    Err(StoreError::RouteMapExpired { .. } | StoreError::OperationDeadlineExceeded { .. })
                ));
                assert_eq!(replica_state(), admitted_before);

                if mode != ReplicaMode::InProcess {
                    use crate::node_runtime::pg_store::{ApplicationObservation, CompleteApplicationSendError};
                    use crate::storage_rpc::StorageRpcErrorCode;
                    let send = |client: &crate::node_runtime::clients::UnixStorageNodeClient, bytes: &[u8]| {
                        std::thread::scope(|scope| {
                            let accept = scope.spawn(|| replica_server.accept_one());
                            let response = client.test_peering_replica_delivery_request_until(bytes.to_vec(), deadline()).unwrap();
                            accept.join().unwrap().unwrap();
                            response
                        })
                    };
                    let peer = |node, incarnation| super::super::complete_log_rpc::peering_replica_client(
                        &replica_client, replica, destination, node, incarnation,
                    );
                    for caller in [peer(4, 0), peer(4, 2), peer(3, 1)] {
                        let rejection = send(&caller, prepared.bytes()).unwrap_err();
                        assert_eq!(rejection.code, StorageRpcErrorCode::StaleShardLocation);
                        assert_eq!(replica_state(), admitted_before);
                    }
                    let primary = peer(4, 1);
                    let probe = wire.prepare_probe().unwrap();
                    let inspect_remote = |client: &crate::node_runtime::clients::UnixStorageNodeClient, bytes: &[u8]| {
                        std::thread::scope(|scope| {
                            let accept = scope.spawn(|| replica_server.accept_one());
                            let reply = client.test_peering_replica_progress_request_until(bytes.to_vec(), deadline()).unwrap();
                            accept.join().unwrap().unwrap();
                            reply
                        })
                    };
                    use crate::storage_rpc::complete_peering_replica_delivery::Progress;
                    for caller in [peer(4, 0), peer(4, 2), peer(3, 1)] {
                        assert_eq!(inspect_remote(&caller, probe.bytes()).unwrap_err().code, StorageRpcErrorCode::StaleShardLocation);
                    }
                    assert_eq!(send(&primary, probe.bytes()).unwrap_err().code, StorageRpcErrorCode::PayloadDecode);
                    assert_eq!(inspect_remote(&primary, prepared.bytes()).unwrap_err().code, StorageRpcErrorCode::PayloadDecode);
                    let reply = inspect_remote(&primary, probe.bytes()).unwrap();
                    assert_eq!(probe.decode_progress(&reply).unwrap(), Progress::HistoricalTip);
                    assert_eq!(delivery.remote_observation(), ApplicationObservation::NoAttemptObserved);
                    assert_eq!(replica_state(), admitted_before);
                    for bad_wire in [
                        crate::storage_rpc::complete_peering_replica_delivery::Request {
                            route: complete_settled_prefix::Request {
                                deadline: StorageRpcOperationDeadline { portable_wall_valid_until_ms: 1 },
                                ..wire.route
                            },
                            ..wire
                        },
                        crate::storage_rpc::complete_peering_replica_delivery::Request {
                            source: PendingMetadataCommandRecovery::new(node, PendingMetadataCommandObservation::new(
                                report.pending().cluster_epoch(),
                                NonZeroU64::new(report.pending().log_index()).unwrap(),
                                report.pending().command_checksum(),
                                [0xe1; 32],
                            )),
                            ..wire
                        },
                    ] {
                        assert!(send(&primary, bad_wire.prepare().unwrap().bytes()).is_err());
                        assert!(inspect_remote(&primary, bad_wire.prepare_probe().unwrap().bytes()).is_err());
                        assert_eq!(replica_state(), admitted_before);
                    }
                    let wrong_endpoint = super::super::complete_log_rpc::peering_replica_client(
                        &client, replica, destination, 4, 1,
                    );
                    for crossed in [&wrong_endpoint, &peer(4, 2)] {
                        assert!(matches!(
                            delivery.send_remote(crossed),
                            Err(CompleteApplicationSendError::NotSent(StoreError::RouteCapabilitySubjectMismatch { .. }))
                        ));
                        assert_eq!(delivery.remote_observation(), ApplicationObservation::NoAttemptObserved);
                    }
                    let lost = std::thread::scope(|scope| {
                        let accept = scope.spawn(|| replica_server.test_accept_one_peering_replica_with_lost_reply());
                        let reply = delivery.send_remote(&primary);
                        accept.join().unwrap().unwrap();
                        reply
                    });
                    assert!(matches!(lost, Err(CompleteApplicationSendError::Unconfirmed(_))), "{lost:?}");
                    assert_eq!(delivery.remote_observation(), ApplicationObservation::Unconfirmed);
                    let reject_incomplete = || {
                        assert!(matches!(
                            confirmed.test_apply_primary(|_| panic!("unconfirmed cohort reached primary SQL")),
                            Err(StoreError::MetadataCommandContention { context: "Peering abandonment replica cohort not confirmed" })
                        ));
                        assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
                    };
                    reject_incomplete();
                    let applied = {
                        let store = replica_storage.get_pg(pg_id.get()).unwrap();
                        let state = store.metadata_command_replica_state().unwrap();
                        assert_eq!(state.cluster_epoch, destination);
                        assert_eq!(state.applied_log_index, 1);
                        assert!(!session_exists(&store));
                        state
                    };
                    let replica_after = replica_state();
                    let observed = inspect_remote(&primary, probe.bytes()).unwrap();
                    assert_eq!(probe.decode_progress(&observed).unwrap(), Progress::Applied(applied));
                    assert!(prepared.decode_confirmation(&observed).is_err());
                    assert_eq!(delivery.remote_observation(), ApplicationObservation::Unconfirmed,
                        "a diagnostic probe is not a sender acknowledgement");
                    assert_eq!(replica_state(), replica_after);
                    let marker = installed.test_start_publication(|_| panic!("marker is already committed")).unwrap();
                    let retry = marker.replica_delivery(replica).unwrap();
                    assert_eq!(retry.remote_observation(), ApplicationObservation::Unconfirmed);
                    assert_eq!(marker.replica_delivery(NodeId::new(3)).unwrap().remote_observation(), ApplicationObservation::NoAttemptObserved);
                    assert_eq!(retry.test_prepare_remote_payload().unwrap().bytes(), prepared.bytes());
                    assert!(matches!(retry.send_remote(&wrong_endpoint), Err(CompleteApplicationSendError::NotSent(_))));
                    assert_eq!(retry.remote_observation(), ApplicationObservation::Unconfirmed);
                    let replica_confirmed = std::thread::scope(|scope| {
                        let accept = scope.spawn(|| replica_server.accept_one());
                        let reply = retry.send_remote(&primary);
                        accept.join().unwrap().unwrap();
                        reply
                    }).unwrap();
                    assert_eq!(replica_confirmed, applied);
                    assert_eq!(retry.remote_observation(), ApplicationObservation::Applied);
                    assert_eq!(delivery.remote_observation(), ApplicationObservation::Applied);
                    // No listener worker: confirmed work must skip dispatch.
                    assert_eq!(delivery.send_remote(&primary).unwrap(), applied);
                    assert_eq!(replica_state(), replica_after);
                    assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
                    for (index, (peer_node, peer_server, peer_client, _)) in other_replicas.iter().enumerate() {
                        reject_incomplete();
                        assert_eq!(peer_server.advance_control_plane_node_incarnation().unwrap(), 1);
                        peer_server.test_install_peering_selection_map(&map).unwrap();
                        let storage = peer_server.test_storage_node();
                        {
                            let store = storage.get_pg(pg_id.get()).unwrap();
                            store.test_record_complete_command_abandoned(peer_node.as_u32(), &encoded).unwrap();
                            assert_eq!(store.metadata_command_replica_state().unwrap(), original_prefix);
                        }
                        let outbound = super::super::complete_log_rpc::peering_replica_client(
                            peer_client, *peer_node, destination, 4, 1,
                        );
                        let other = marker.replica_delivery(*peer_node).unwrap();
                        let divergent = mode == ReplicaMode::Divergent && index + 1 == other_replicas.len();
                        if divergent {
                            peer_server.set_response_frame_test_hook(Arc::new(|kind, frame| {
                                assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringReplicaDelivery);
                                // Change only the digest of this authenticated
                                // reply, not its command, index, hash or request binding.
                                *frame.payload.last_mut().unwrap() ^= 1;
                            }));
                        }
                        let state = std::thread::scope(|scope| {
                            let accept = scope.spawn(|| peer_server.accept_one());
                            let reply = other.send_remote(&outbound);
                            accept.join().unwrap().unwrap();
                            reply
                        }).unwrap();
                        if divergent {
                            assert_eq!(state.cluster_epoch, applied.cluster_epoch);
                            assert_eq!(state.applied_log_index, applied.applied_log_index);
                            assert_eq!(state.applied_log_hash, applied.applied_log_hash);
                            assert_ne!(state.state_digest, applied.state_digest);
                            assert_eq!(other.remote_observation(), ApplicationObservation::Applied);
                        } else {
                            assert_eq!(state, applied);
                        }
                    }
                    if mode == ReplicaMode::Divergent {
                        assert!(matches!(
                            confirmed.test_apply_primary(|_| panic!("divergent cohort reached primary mutation")),
                            Err(StoreError::RouteCapabilitySubjectMismatch { .. })
                        ));
                        assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
                        return;
                    }

                    pg.conn.execute("UPDATE metadata_command_pending_slot SET publication_started = 0", []).unwrap();
                    let cleared = (snapshot(pg), pg.conn.total_changes());
                    assert!(matches!(
                        confirmed.test_apply_primary(|_| panic!("primary apply without the durable marker")),
                        Err(StoreError::MetadataCommandLogConflict { .. })
                    ));
                    assert_eq!((snapshot(pg), pg.conn.total_changes()), cleared);
                    pg.conn.execute("UPDATE metadata_command_pending_slot SET publication_started = 1", []).unwrap();
                    let rollback = confirmed.test_apply_primary(|stage| {
                        if stage == "before-commit" {
                            assert!(!session_exists(pg), "the primary closure must have applied inside the transaction");
                            Err(injected("rollback primary apply"))
                        } else {
                            Ok(())
                        }
                    });
                    assert!(matches!(rollback, Err(StoreError::Io { source, .. }) if source.to_string() == "rollback primary apply"));
                    assert_eq!(snapshot(pg), before.0);
                    assert!(session_exists(pg));

                    let lost = confirmed.test_apply_primary(|stage| {
                        if stage == "after-commit" { Err(injected("lost primary apply reply")) } else { Ok(()) }
                    });
                    assert!(matches!(lost, Err(StoreError::Io { source, .. }) if source.to_string() == "lost primary apply reply"));
                    assert_eq!(pg.metadata_command_replica_state().unwrap(), applied);
                    assert!(!session_exists(pg));
                    let primary_applied = inspect();
                    assert_eq!(primary_applied.phase(), Phase::Applied);
                    assert_eq!(primary_applied.successor(), confirmed.identity());
                    let after_apply = (snapshot(pg), pg.conn.total_changes());
                    let replay = confirmed.test_apply_primary(|_| panic!("apply replay must not mutate")).unwrap();
                    assert_eq!(replay.state(), applied);
                    assert_eq!((snapshot(pg), pg.conn.total_changes()), after_apply);

                    use crate::node_runtime::pg_store::{
                        TerminalReservationObservation as Release,
                        TerminalSlotRetirementObservation as Retirement,
                    };
                    use crate::node_runtime::traits::PgMetadataStore;
                    let held_bucket = if local_release && bucket_pg == pg_id {
                        Some(pg)
                    } else {
                        permit.test_prelocked_bucket()
                    };
                    if matches!(mode, ReplicaMode::LocalOtherPg | ReplicaMode::LocalLowerPg) {
                        assert_ne!(bucket_pg, pg_id);
                        // This metadata-only bucket PG is not a participant in
                        // the replicated object-prefix fixture above.
                        if let Some(held) = held_bucket {
                            terminal_release::seed_pg_reservations(held, &proof, None);
                        } else {
                            terminal_release::seed_pg_reservations(&storage.get_pg(bucket_pg.get()).unwrap(), &proof, None);
                        }
                    }
                    let with_release_store = |action: &dyn Fn(&PgStore)| {
                        if let Some(held) = held_bucket {
                            action(held);
                        } else {
                            let bucket_node = if local_release { &storage } else { &replica_storage };
                            action(&bucket_node.get_pg(bucket_pg.get()).unwrap());
                        }
                    };
                    let bucket_reservations = || {
                        if let Some(held) = held_bucket {
                            held.durable_bucket_write_reservations(&proof.bucket).unwrap()
                        } else {
                            let bucket_node = if local_release { &storage } else { &replica_storage };
                            bucket_node.get_pg(bucket_pg.get()).unwrap()
                                .durable_bucket_write_reservations(&proof.bucket).unwrap()
                        }
                    };
                    let original_proofs = bucket_reservations();
                    assert!(original_proofs.iter().any(|record| proof.matches_record(record)));
                    let independent: Vec<_> = original_proofs.iter().filter(|row| !proof.matches_record(row)).cloned().collect();
                    assert_eq!(independent.len(), 1);
                    if restart_terminal {
                        // End the installing primary section without
                        // releasing the proof or clearing the marked slot.
                        return;
                    }
                    let reject_retirement = || {
                        assert!(matches!(
                            replay.test_retire_primary(|_| panic!("unconfirmed release reached retirement")),
                            Err(StoreError::RouteCapabilitySubjectMismatch { .. })
                        ));
                        assert_eq!((snapshot(pg), pg.conn.total_changes()), after_apply);
                    };
                    reject_retirement();
                    assert!(replay.test_release_finalizer(Some(&client)).is_err());
                    assert!(replay.test_release_finalizer(Some(&primary)).is_err(), "the peer signer cannot perform retained proof release");
                    assert_eq!(replay.finalizer_release(), Release::NoAttemptObserved);
                    assert_eq!(bucket_reservations(), original_proofs);
                    if local_release {
                        let change_token = |token: &str| {
                            with_release_store(&|store| {
                                assert_eq!(store.conn.execute(
                                    "UPDATE bucket_write_reservations SET owner_token = ?1 WHERE bucket_name = ?2 AND reservation_id = ?3",
                                    rusqlite::params![token, proof.bucket.as_str(), proof.reservation_id],
                                ).unwrap(), 1);
                            });
                        };
                        change_token("crossed-local-proof");
                        let corrupted = bucket_reservations();
                        assert!(matches!(
                            replay.test_release_finalizer(None),
                            Err(crate::BucketSnapshotLoadError::Metadata(crate::MetadataError::BucketWriteReservationConflict { .. }))
                        ));
                        assert_eq!(replay.finalizer_release(), Release::Unconfirmed);
                        assert_eq!(bucket_reservations(), corrupted);
                        assert!(replay.test_retire_primary(|_| panic!("conflicting local proof reached retirement")).is_err());
                        change_token(&proof.owner_token);
                        use std::sync::atomic::{AtomicBool, Ordering};
                        let sql_attempted = Arc::new(AtomicBool::new(false));
                        let observed_sql = Arc::clone(&sql_attempted);
                        let (result, cutoffs) = crate::node_runtime::clients::UnixStorageNodeClient::test_observe_proof_release_deadlines(|| {
                            PgStore::test_with_before_proof_release_effect_hook(
                                move |in_transaction, deadline| {
                                    assert!(in_transaction);
                                    assert!(deadline.is_some(), "local SQL release must be bounded");
                                    observed_sql.store(true, Ordering::Relaxed);
                                },
                                || replay.test_release_finalizer(None),
                            )
                        });
                        result.unwrap();
                        assert!(sql_attempted.load(Ordering::Relaxed));
                        assert!(cutoffs.is_empty(), "local release must not dispatch RPC");
                        assert_eq!(replay.finalizer_release(), Release::Released);
                        replay.test_release_finalizer(None).unwrap();
                        assert_eq!(bucket_reservations(), independent);
                        assert_eq!(snapshot(pg), after_apply.0);
                    } else {
                    let release = |lose_reply| {
                        use std::sync::atomic::{AtomicBool, Ordering};
                        let stop = AtomicBool::new(false);
                        std::thread::scope(|scope| {
                            let accept = scope.spawn(|| {
                                if lose_reply {
                                    crate::node_runtime::server::StorageNodeServer::test_lose_proof_release_reply();
                                }
                                replica_server.test_serve_candidate_until_stop(&stop, false)
                            });
                            let result = crate::node_runtime::clients::UnixStorageNodeClient::test_observe_proof_release_deadlines(
                                || replay.test_release_finalizer(Some(&replica_client)),
                            );
                            stop.store(true, Ordering::Release);
                            accept.join().unwrap().unwrap();
                            result
                        })
                    };
                    let (lost, first_cutoffs) = release(true);
                    assert!(lost.is_err(), "the committed release reply must be lost");
                    assert_eq!(first_cutoffs, [delivery.cutoff()]);
                    assert_eq!(replay.finalizer_release(), Release::Unconfirmed);
                    assert_eq!(bucket_reservations(), independent, "{lost:?}");
                    reject_retirement();

                    let (confirmed_release, retry_cutoffs) = release(false);
                    confirmed_release.unwrap();
                    assert_eq!(retry_cutoffs, first_cutoffs);
                    assert_eq!(replay.finalizer_release(), Release::Released);
                    replay.test_release_finalizer(Some(&replica_client)).unwrap(); // no server worker
                    assert_eq!(bucket_reservations(), independent);
                    assert_eq!((snapshot(pg), pg.conn.total_changes()), after_apply);
                    }

                    use crate::storage_rpc::{
                        complete_peering_finalizer_preparation as preparation,
                        complete_peering_finalizer_release as release,
                        complete_peering_finalizer_retirement as retirement,
                        complete_peering_successor_handoff as handoff,
                    };
                    let issued_at_ms = crate::clock::current_time_millis();
                    let remote_request = |nonce| {
                        let preparation = preparation::Request {
                            applied: handoff::Request {
                                restart: complete_peering_abandonment_restart::Request::new(route, report).unwrap(),
                                authority: authority_incarnation,
                                term: NonZeroU64::MIN,
                                process: NonZeroU64::MIN,
                                issued_at_ms,
                                cohort: [0x74; 32],
                                successor: confirmed.identity(),
                                prefix: primary_applied.prefix(),
                                phase: Phase::Applied,
                            },
                            nonce: [nonce; 16],
                        };
                        let bucket_target = preparation::BucketTarget { node: replica, process: NonZeroU64::MIN, pg: bucket_pg };
                        let response = preparation.encode_response(bucket_target, &proof, &topo).unwrap();
                        let evidence = preparation.decode_response(&response, &topo).unwrap();
                        let release = release::Request::from_evidence(evidence).encode(&topo).unwrap();
                        retirement::Request { preparation, bucket_target, release_sha256: checksum::sha256::digest(&release) }
                    };
                    let remote = (!local_release).then(|| remote_request(1));
                    let retire = |hook: &mut dyn FnMut(&'static str) -> Result<(), StoreError>| match remote {
                        Some(request) => replay.test_retire_primary_for_remote_request(request, hook),
                        None => replay.test_retire_primary(hook),
                    };
                    if let Some(mut forged) = remote {
                        forged.release_sha256[0] ^= 1;
                        assert!(matches!(replay.test_retire_primary_for_remote_request(forged, |_| panic!("bad release reached retirement mutation")),
                            Err(StoreError::RouteCapabilitySubjectMismatch { .. })));
                        assert_eq!((snapshot(pg), pg.conn.total_changes()), after_apply);
                    }
                    let crossed = retire(&mut |stage| {
                        if stage == "before-delete" {
                            pg.conn.execute("UPDATE metadata_command_pending_slot SET command_checksum = ~command_checksum", []).unwrap();
                        }
                        Ok(())
                    });
                    assert!(matches!(crossed, Err(StoreError::RouteCapabilitySubjectMismatch { .. })));
                    assert_eq!(snapshot(pg), after_apply.0);
                    assert_eq!(replay.slot_retirement(), Retirement::NoAttemptObserved);

                    let rolled_back = retire(&mut |stage| {
                        if stage == "before-commit" { Err(injected("rollback slot retirement")) } else { Ok(()) }
                    });
                    assert!(matches!(rolled_back, Err(StoreError::Io { source, .. }) if source.to_string() == "rollback slot retirement"));
                    assert_eq!(snapshot(pg), after_apply.0);
                    assert_eq!(replay.slot_retirement(), Retirement::NoAttemptObserved);
                    assert_eq!(pg.conn.query_row("SELECT COUNT(*) FROM metadata_command_peering_retirements", [], |row| row.get::<_, u64>(0)).unwrap(), 0);
                    let lost = retire(&mut |stage| {
                        if stage == "after-commit" { Err(injected("lost retirement reply")) } else { Ok(()) }
                    });
                    assert!(matches!(lost, Err(StoreError::Io { source, .. }) if source.to_string() == "lost retirement reply"));
                    assert_eq!(replay.slot_retirement(), Retirement::Unconfirmed);
                    assert_eq!(pg.metadata_command_replica_state().unwrap(), applied);
                    let (receipt_sha, request_sha): (Vec<u8>, Option<Vec<u8>>) = pg.conn.query_row(
                        "SELECT successor_sha256, retirement_request_sha256 FROM metadata_command_peering_retirements WHERE singleton = 0", [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    ).unwrap();
                    assert_eq!(receipt_sha, confirmed.identity().command_sha256());
                    assert_eq!(request_sha, remote.map(|request| checksum::sha256::digest(&request.encode().unwrap()).to_vec()));
                    if let Some(request) = remote {
                        let inspect = |request| pg.inspect_retired_remote_finalizer_subject(
                            &topo, request, deadline(), AdmittedRouteEffectFence::unbounded(destination),
                        );
                        let before = (snapshot(pg), pg.conn.total_changes());
                        assert_eq!(inspect(request).unwrap(), RetiredRemoteFinalizerSubject::ExactRequest);
                        let crossed = remote_request(2);
                        assert_eq!(inspect(crossed).unwrap(), RetiredRemoteFinalizerSubject::DifferentRequest);
                        for result in [
                            replay.test_retire_primary(|_| panic!("local retry used remote receipt")),
                            replay.test_retire_primary_for_remote_request(crossed, |_| panic!("crossed request used remote receipt")),
                        ] {
                            assert!(matches!(result, Err(StoreError::RouteCapabilitySubjectMismatch { .. })));
                        }
                        assert_eq!(replay.slot_retirement(), Retirement::Unconfirmed);
                        assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
                    }
                    pg.conn.execute("UPDATE metadata_command_peering_retirements SET successor_sha256 = zeroblob(32)", []).unwrap();
                    assert!(matches!(
                        retire(&mut |_| panic!("crossed receipt must not run a mutation")),
                        Err(StoreError::RouteCapabilitySubjectMismatch { .. })
                    ));
                    assert_eq!(replay.slot_retirement(), Retirement::Unconfirmed);
                    pg.conn.execute("UPDATE metadata_command_peering_retirements SET successor_sha256 = ?1", [receipt_sha]).unwrap();
                    let after_retirement = (snapshot(pg), pg.conn.total_changes());
                    assert_ne!(after_retirement.0, after_apply.0);
                    retire(&mut |_| panic!("retirement replay must not write")).unwrap();
                    assert_eq!(replay.slot_retirement(), Retirement::Retired);
                    assert_eq!((snapshot(pg), pg.conn.total_changes()), after_retirement);
                    assert_eq!(bucket_reservations(), independent);
                    return;
                }

                let lost = replica_server.test_receive_peering_replica_delivery(&delivery, |stage| {
                    if stage == "after-commit" {
                        Err(injected("lost replica reply"))
                    } else {
                        Ok(())
                    }
                });
                assert!(
                    matches!(&lost,
                        Err(StoreError::Io { source, .. }) if source.to_string() == "lost replica reply"
                    ),
                    "{lost:?}"
                );
                let applied = {
                    let store = replica_storage.get_pg(pg_id.get()).unwrap();
                    let applied = store.metadata_command_replica_state().unwrap();
                    assert_eq!(applied.cluster_epoch, destination);
                    assert_eq!(applied.applied_log_index, 1);
                    assert!(!session_exists(&store));
                    applied
                };
                let replica_after = replica_state();
                let retry = installed.test_start_publication(|_| panic!("marker already committed")).unwrap();
                let retry = retry.replica_delivery(replica).unwrap();
                assert_eq!(retry.cutoff(), delivery.cutoff());
                assert_eq!(
                    replica_server.test_receive_peering_replica_delivery(&retry, |_| panic!("replica already applied")).unwrap(),
                    applied
                );
                let reply = received.encode_confirmation(applied).unwrap();
                let retry_payload = retry.test_prepare_remote_payload().unwrap();
                assert_eq!(retry_payload.bytes(), prepared.bytes());
                assert_eq!(retry_payload.decode_confirmation(&reply).unwrap(), applied);
                assert_eq!(replica_state(), replica_after);
                assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
            },
        )
    };
    if mode == ReplicaMode::LocalLowerPg {
        assert!(bucket_pg < pg_id);
        let (locked, ready) = std::sync::mpsc::channel();
        let (waiting, observed) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let contender_store = Arc::clone(&storage);
            let contender = scope.spawn(move || {
                let bucket = contender_store.get_pg(bucket_pg.get()).unwrap();
                locked.send(()).unwrap();
                observed.recv_timeout(Duration::from_secs(3)).unwrap();
                // The contender holds the lower PG and must still be able to
                // lock the object PG while the primary is trying the bucket.
                let object = contender_store
                    .get_pg_until(pg_id.get(), Instant::now() + Duration::from_secs(2))
                    .expect(
                        "primary must not hold the object PG while waiting for the lower bucket PG",
                    );
                drop(object);
                drop(bucket);
            });
            ready.recv_timeout(Duration::from_secs(3)).unwrap();
            let result = crate::node_runtime::server::StorageNodeServer::test_before_peering_lower_bucket_lock(
                move |pg| {
                    assert_eq!(pg, bucket_pg);
                    waiting.send(()).unwrap();
                }, run,
            );
            contender.join().unwrap();
            result.unwrap();
        });
    } else {
        run().unwrap();
    }
    authority_thread.join().unwrap();
    if !restart_terminal {
        return;
    }

    use crate::node_runtime::pg_store::PeeringRestartResumeError;
    use crate::node_runtime::traits::PgMetadataStore;
    use std::sync::atomic::{AtomicBool, Ordering};
    if local_release && bucket_pg != pg_id {
        // The separate bucket fixture seeded canonical bucket fields
        // directly, unlike the shared PG which was anchored before apply.
        // Bring that fixture's heartbeat prefix up to date before emitting
        // the real object successor observation.
        let bucket = storage.get_pg(bucket_pg.get()).unwrap();
        let epoch = bucket
            .metadata_command_replica_state()
            .unwrap()
            .cluster_epoch;
        assert!(matches!(
            bucket.metadata_command_replica_state_for_heartbeat(node.as_u32(), epoch),
            Err(StoreError::MetadataStateDigestMismatch { .. })
        ));
        bucket.refresh_metadata_command_state_digest().unwrap();
    }
    let observed = server
        .control_plane_heartbeat(1, 1_000)
        .unwrap()
        .pg_observations
        .into_iter()
        .find(|observation| observation.pg_id == pg_id)
        .unwrap();
    let authority = new_snapshot(&endpoint, observed);
    let mut clients = std::collections::BTreeMap::new();
    clients.insert(
        replica,
        super::super::complete_log_rpc::peering_replica_client(
            &replica_client,
            replica,
            destination,
            4,
            1,
        ),
    );
    for (member, _, client, _) in &other_replicas {
        clients.insert(
            *member,
            super::super::complete_log_rpc::peering_replica_client(
                client,
                *member,
                destination,
                4,
                1,
            ),
        );
    }
    let clients = clients
        .iter()
        .map(|(node, client)| (*node, client))
        .collect();
    let reservations = || {
        let node = if local_release {
            &storage
        } else {
            &replica_storage
        };
        node.get_pg(bucket_pg.get())
            .unwrap()
            .durable_bucket_write_reservations(&proof.bucket)
            .unwrap()
    };
    let original = reservations();
    assert!(original.iter().any(|record| proof.matches_record(record)));
    let independent: Vec<_> = original
        .iter()
        .filter(|record| !proof.matches_record(record))
        .cloned()
        .collect();
    assert_eq!(independent.len(), 1);
    let before = state();
    let successor_identity = {
        let pg = storage.get_pg(pg_id.get()).unwrap();
        pg.pending_metadata_command_route_references(node.as_u32())
            .unwrap()
            .unwrap()
    };
    let server = Arc::new(server);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        struct StopOnDrop<'a>(&'a AtomicBool);
        impl Drop for StopOnDrop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let _stop = StopOnDrop(&stop);
        scope.spawn(|| {
            server
                .test_serve_candidate_until_stop(&stop, false)
                .unwrap()
        });
        scope.spawn(|| {
            if !local_release {
                crate::node_runtime::server::StorageNodeServer::test_lose_proof_release_reply();
            }
            replica_server
                .test_serve_candidate_until_stop(&stop, false)
                .unwrap()
        });
        for (_, peer, _, _) in &other_replicas {
            scope.spawn(|| peer.test_serve_candidate_until_stop(&stop, false).unwrap());
        }
        let select = || {
            let probe = authority
                .prepare_peering_abandonment_restart(pg_id, report, deadline())
                .unwrap();
            authority
                .select_peering_abandonment_successor(
                    client.send_peering_abandonment_restart(probe).unwrap(),
                )
                .unwrap()
        };
        let inspect_retirement = || {
            let probe = authority
                .prepare_peering_abandonment_restart(pg_id, report, deadline())
                .unwrap();
            client.send_peering_retirement_probe(probe)
        };
        assert!(inspect_retirement().is_err(), "applied is not retired");
        let finish = || {
            server
                .test_with_selected_peering_terminal(select(), deadline(), |section| {
                    section
                        .inspect_cohort(&clients)
                        .unwrap()
                        .finish((!local_release).then_some(&replica_client))
                })
                .unwrap()
        };
        // A normal successor section cannot be upgraded to terminal work.
        assert!(matches!(
            server
                .test_with_selected_peering_successor(select(), deadline(), |section| {
                    section.inspect_cohort(&clients).unwrap().finish(None)
                })
                .unwrap(),
            Err(PeeringRestartResumeError::Store(
                StoreError::RouteCapabilitySubjectMismatch { .. }
            ))
        ));
        assert_eq!(state(), before);
        assert_eq!(reservations(), original);
        // Terminal admission does not substitute for exact replica evidence.
        assert!(matches!(
            server.test_with_selected_peering_terminal(select(), deadline(), |section| {
                section
                    .inspect_cohort(&std::collections::BTreeMap::new())
                    .err()
            }),
            Ok(Some(CompletePendingInspectionError::Store(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "verify exact Peering successor cohort",
                }
            )))
        ));
        assert_eq!(state(), before);
        assert_eq!(reservations(), original);
        if !local_release {
            let result = finish();
            assert!(
                matches!(result, Err(PeeringRestartResumeError::Release(_))),
                "{result:?}"
            );
            assert_eq!(
                reservations(),
                independent,
                "the release committed but its reply was lost"
            );
            assert_eq!(
                state(),
                before,
                "the unconfirmed release must not retire the pending slot"
            );
        }
        let stale = select();
        if mode == ReplicaMode::LocalLowerPg {
            let (locked, ready) = std::sync::mpsc::channel();
            let (waiting, observed) = std::sync::mpsc::channel();
            let contender_store = Arc::clone(&storage);
            let contender = scope.spawn(move || {
                let bucket = contender_store.get_pg(bucket_pg.get()).unwrap();
                locked.send(()).unwrap();
                observed.recv_timeout(Duration::from_secs(3)).unwrap();
                let object = contender_store.get_pg_until(pg_id.get(), Instant::now() + Duration::from_secs(2))
                    .expect("restart must not keep the preliminary object lock while waiting on the lower bucket");
                drop(object);
                drop(bucket);
            });
            ready.recv_timeout(Duration::from_secs(3)).unwrap();
            crate::node_runtime::server::StorageNodeServer::test_before_peering_lower_bucket_lock(
                move |pg| {
                    assert_eq!(pg, bucket_pg);
                    waiting.send(()).unwrap();
                },
                finish,
            )
            .unwrap();
            contender.join().unwrap();
        } else {
            finish().unwrap();
        }
        assert_eq!(reservations(), independent);
        {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            assert_eq!(
                pg.metadata_command_replica_state().unwrap().state_digest,
                observed.metadata_proof.state_digest()
            );
            for table in [
                "metadata_command_pending_slot",
                "metadata_command_pending_route_dependencies",
                "metadata_command_pending_staging_protection",
                "metadata_command_pending_placed_reference_pages",
                "metadata_command_pending_reclaim_reference_pages",
            ] {
                assert_eq!(
                    pg.conn
                        .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row
                            .get::<_, u64>(0))
                        .unwrap(),
                    0,
                    "{table}"
                );
            }
        }
        // A new SQLite connection must see the exact receipt even though
        // the slot and every pending index are absent.
        let disk = rusqlite::Connection::open_with_flags(
            copy_dir
                .path()
                .join("node")
                .join(format!("pg-{:04}/metadata.db", pg_id.get())),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let actual = disk.query_row(
            "SELECT pg_id, source_node, source_epoch, source_index, source_checksum,
                    source_sha256, destination_epoch, successor_checksum, successor_sha256, applied_proof
             FROM metadata_command_peering_retirements WHERE singleton = 0",
            [], |row| Ok((
                row.get::<_, u32>(0)?, row.get::<_, u32>(1)?, row.get::<_, u64>(2)?,
                row.get::<_, u64>(3)?, row.get::<_, i64>(4)? as u64, row.get::<_, Vec<u8>>(5)?,
                row.get::<_, u64>(6)?, row.get::<_, i64>(7)? as u64, row.get::<_, Vec<u8>>(8)?,
                row.get::<_, Vec<u8>>(9)?,
            ))
        ).unwrap();
        let pending = report.pending();
        assert_eq!(
            (actual.0, actual.1, actual.2, actual.3, actual.4),
            (
                pg_id.get(),
                node.as_u32(),
                old_epoch.get(),
                pending.log_index(),
                pending.command_checksum()
            )
        );
        assert_eq!(actual.5, pending.command_sha256());
        assert_eq!(actual.6, destination.get());
        let store = storage.get_pg(pg_id.get()).unwrap();
        let state_proof = crate::storage_rpc::decode_metadata_command_state_response(&actual.9)
            .unwrap()
            .state;
        assert_eq!(state_proof, store.metadata_command_replica_state().unwrap());
        assert_eq!(state_proof.applied_log_index, 1);
        assert_eq!(actual.7, successor_identity.command_checksum);
        assert_eq!(actual.8, successor_identity.command_sha256);
        drop(store);
        if !local_release {
            let bucket = replica_storage
                .get_pg(bucket_pg.get())
                .unwrap()
                .head_bucket_record_raw(&proof.bucket)
                .unwrap();
            let pg = storage.get_pg(pg_id.get()).unwrap();
            assert_retirement_history_pinned(&pg, node, &topo, state_proof, &subject);
            assert_retirement_prefix_pinned(&pg, node, &topo, state_proof, &subject, bucket);
        }
        let retired = state();
        assert!(server
            .test_with_selected_peering_terminal(stale, deadline(), |_| {
                panic!("missing slot must not authorize another terminal attempt")
            })
            .is_err());
        assert_eq!(state(), retired);
        let completed = authority
            .qualify_peering_retirement(inspect_retirement().unwrap())
            .unwrap();
        assert_eq!(
            completed.successor().command_sha256(),
            successor_identity.command_sha256
        );
        let command = completed
            .into_acknowledgement()
            .unwrap()
            .encode_candidate_log_input();
        let (acknowledged, ledger, changed) =
            crate::control_plane::PeeringRetirementAcknowledgements::default()
                .replay_candidate_log_input(&authority, &command)
                .unwrap();
        assert!(changed);
        assert!(acknowledged
            .pending_metadata_command_recoveries()
            .tasks()
            .is_empty());
        let persisted = ledger.encode_candidate_ledger().unwrap();
        assert!(
            crate::control_plane::PeeringRetirementAcknowledgements::decode_candidate_ledger(
                &authority, &persisted
            )
            .is_err(),
            "an acknowledgement cannot be restored with its old pending anchor"
        );
        let loaded =
            crate::control_plane::PeeringRetirementAcknowledgements::decode_candidate_ledger(
                &acknowledged,
                &persisted,
            )
            .unwrap();
        assert_eq!(loaded, ledger);
        let bytes =
            crate::control_plane_command::encode_control_plane_snapshot(&acknowledged).unwrap();
        let restored = crate::control_plane_command::decode_control_plane_snapshot(&bytes)
            .expect("restore the acknowledged authority snapshot through the production codec");
        assert_eq!(restored, acknowledged);
        let (replayed, _, changed) = loaded
            .replay_candidate_log_input(&restored, &command)
            .unwrap();
        assert!(!changed);
        assert_eq!(replayed, acknowledged);
        assert_eq!(state(), retired);
        let mut confirmations = None;
        if !local_release {
            use crate::control_plane::{
                ControlPlaneError, PeeringRetirementReceiptQuery,
                PendingMetadataCommandObservation, PendingMetadataCommandRecovery, PgMetadataProof,
            };
            use crate::control_plane_command::ControlPlaneCommand;
            use crate::control_plane_raft::ControlPlaneRaftAuthority;
            use crate::control_plane_raft_host::ControlPlaneRaftAuthorityHost;
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let path = dir.path().join("retirement-authority.state");
            let raft = Arc::new(
                runtime
                    .block_on(
                        ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
                            authority.clone(),
                            &path,
                        ),
                    )
                    .unwrap(),
            );
            let before = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        let status = raft.status().await.unwrap();
                        if status.linearized_authority_serving() {
                            return status.last_log_id().unwrap();
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap()
            });
            let mut host = ControlPlaneRaftAuthorityHost::new_for_test(
                runtime.handle().clone(),
                Arc::clone(&raft),
                true,
            )
            .unwrap();
            let query = PeeringRetirementReceiptQuery {
                pg: pg_id,
                source: report,
                successor: PendingMetadataCommandObservation::new(
                    destination,
                    std::num::NonZeroU64::MIN,
                    successor_identity.command_checksum,
                    successor_identity.command_sha256,
                ),
                prefix: PgMetadataProof::from_carriers(
                    state_proof.applied_log_index,
                    state_proof.applied_log_hash,
                    state_proof.state_digest,
                ),
            };
            assert!(!host.peering_retirement_acknowledged(query, 1).unwrap());
            assert!(
                crate::control_plane::test_peering_retirement_acknowledgement_socket(
                    &mut host,
                    query,
                    1,
                    Some("no exact committed retirement acknowledgement"),
                )
                .is_none()
            );
            let detached =
                crate::control_plane::AcknowledgePeeringRetirement::decode_log_input(&command)
                    .unwrap();
            assert!(matches!(
                runtime.block_on(raft.submit_control_plane_command(
                    ControlPlaneCommand::AcknowledgePeeringRetirement(detached)
                )),
                Err(ControlPlaneError::PeeringRetirementRejected { reason })
                    if reason.contains("locally authenticated")
            ));
            let mut clock_reads = 0;
            let expired = runtime.block_on(raft.test_submit_peering_retirement_with_clock(
                inspect_retirement().unwrap(),
                |_, _| {
                    clock_reads += 1;
                    Ok(if clock_reads == 1 {
                        crate::clock::current_time_millis()
                    } else {
                        u64::MAX
                    })
                },
                || true,
            ));
            assert!(matches!(
                expired,
                Err(ControlPlaneError::PeeringRetirementRejected { .. })
            ));
            assert_eq!(clock_reads, 2, "expiry must be exercised at dispatch");
            assert_eq!(
                runtime.block_on(raft.status()).unwrap().last_log_id(),
                Some(before)
            );
            assert!(!path.exists());
            assert_eq!(
                runtime
                    .block_on(raft.current_control_plane_snapshot())
                    .unwrap(),
                authority
            );
            host.acknowledge_peering_retirement(inspect_retirement().unwrap())
                .unwrap();
            let latest = runtime.block_on(raft.status()).unwrap();
            assert_eq!(latest.last_log_id().unwrap().index(), before.index() + 1);
            let durable = ControlPlaneRaftAuthority::test_read_checkpoint_snapshot(&path);
            assert!(durable
                .pending_metadata_command_recoveries()
                .tasks()
                .is_empty());
            assert!(durable.acknowledges_peering_retirement(query));
            assert!(host.peering_retirement_acknowledged(query, 1).unwrap());
            let obtain = |host: &mut ControlPlaneRaftAuthorityHost| {
                crate::control_plane::test_peering_retirement_acknowledgement_socket(
                    host, query, 1, None,
                )
                .unwrap()
            };
            assert!(
                crate::control_plane::test_peering_retirement_acknowledgement_socket(
                    &mut host,
                    query,
                    2,
                    Some("reporter incarnation changed"),
                )
                .is_none()
            );
            let crossed_digest = |identity: PendingMetadataCommandObservation| {
                let mut sha = identity.command_sha256();
                sha[0] ^= 1;
                PendingMetadataCommandObservation::new(
                    identity.cluster_epoch(),
                    std::num::NonZeroU64::new(identity.log_index()).unwrap(),
                    identity.command_checksum(),
                    sha,
                )
            };
            for crossed in [
                PeeringRetirementReceiptQuery {
                    pg: bucket_pg,
                    ..query
                },
                PeeringRetirementReceiptQuery {
                    source: PendingMetadataCommandRecovery::new(replica, pending),
                    ..query
                },
                PeeringRetirementReceiptQuery {
                    source: PendingMetadataCommandRecovery::new(node, crossed_digest(pending)),
                    ..query
                },
                PeeringRetirementReceiptQuery {
                    successor: crossed_digest(query.successor),
                    ..query
                },
                PeeringRetirementReceiptQuery {
                    prefix: PgMetadataProof::current(
                        1,
                        state_proof.applied_log_hash.value(),
                        state_proof.state_digest.value() ^ 1,
                    ),
                    ..query
                },
            ] {
                assert_ne!(crossed, query);
                assert!(
                    !durable.acknowledges_peering_retirement(crossed),
                    "{crossed:?}"
                );
            }
            assert_eq!(
                durable,
                runtime
                    .block_on(raft.current_control_plane_snapshot())
                    .unwrap()
            );
            let checkpoint = std::fs::read(&path).unwrap();
            assert!(host
                .acknowledge_peering_retirement(inspect_retirement().unwrap())
                .is_err());
            assert_eq!(
                runtime.block_on(raft.status()).unwrap().last_log_id(),
                latest.last_log_id(),
                "a repeated observation must not append after the anchor is cleared"
            );
            assert_eq!(std::fs::read(&path).unwrap(), checkpoint);
            confirmations = Some((
                [obtain(&mut host), obtain(&mut host), obtain(&mut host)],
                host,
                raft,
                runtime,
                query,
            ));
            // Observing the acknowledgement is read-only on storage.
            assert_eq!(state(), retired);
        }
        // The qualified observation must still agree with the authority's
        // selected primary process after the authenticated read completes.
        let changed_primary = new_snapshot("/replaced/terminal-primary.sock", observed);
        assert!(changed_primary
            .qualify_peering_retirement(inspect_retirement().unwrap())
            .is_err());
        for (corrupt, restore) in [
            (
                "UPDATE metadata_command_peering_retirements SET successor_sha256 = zeroblob(32)",
                "UPDATE metadata_command_peering_retirements SET successor_sha256 = ?1",
            ),
            (
                "UPDATE metadata_command_peering_retirements SET applied_proof = zeroblob(34)",
                "UPDATE metadata_command_peering_retirements SET applied_proof = ?1",
            ),
        ] {
            storage
                .get_pg(pg_id.get())
                .unwrap()
                .conn
                .execute(corrupt, [])
                .unwrap();
            let corrupted = state();
            assert!(inspect_retirement().is_err());
            assert_eq!(state(), corrupted);
            let bytes = if restore.contains("successor_sha256") {
                &actual.8
            } else {
                &actual.9
            };
            storage
                .get_pg(pg_id.get())
                .unwrap()
                .conn
                .execute(restore, [bytes])
                .unwrap();
        }
        let set_old_digest = |digest| {
            storage
                .get_pg(pg_id.get())
                .unwrap()
                .conn
                .execute(
                    "UPDATE metadata_command_log SET pre_state_digest = ?1
                 WHERE cluster_epoch = ?2 AND pg_id = ?3 AND log_index = ?4",
                    rusqlite::params![
                        digest,
                        old_epoch.get() as i64,
                        pg_id.get(),
                        pending.log_index() as i64
                    ],
                )
                .unwrap();
        };
        set_old_digest(original_prefix.state_digest.value().wrapping_add(1) as i64);
        let corrupted = state();
        assert!(
            inspect_retirement().is_err(),
            "retired bridge must bind the original state digest"
        );
        assert_eq!(state(), corrupted);
        let confirmations = confirmations.map(
            |([crossed, fail_delete, replay], host, raft, runtime, query)| {
                let error = server
                    .test_consume_acknowledged_peering_receipt(crossed)
                    .unwrap_err();
                assert!(
                    error.message.contains("historical state digest"),
                    "{error:?}"
                );
                assert_eq!(state(), corrupted);
                (fail_delete, replay, host, raft, runtime, query)
            },
        );
        set_old_digest(original_prefix.state_digest.value() as i64);
        if let Some((fail_delete, replay, mut host, raft, runtime, query)) = confirmations {
            use crate::control_plane_command::ControlPlaneCommand;
            use crate::control_plane_raft_host::ControlPlaneRaftAuthorityHost;
            use crate::node_runtime::server::{PeeringRetirementResume, PeeringRetirementWork};
            let discover = || server.test_discover_peering_retirement_work(pg_id, deadline());
            let require_unlocked = || {
                let pg = storage
                    .get_pg_until(pg_id.get(), Instant::now() + Duration::from_secs(1))
                    .expect("resume must release the PG before the authority read");
                assert!(
                    pg.conn.is_autocommit(),
                    "no SQLite snapshot may span the authority read"
                );
            };
            let resume = |host: &mut ControlPlaneRaftAuthorityHost| {
                crate::control_plane::test_with_peering_retirement_authority_socket(
                    host,
                    &receipt_authority_socket,
                    node.as_u32(),
                    require_unlocked,
                    || {
                        server.test_resume_peering_retirement_once(
                            pg_id,
                            deadline(),
                            crate::clock::current_time_millis() + 2_000,
                        )
                    },
                )
            };
            let observed = state();
            assert_eq!(
                discover().unwrap(),
                Some(PeeringRetirementWork::RetirementReceipt(query))
            );
            assert_eq!(state(), observed);
            assert!(matches!(
                server.test_resume_peering_retirement_once(
                    pg_id, deadline(), crate::clock::current_time_millis(),
                ),
                Err(crate::node_runtime::server::PeeringReceiptRetirementError::Local(error))
                    if error.code == crate::storage_rpc::StorageRpcErrorCode::TransportTimeout
            ));
            assert_eq!(state(), observed);
            assert!(server
                .test_discover_peering_retirement_work(pg_id, Instant::now())
                .is_err());
            assert!(replica_server
                .test_discover_peering_retirement_work(pg_id, deadline())
                .is_err());
            let acknowledged_snapshot = host.current_snapshot_for_test().unwrap();
            let advanced_config = |access_epoch, new_primary| {
                assert_ne!(node, new_primary);
                let mut config = installed_config.clone();
                config.cluster_epoch = access_epoch;
                config.pending_metadata_command_recoveries.clear();
                config.historical_pg_routes.clear();
                for route in &mut config.pg_routes {
                    route.cluster_epoch = access_epoch;
                    if route.pg_id == pg_id.get() {
                        route.state = PgState::Active;
                        route.primary_node_id = new_primary;
                        route.metadata_transfer_destination_epoch = None;
                        route.metadata_read_route = None;
                    }
                }
                config
            };
            let seed_aged_authority = |aged| {
                let aged_raft = Arc::new(runtime.block_on(
                    crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
                        aged,
                        &dir.path().join("aged-retirement-authority.state"),
                    ),
                ).unwrap());
                let aged_log = runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        loop {
                            let status = aged_raft.status().await.unwrap();
                            if status.linearized_authority_serving() {
                                break status.last_log_id();
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .unwrap()
                });
                let aged_host = ControlPlaneRaftAuthorityHost::new_for_test(
                    runtime.handle().clone(),
                    Arc::clone(&aged_raft),
                    true,
                )
                .unwrap();
                (aged_raft, aged_host, aged_log)
            };
            let inspect_removal = |host: &ControlPlaneRaftAuthorityHost| {
                host.observe_peering_receipt_removal(query, deadline())
                    .map(|observation| observation.receipt())
            };
            let before = state();
            assert!(inspect_removal(&host)
                .unwrap_err()
                .retained_diagnostic_message()
                .contains("no authority-owned Peering receipt reader"));
            let reader_directory = |entries: Vec<(NodeId, std::path::PathBuf)>| {
                crate::node_runtime::PeeringReceiptRemovalReader::new(
                    super::super::complete_log_rpc::peering_receipt_reader_capability(destination),
                    destination,
                    // This fixture accepts one live session at a time. Do not
                    // let an idle pooled connection block another reader.
                    entries.into_iter().map(|(target, path)| {
                        (target, crate::storage_rpc_transport::StorageRpcClientEndpoint::unpooled_unix_for_test(path))
                    }),
                    topo.clone(),
                )
            };
            let replica_socket = replica_dir.path().join("socket/node.sock");
            assert!(reader_directory(vec![]).is_err());
            assert!(reader_directory(vec![
                (node, endpoint.clone().into()),
                (node, replica_socket.clone())
            ])
            .is_err());
            let missing = host.clone().test_with_peering_receipt_reader(
                reader_directory(vec![(replica, replica_socket.clone())]).unwrap(),
            );
            assert!(inspect_removal(&missing)
                .unwrap_err()
                .retained_diagnostic_message()
                .contains("select configured Peering receipt reporter"));
            let crossed = host.clone().test_with_peering_receipt_reader(
                reader_directory(vec![(node, replica_socket.clone())]).unwrap(),
            );
            assert!(inspect_removal(&crossed)
                .unwrap_err()
                .retained_diagnostic_message()
                .contains("does not match its admitted route capability"));
            let reader = |socket| {
                reader_directory(vec![(replica, replica_socket.clone()), (node, socket)]).unwrap()
            };
            host = host.test_with_peering_receipt_reader(reader(endpoint.clone().into()));
            assert!(
                inspect_removal(&host).is_err(),
                "a live receipt is not a removal marker"
            );
            assert_eq!(state(), before);
            let receipt_count = || {
                storage
                    .get_pg(pg_id.get())
                    .unwrap()
                    .conn
                    .query_row(
                        "SELECT count(*) FROM metadata_command_peering_retirements",
                        [],
                        |row| row.get::<_, u64>(0),
                    )
                    .unwrap()
            };
            let marker = || {
                storage
                    .get_pg(pg_id.get())
                    .unwrap()
                    .test_peering_receipt_removal_matches(query)
                    .unwrap()
            };
            let install_trigger = |sql: &str| {
                storage
                    .get_pg(pg_id.get())
                    .unwrap()
                    .conn
                    .execute_batch(sql)
                    .unwrap()
            };
            use crate::node_runtime::server::PeeringReceiptRemoval;
            if terminal == TerminalRestart::Advanced {
                let (aged, new_primary) =
                    acknowledged_snapshot.test_advance_peering_receipt_access(query);
                let advanced = advanced_config(aged.cluster_epoch(), new_primary);
                let (aged_raft, mut aged_host, aged_log) = seed_aged_authority(aged.clone());
                server
                    .install_control_plane_runtime_config(advanced.clone())
                    .unwrap();
                assert_eq!(
                    discover().unwrap(),
                    Some(PeeringRetirementWork::RetirementReceipt(query))
                );
                assert_eq!(state(), before);
                set_old_digest(original_prefix.state_digest.value().wrapping_add(1) as i64);
                let corrupted = state();
                assert!(matches!(
                    resume(&mut aged_host),
                    Err(crate::node_runtime::server::PeeringReceiptRetirementError::Local(error))
                        if error.message.contains("historical state digest")
                ));
                assert_eq!(state(), corrupted);
                assert_eq!(receipt_count(), 1);
                assert_eq!(marker(), None);
                set_old_digest(original_prefix.state_digest.value() as i64);

                let before = state();
                use crate::control_plane::{
                    ClusterControlSnapshot, ControlPlaneError, ControlPlaneHeartbeatRefresh,
                    ControlPlaneHeartbeatRuntimeMapSource, NodeHeartbeat,
                };
                struct FixedHeartbeatAuthority(ClusterControlSnapshot);
                impl ControlPlaneHeartbeatRuntimeMapSource for FixedHeartbeatAuthority {
                    fn refresh_node_heartbeat(
                        &mut self,
                        heartbeat: NodeHeartbeat,
                        now: u64,
                    ) -> Result<ControlPlaneHeartbeatRefresh, ControlPlaneError>
                    {
                        // Keep the heartbeat transport separate from the signed
                        // retirement authority so the test can count its writes.
                        let epoch = self.0.cluster_epoch();
                        assert_eq!(heartbeat.observed_epoch, epoch);
                        let lease = self.0.heartbeat_lease_after_record(
                            heartbeat.node_id,
                            heartbeat.observed_epoch,
                            epoch,
                            now + heartbeat.requested_lease_duration_ms,
                            now,
                        )?;
                        assert!(lease.serving());
                        // This is the storage refresh view: it can carry the
                        // new route before the replacement primary has sent
                        // its first Active observation.
                        let map = self.0.runtime_map_for_storage_node_refresh(
                            now,
                            heartbeat.node_id,
                            heartbeat.observed_epoch,
                        )?;
                        Ok(ControlPlaneHeartbeatRefresh::new(lease, map, epoch))
                    }
                }
                let (accepted, retirement_arrival) = std::sync::mpsc::channel();
                // Each gate opens only when its sole sender is dropped, on
                // explicit release or during unwinding.
                let (release_retirement, retirement_gate) = std::sync::mpsc::channel::<()>();
                let (release_first_scan, first_scan_gate) = std::sync::mpsc::channel::<()>();
                let (scan_entered, scan_arrival) = std::sync::mpsc::channel();
                let (release_scan, scan_gate) = std::sync::mpsc::channel::<()>();
                let first_scan_gate = std::sync::Mutex::new(first_scan_gate);
                let scan_gate = std::sync::Mutex::new(scan_gate);
                let scans = std::sync::atomic::AtomicUsize::new(0);
                server.set_control_plane_heartbeat_scan_test_hook(Arc::new(move || {
                    match scans.fetch_add(1, Ordering::SeqCst) {
                        // Discovery intentionally fails closed if the route is
                        // republished while it acquires the PG. Don't race the
                        // first publication against the single visit under test.
                        0 => {
                            first_scan_gate
                                .lock()
                                .unwrap()
                                .recv()
                                .expect_err("release by dropping the first scan sender");
                        }
                        1 => {
                            // A second fresh scan cannot mask cached renewal.
                            scan_entered.send(()).unwrap();
                            scan_gate
                                .lock()
                                .unwrap()
                                .recv()
                                .expect_err("release by dropping the scan sender");
                        }
                        _ => {}
                    }
                }));
                let wait_until = |condition: &dyn Fn() -> bool, failure: &str| {
                    let until = Instant::now() + Duration::from_millis(1_500);
                    while !condition() {
                        assert!(Instant::now() < until, "{failure}");
                        std::thread::sleep(Duration::from_millis(1));
                    }
                };
                let baseline_owners = Arc::strong_count(&server);
                crate::control_plane::test_with_peering_retirement_authority_socket(
                    &mut aged_host,
                    &receipt_authority_socket,
                    node.as_u32(),
                    move || {
                        require_unlocked();
                        accepted.send(()).unwrap();
                        retirement_gate
                            .recv()
                            .expect_err("release by dropping the retirement sender");
                    },
                    || {
                        // On assertion failure, release the gates before
                        // RefreshLoop::drop joins its workers.
                        let mut refresh;
                        let release_first_scan = release_first_scan;
                        let release_scan = release_scan;
                        let release_retirement = release_retirement;
                        refresh = Arc::clone(&server)
                            .spawn_control_plane_refresh_loop(
                                FixedHeartbeatAuthority(aged),
                                1,
                                crate::node_runtime::server::STORAGE_NODE_CONTROL_PLANE_HEARTBEAT_MIN_LEASE_MS,
                                crate::clock::current_time_millis,
                            )
                            .unwrap();
                        retirement_arrival
                            .recv_timeout(Duration::from_secs(2))
                            .unwrap();
                        drop(release_first_scan);
                        scan_arrival
                            .recv_timeout(Duration::from_secs(2))
                            .expect("the second heartbeat scan must enter its gate");
                        let previous = refresh.status().authority_renewal_successes;
                        wait_until(
                            &|| refresh.status().authority_renewal_successes > previous,
                            "heartbeat renewal did not succeed while both the scan and retirement reply were blocked",
                        );
                        assert_eq!(refresh.status().scan_publication_successes, 1);
                        assert_eq!(marker(), None, "the signed reply is still blocked");
                        let stop = refresh.test_stop_signal();
                        let (stopped, stop_finished) = std::sync::mpsc::channel();
                        std::thread::scope(|scope| {
                            // Unwind inside the scope must also release the
                            // gates before joining the thread calling stop.
                            let release_scan = release_scan;
                            let release_retirement = release_retirement;
                            scope.spawn(move || {
                                refresh.stop();
                                stopped.send(()).unwrap();
                            });
                            wait_until(&|| *stop.0.lock().unwrap(), "stop signal was not set");
                            drop(release_scan);
                            wait_until(
                                &|| Arc::strong_count(&server) == baseline_owners + 1,
                                "both heartbeat lanes did not exit",
                            );
                            assert_eq!(
                                stop_finished.recv_timeout(Duration::from_millis(20)),
                                Err(std::sync::mpsc::RecvTimeoutError::Timeout),
                                "stop returned before the retirement lane finished",
                            );
                            drop(release_retirement);
                            stop_finished.recv_timeout(Duration::from_secs(2)).unwrap();
                        });
                        assert_eq!(Arc::strong_count(&server), baseline_owners);
                    },
                );
                assert_eq!(state(), (before.0, before.1 + 2));
                assert_eq!(receipt_count(), 0);
                assert_eq!(marker(), Some(true));
                assert_eq!(
                    discover().unwrap(),
                    Some(PeeringRetirementWork::RemovalMarker(query))
                );
                assert_eq!(
                    complete_node_startup::reopen_raw(&advanced, pg_id)
                        .test_peering_receipt_removal_matches(query)
                        .unwrap(),
                    Some(true)
                );
                assert_eq!(
                    runtime.block_on(aged_raft.status()).unwrap().last_log_id(),
                    aged_log
                );
                runtime.block_on(aged_raft.shutdown()).unwrap();
                runtime.block_on(raft.shutdown()).unwrap();
                return;
            }
            install_trigger("CREATE TEMP TRIGGER fail_acknowledged_receipt_delete BEFORE DELETE ON metadata_command_peering_retirements BEGIN SELECT RAISE(ABORT, 'receipt delete fault'); END");
            let error = server
                .test_consume_acknowledged_peering_receipt(fail_delete)
                .unwrap_err();
            assert!(error.message.contains("receipt delete fault"), "{error:?}");
            assert_eq!(state().0, before.0);
            assert_eq!(receipt_count(), 1);
            assert_eq!(
                marker(),
                None,
                "rolled-back marker must not survive a failed DELETE"
            );
            install_trigger("DROP TRIGGER fail_acknowledged_receipt_delete");
            let no_reader = replica_server
                .retire_peering_receipt_via_configured_authority(
                    query,
                    deadline(),
                    crate::clock::current_time_millis() + 4_000,
                )
                .unwrap_err();
            assert!(no_reader
                .to_string()
                .contains("must match the authenticated storage cluster"));
            assert_eq!(state().0, before.0);
            let before = state();
            assert_eq!(
                resume(&mut host).unwrap(),
                PeeringRetirementResume::ReceiptRemoval(PeeringReceiptRemoval::Removed)
            );
            assert_eq!(receipt_count(), 0);
            assert_eq!(marker(), Some(true));
            let observed = state();
            assert_eq!(
                discover().unwrap(),
                Some(PeeringRetirementWork::RemovalMarker(query))
            );
            assert_eq!(state(), observed);
            assert_eq!(
                disk.query_row(
                    "SELECT count(*) FROM metadata_command_peering_retirements",
                    [],
                    |row| row.get::<_, u64>(0)
                )
                .unwrap(),
                0
            );
            let removed = state();
            assert_eq!(removed.0, before.0);
            assert_eq!(removed.1, before.1 + 2);
            assert_eq!(reservations(), independent);
            assert!(matches!(resume(&mut host),
                Err(crate::node_runtime::server::PeeringReceiptRetirementError::Authority(error))
                    if error.retained_diagnostic_message().contains("no exact committed marker deletion authorization")
            ));
            assert_eq!(state(), removed);

            install_trigger("CREATE TEMP TABLE saved_removal AS SELECT * FROM metadata_command_peering_retirement_removals; DELETE FROM metadata_command_peering_retirement_removals");
            assert!(
                server
                    .test_consume_acknowledged_peering_receipt(replay)
                    .is_err(),
                "absence is not positive removal evidence"
            );
            assert_eq!(state().0, removed.0);
            install_trigger("INSERT INTO metadata_command_peering_retirement_removals SELECT * FROM saved_removal; DROP TABLE saved_removal");
            let retry = |host: &mut ControlPlaneRaftAuthorityHost| {
                crate::control_plane::test_with_peering_retirement_authority_socket(
                    host,
                    &receipt_authority_socket,
                    node.as_u32(),
                    || {},
                    || {
                        server.retire_peering_receipt_via_configured_authority(
                            query,
                            deadline(),
                            crate::clock::current_time_millis() + 4_000,
                        )
                    },
                )
            };
            // A crossed marker or a recreated live receipt cannot confirm a replay.
            for (field, original) in [
                ("source_sha256", &actual.5),
                ("successor_sha256", &actual.8),
                ("applied_proof", &actual.9),
            ] {
                install_trigger(&format!("UPDATE metadata_command_peering_retirement_removals SET {field} = zeroblob(length({field}))"));
                assert_eq!(marker(), Some(false));
                let crossed = state();
                assert!(retry(&mut host).is_err());
                assert!(inspect_removal(&host).is_err());
                assert_eq!(state(), crossed);
                storage
                    .get_pg(pg_id.get())
                    .unwrap()
                    .conn
                    .execute(
                        &format!(
                            "UPDATE metadata_command_peering_retirement_removals SET {field} = ?1"
                        ),
                        [original],
                    )
                    .unwrap();
            }
            install_trigger("INSERT INTO metadata_command_peering_retirements
                (singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                 source_sha256, destination_epoch, successor_checksum, successor_sha256, applied_proof)
                SELECT singleton, pg_id, source_node, source_epoch, source_index, source_checksum,
                    source_sha256, destination_epoch, successor_checksum, successor_sha256, applied_proof
                FROM metadata_command_peering_retirement_removals");
            let recreated = state();
            assert!(retry(&mut host).is_err());
            assert!(inspect_removal(&host).is_err());
            assert_eq!(receipt_count(), 1);
            assert_eq!(marker(), Some(true));
            assert_eq!(state(), recreated);
            install_trigger("DELETE FROM metadata_command_peering_retirements");

            // Throw away the original result. A covering checkpoint can now
            // compact the live evidence; the exact retry requires only the marker.
            {
                let pg = storage.get_pg(pg_id.get()).unwrap();
                assert!(matches!(
                    pg.compact_complete_metadata_command_log(&topo).unwrap(),
                    crate::node_runtime::pg_store::MetadataCommandLogCompactionStatus::Compacted {
                        deleted_entries: 1,
                        ..
                    }
                ));
            }
            let reopened = complete_node_startup::reopen_raw(&installed_config, pg_id);
            assert_eq!(
                reopened
                    .test_peering_receipt_removal_matches(query)
                    .unwrap(),
                Some(true)
            );
            let after_compaction = state();
            assert_eq!(
                retry(&mut host).unwrap(),
                PeeringReceiptRemoval::ExactReplay
            );
            let mut no_report = installed_config.clone();
            no_report.pending_metadata_command_recoveries.clear();
            server
                .install_control_plane_runtime_config(no_report.clone())
                .unwrap();
            let last_log = runtime.block_on(raft.status()).unwrap().last_log_id();
            let observation = host
                .observe_peering_receipt_removal(query, deadline())
                .unwrap();
            assert_eq!(observation.receipt(), query);
            let observation = runtime.block_on(observation.revalidate_on(&raft)).unwrap();
            assert_eq!(observation.receipt(), query);
            assert_eq!(
                runtime.block_on(raft.status()).unwrap().last_log_id(),
                last_log
            );
            let mut crossed_authority = acknowledged_snapshot.clone();
            crossed_authority
                .test_set_peering_member_endpoint(node, "/replaced/after-removal.sock");
            assert!(acknowledged_snapshot
                .prepare_peering_receipt_removal_probe(query, deadline())
                .unwrap()
                .validate(&crossed_authority)
                .is_err());
            assert_eq!(
                host.current_snapshot_for_test().unwrap(),
                acknowledged_snapshot
            );
            assert_eq!(state(), after_compaction);

            // The old reporter still owns the local marker, but the current
            // Active route has another primary. No historical route is
            // configured on the storage receiver.
            let (aged, new_primary) =
                acknowledged_snapshot.test_advance_peering_receipt_access(query);
            let access_epoch = aged.cluster_epoch();
            let (aged_raft, aged_host, aged_log) = seed_aged_authority(aged.clone());
            let mut aged_host =
                aged_host.test_with_peering_receipt_reader(reader(endpoint.clone().into()));
            assert!(
                matches!(
                    runtime.block_on(observation.test_admit_prune_on(&aged_raft)),
                    Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
                ),
                "an authenticated observation cannot cross Raft processes"
            );
            assert!(
                inspect_removal(&aged_host).is_err(),
                "receiver still has the old epoch"
            );
            assert_eq!(state(), after_compaction);
            let advanced = advanced_config(access_epoch, new_primary);
            server
                .install_control_plane_runtime_config(advanced.clone())
                .unwrap();
            let aged_observation = aged_host
                .observe_peering_receipt_removal(query, deadline())
                .unwrap();
            assert_eq!(
                runtime
                    .block_on(aged_observation.test_admit_prune_on(&aged_raft))
                    .unwrap(),
                (query, aged_log)
            );
            let checkpoint = aged_raft.durability_metric_snapshots().checkpoint;
            // Leave a live window after the transport's skew deduction;
            // this case is meant to expire during proposal preparation.
            let short = aged_host
                .observe_peering_receipt_removal(
                    query,
                    Instant::now()
                        + Duration::from_millis(
                            crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS + 850,
                        ),
                )
                .unwrap_or_else(|error| panic!("{}", error.retained_diagnostic_message()));
            aged_raft.pause_next_proposal_after_lease_confirmation_for_test(Duration::from_secs(4));
            let error = runtime
                .block_on(short.test_admit_prune_on(&aged_raft))
                .unwrap_err();
            assert!(
                error.retained_diagnostic_message().contains(
                    "Peering receipt prune expired while preparing the writable proposal"
                ),
                "{error:?}"
            );
            assert_eq!(
                aged_raft.durability_metric_snapshots().checkpoint,
                checkpoint
            );
            assert_eq!(aged_host.current_snapshot_for_test().unwrap(), aged);
            let (prune_input, trial) = aged_host
                .test_trial_peering_receipt_prune(
                    aged_host
                        .observe_peering_receipt_removal(query, deadline())
                        .unwrap(),
                )
                .unwrap();
            assert!(!trial.acknowledges_peering_retirement(query));
            assert!(trial.test_authorizes_peering_marker_deletion(query));
            let snapshot_bytes =
                crate::control_plane_command::encode_control_plane_snapshot(&trial).unwrap();
            let restored_trial =
                crate::control_plane_command::decode_control_plane_snapshot(&snapshot_bytes)
                    .unwrap();
            assert_eq!(restored_trial, trial);
            assert_eq!(
                aged.test_replay_peering_prune(&prune_input).unwrap(),
                (trial.clone(), true)
            );
            assert_eq!(
                restored_trial
                    .test_replay_peering_prune(&prune_input)
                    .unwrap(),
                (restored_trial, false)
            );
            assert_eq!(aged_host.current_snapshot_for_test().unwrap(), aged);
            assert!(
                crate::control_plane_command::decode_control_plane_command(&prune_input).is_err(),
                "bare CPTP bytes are not a framed Raft command"
            );
            assert_eq!(
                runtime.block_on(aged_raft.status()).unwrap().last_log_id(),
                aged_log
            );
            assert_eq!(state(), after_compaction);
            let old_term_observation = aged_host
                .observe_peering_receipt_removal(query, deadline())
                .unwrap();
            let in_flight_observation = runtime
                .block_on(aged_raft.linearized_peering_receipt_removal_probe(query, deadline()))
                .unwrap()
                .inspect(&reader(endpoint.clone().into()))
                .unwrap();
            runtime.block_on(async {
                let term = aged_raft.status().await.unwrap().current_term().unwrap();
                assert!(aged_raft.force_step_down_for_test(2).await.unwrap());
                aged_raft.trigger_local_election_for_test().await.unwrap();
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        let status = aged_raft.status().await.unwrap();
                        if status.linearized_authority_serving()
                            && status.current_term().unwrap() > term
                        {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
            });
            assert!(
                matches!(
                    runtime.block_on(old_term_observation.test_admit_prune_on(&aged_raft)),
                    Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
                ),
                "a fresh read in the next term cannot revive the old handoff"
            );
            assert!(
                matches!(
                    runtime.block_on(in_flight_observation.qualify()),
                    Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
                ),
                "an RPC confirmed in the old term cannot be qualified in the next term"
            );
            assert_eq!(
                inspect_removal(&aged_host).unwrap_or_else(|error| panic!(
                    "fresh removal read after election: {}",
                    error.retained_diagnostic_message()
                )),
                query
            );
            let same_term = aged_host
                .observe_peering_receipt_removal(query, deadline())
                .unwrap();
            let in_flight_same_term = runtime
                .block_on(aged_raft.linearized_peering_receipt_removal_probe(query, deadline()))
                .unwrap()
                .inspect(&reader(endpoint.clone().into()))
                .unwrap();
            let fresh_base = runtime.block_on(aged_raft.status()).unwrap();
            runtime
                .block_on(aged_raft.submit_control_plane_command(
                    crate::control_plane_command::ControlPlaneCommand::MarkNodeAvailability {
                        node_id: node,
                        availability: crate::control_plane::NodeAvailabilityState::Suspect,
                    },
                ))
                .unwrap();
            let changed_base = runtime.block_on(aged_raft.status()).unwrap();
            assert_eq!(changed_base.current_term(), fresh_base.current_term());
            assert_ne!(changed_base.last_log_id(), fresh_base.last_log_id());
            let qualification = runtime.block_on(in_flight_same_term.qualify());
            assert!(
                matches!(qualification, Err(error) if error.retained_diagnostic_message().contains(
                    "Peering removal observation no longer matches the acknowledged reporter"
                ))
            );
            let error = runtime
                .block_on(same_term.test_admit_prune_on(&aged_raft))
                .unwrap_err();
            assert!(
                error.retained_diagnostic_message().contains(
                    "Peering removal observation no longer matches the acknowledged reporter"
                ),
                "{error:?}"
            );
            assert_eq!(
                runtime.block_on(aged_raft.status()).unwrap().last_log_id(),
                changed_base.last_log_id(),
            );
            assert!(aged_host
                .current_snapshot_for_test()
                .unwrap()
                .acknowledges_peering_retirement(query));
            assert_eq!(state(), after_compaction);
            let prune_path = dir.path().join("pruned-retirement-authority.state");
            let prune_raft = Arc::new(runtime.block_on(
                crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
                    aged.clone(),
                    &prune_path,
                ),
            ).unwrap());
            let prune_base = runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        let status = prune_raft.status().await.unwrap();
                        if status.linearized_authority_serving() {
                            break status.last_log_index().unwrap();
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap()
            });
            let prune_host = ControlPlaneRaftAuthorityHost::new_for_test(
                runtime.handle().clone(),
                Arc::clone(&prune_raft),
                true,
            )
            .unwrap()
            .test_with_peering_receipt_reader(reader(endpoint.clone().into()));
            let mut submitter = prune_host.clone();
            let lookup = crate::control_plane::test_peering_marker_deletion_socket;
            let observe_deletion = || {
                prune_host
                    .observe_peering_marker_deletion(query, deadline())
                    .map(|evidence| evidence.subject())
            };
            assert!(observe_deletion()
                .err()
                .unwrap()
                .retained_diagnostic_message()
                .contains("no exact committed marker deletion authorization"));
            assert!(lookup(&mut submitter, query, 1)
                .unwrap_err()
                .retained_diagnostic_message()
                .contains("no exact committed marker deletion authorization"));
            let command = ControlPlaneCommand::PrunePeeringRetirement(
                crate::control_plane::PrunePeeringRetirement::decode(&prune_input).unwrap(),
            );
            for result in [
                runtime.block_on(prune_raft.submit_control_plane_command(command.clone())),
                runtime.block_on(
                    prune_raft.submit_control_plane_command_derived(|_| Ok(command.clone())),
                ),
            ] {
                assert!(matches!(result,
                    Err(crate::control_plane::ControlPlaneError::PeeringRetirementRejected { reason })
                        if reason.contains("locally authenticated storage removal observation")
                ));
            }
            assert_eq!(
                runtime
                    .block_on(prune_raft.status())
                    .unwrap()
                    .last_log_index(),
                Some(prune_base)
            );
            let before = prune_raft
                .durability_metric_snapshots()
                .checkpoint
                .store_total;
            let crossed_observation = prune_host
                .observe_peering_receipt_removal(query, deadline())
                .unwrap();
            assert!(matches!(
                aged_host.submit_peering_receipt_prune(crossed_observation),
                Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
            ));
            assert_eq!(
                runtime.block_on(aged_raft.status()).unwrap().last_log_id(),
                changed_base.last_log_id()
            );
            let another_observation = prune_host
                .observe_peering_receipt_removal(query, deadline())
                .unwrap();
            let mut cursor =
                crate::control_plane_raft_host::PeeringRetirementAuthorityCursor::default();
            let mut retirement_pass = || {
                let attempts = prune_host
                    .run_peering_retirement_authority_pass(&mut cursor, deadline(), || true)
                    .unwrap();
                let [(visited, result)] = attempts.try_into().unwrap();
                assert_eq!(visited, pg_id);
                result
            };
            let worker = prune_host
                .spawn_peering_retirement_worker()
                .unwrap()
                .expect("the configured reader starts the retirement lane");
            let until = Instant::now() + Duration::from_secs(3);
            loop {
                match lookup(&mut submitter, query, 1) {
                    Ok(_) => break,
                    Err(error) => assert!(
                        Instant::now() < until,
                        "the retirement lane did not publish a durable prune: {error:?}"
                    ),
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            drop(worker);
            assert!(
                retirement_pass()
                    .unwrap_err()
                    .retained_diagnostic_message()
                    .contains("storage-node diagnostic redacted"),
                "an authorized marker without a local deletion receipt cannot complete"
            );
            assert!(matches!(
                prune_host.submit_peering_receipt_prune(another_observation),
                Err(error) if error.retained_diagnostic_message().contains(
                    "Peering removal observation no longer matches the acknowledged reporter"
                )
            ));
            assert_eq!(
                runtime
                    .block_on(prune_raft.status())
                    .unwrap()
                    .last_log_index(),
                Some(prune_base + 1)
            );
            assert_eq!(
                prune_raft
                    .durability_metric_snapshots()
                    .checkpoint
                    .store_total,
                before + 1
            );
            let restored =
                crate::control_plane_raft::ControlPlaneRaftAuthority::test_read_checkpoint_snapshot(
                    &prune_path,
                );
            assert_eq!(restored, prune_host.current_snapshot_for_test().unwrap());
            assert!(restored.test_authorizes_peering_marker_deletion(query));
            assert!(!restored.acknowledges_peering_retirement(query));
            let exact = crate::control_plane_raft::ControlPlaneRaftAuthority::test_read_checkpoint_prune_command(&prune_path);
            let ControlPlaneCommand::PrunePeeringRetirement(input) = &exact else {
                panic!("checkpoint did not retain the prune");
            };
            let authorised = lookup(&mut submitter, query, 1).unwrap();
            assert_eq!(authorised.receipt(), query);
            assert_eq!(
                authorised.prune_sha256(),
                checksum::sha256::digest(&input.encode())
            );
            assert!(authorised.matches_process("complete-log-rpc-test", node, 1));
            assert!(!authorised.matches_process("complete-log-rpc-test", node, 2));
            assert!(authorised.is_live());
            assert!(lookup(&mut submitter, query, 2)
                .unwrap_err()
                .retained_diagnostic_message()
                .contains("requires the current leased reporter"));
            let crossed = crate::control_plane::PeeringRetirementReceiptQuery {
                successor: crate::control_plane::PendingMetadataCommandObservation::new(
                    query.successor.cluster_epoch(),
                    std::num::NonZeroU64::new(query.successor.log_index()).unwrap(),
                    query.successor.command_checksum(),
                    [0xa1; 32],
                ),
                ..query
            };
            assert!(lookup(&mut submitter, crossed, 1)
                .unwrap_err()
                .retained_diagnostic_message()
                .contains("no exact committed marker deletion authorization"));
            assert_eq!(
                runtime
                    .block_on(prune_raft.status())
                    .unwrap()
                    .last_log_index(),
                Some(prune_base + 1)
            );
            assert_eq!(
                prune_raft
                    .durability_metric_snapshots()
                    .checkpoint
                    .store_total,
                before + 1
            );
            let replay = crate::control_plane_command::ControlPlaneCommandStateMachine::apply_control_plane_command(&restored, exact).unwrap();
            assert!(!replay.changed());
            assert_eq!(replay.into_snapshot(), restored);
            let uncheckpointed_path = dir.path().join("uncheckpointed-prune-authority.state");
            let uncheckpointed_raft = Arc::new(runtime.block_on(
                crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
                    restored, &uncheckpointed_path,
                ),
            ).unwrap());
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(3), async {
                    while !uncheckpointed_raft
                        .status()
                        .await
                        .unwrap()
                        .linearized_authority_serving()
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
            });
            let mut uncheckpointed_host = ControlPlaneRaftAuthorityHost::new_for_test(
                runtime.handle().clone(),
                Arc::clone(&uncheckpointed_raft),
                true,
            )
            .unwrap();
            assert!(lookup(&mut uncheckpointed_host, query, 1)
                .unwrap_err()
                .retained_diagnostic_message()
                .contains("not yet covered by a durable checkpoint"));
            assert!(
                !uncheckpointed_path.exists(),
                "lookup must not publish a checkpoint"
            );
            runtime
                .block_on(uncheckpointed_raft.store_durable_restart_artifact_for_test())
                .unwrap();
            assert_eq!(
                lookup(&mut uncheckpointed_host, query, 1)
                    .unwrap()
                    .prune_sha256(),
                authorised.prune_sha256()
            );
            runtime.block_on(uncheckpointed_raft.shutdown()).unwrap();
            assert_eq!(state(), after_compaction);

            use crate::node_runtime::server::PeeringMarkerDeletion;
            let digest = authorised.prune_sha256();
            let require_deletion_rejected = || {
                let before = state();
                {
                    let pg = storage.get_pg(pg_id.get()).unwrap();
                    assert!(matches!(
                        pg.inspect_peering_receipt_removal(query, Some(digest)),
                        Err(CompletePendingInspectionError::Store(
                            StoreError::RouteCapabilitySubjectMismatch {
                                operation: "inspect exact durable Peering receipt removal",
                            }
                        ))
                    ));
                }
                // The signed path must also reject, without exposing the
                // storage node's retained diagnostic to the authority caller.
                assert!(observe_deletion()
                    .unwrap_err()
                    .retained_diagnostic_message()
                    .contains("storage-node diagnostic redacted"));
                assert_eq!(state(), before);
            };
            require_deletion_rejected(); // A live marker is not a deletion receipt.
            let marker_digest = || {
                storage.get_pg(pg_id.get()).unwrap().conn.query_row(
                    "SELECT prune_command_sha256 FROM metadata_command_peering_retirement_removals",
                    [], |row| row.get::<_, Option<Vec<u8>>>(0),
                ).unwrap()
            };
            let configured_delete = |host: &mut ControlPlaneRaftAuthorityHost| {
                crate::control_plane::test_with_peering_retirement_authority_socket(
                    host,
                    &receipt_authority_socket,
                    node.as_u32(),
                    require_unlocked,
                    || {
                        server.delete_peering_marker_via_configured_authority(
                            query,
                            deadline(),
                            crate::clock::current_time_millis() + 2_000,
                        )
                    },
                )
            };
            let active_marker = state();
            assert!(matches!(
                configured_delete(&mut aged_host),
                Err(crate::node_runtime::server::PeeringReceiptRetirementError::Authority(_))
            ));
            assert_eq!(
                state(),
                active_marker,
                "denied confirmation must not enter SQLite"
            );
            install_trigger("UPDATE metadata_command_peering_retirement_removals SET source_sha256 = zeroblob(32)");
            let crossed_local = state();
            assert!(server
                .test_consume_peering_marker_deletion(authorised)
                .is_err());
            assert_eq!(state(), crossed_local);
            storage
                .get_pg(pg_id.get())
                .unwrap()
                .conn
                .execute(
                    "UPDATE metadata_command_peering_retirement_removals SET source_sha256 = ?1",
                    [query.source.pending().command_sha256().as_slice()],
                )
                .unwrap();
            install_trigger(
                "CREATE TEMP TRIGGER abort_marker_completion AFTER UPDATE OF prune_command_sha256
                 ON metadata_command_peering_retirement_removals
                 BEGIN SELECT RAISE(ABORT, 'injected marker completion failure'); END",
            );
            assert!(resume(&mut submitter).is_err());
            assert_eq!(marker_digest(), None);
            assert_eq!(marker(), Some(true));
            install_trigger("DROP TRIGGER abort_marker_completion");
            assert_eq!(
                discover().unwrap(),
                Some(PeeringRetirementWork::RemovalMarker(query))
            );
            let before_delete = state();
            assert_eq!(
                resume(&mut submitter).unwrap(),
                PeeringRetirementResume::MarkerDeletion(PeeringMarkerDeletion::Deleted)
            );
            assert_eq!(state(), (before_delete.0, before_delete.1 + 1));
            assert_eq!(
                marker(),
                Some(false),
                "completed deletion must not look like an active removal marker"
            );
            assert_eq!(marker_digest().as_deref(), Some(digest.as_slice()));
            let observed = state();
            assert_eq!(
                discover().unwrap(),
                Some(PeeringRetirementWork::DeletionReceipt(query, digest))
            );
            assert_eq!(state(), observed);
            {
                let reopened = complete_node_startup::reopen_raw(&advanced, pg_id);
                assert_eq!(reopened.conn.query_row(
                    "SELECT prune_command_sha256 FROM metadata_command_peering_retirement_removals",
                    [], |row| row.get::<_, Vec<u8>>(0),
                ).unwrap(), digest);
                assert!(reopened
                    .inspect_peering_receipt_removal(query, None)
                    .is_err());
                assert_eq!(
                    reopened
                        .inspect_peering_receipt_removal(query, Some(digest))
                        .unwrap()
                        .subject(),
                    (query, Some(digest))
                );
                assert_eq!(
                    reopened
                        .discover_peering_retirement_work(node, access_epoch, deadline())
                        .unwrap(),
                    Some(PeeringRetirementWork::DeletionReceipt(query, digest))
                );
                assert!(reopened
                    .discover_peering_retirement_work(
                        node,
                        query.source.pending().cluster_epoch(),
                        deadline()
                    )
                    .is_err());
            }
            let deleted = state();
            assert_eq!(observe_deletion().unwrap(), (query, digest));
            assert_eq!(state(), deleted);
            let before_admission = prune_host.current_snapshot_for_test().unwrap();
            let base = runtime.block_on(prune_raft.status()).unwrap().last_log_id();
            let qualified = || {
                prune_host
                    .observe_peering_marker_deletion(query, deadline())
                    .unwrap()
            };
            let (admitted, input, mut trial) = prune_host
                .test_trial_peering_marker_deletion(qualified())
                .unwrap();
            assert_eq!(Some(admitted), base);
            assert!(trial.completed(query, digest));
            assert!(!trial.completed(query, [0; 32]));
            assert!(!trial.retains_active_authorization(query));
            assert!(!trial.pins_route(query.source.pending().cluster_epoch(), pg_id));
            assert!(!trial.pins_route(query.successor.cluster_epoch(), pg_id));
            assert!(!trial.replay(&input).unwrap());
            assert!(crate::control_plane_command::decode_control_plane_command(&input).is_err());
            {
                use crate::control_plane_command::{
                    decode_control_plane_command, encode_control_plane_command,
                    CommittedControlPlaneCommandOutcome, ControlPlaneLogId,
                    ReplicatedControlPlaneStateMachine,
                };
                let completion = ControlPlaneCommand::RetirePeeringMarkerAuthorization(
                    crate::control_plane::RetirePeeringMarkerAuthorization::decode(&input).unwrap(),
                );
                let framed = encode_control_plane_command(&completion).unwrap();
                let decoded = decode_control_plane_command(&framed).unwrap();
                for result in [
                    runtime.block_on(prune_raft.submit_control_plane_command(decoded.clone())),
                    runtime.block_on(
                        prune_raft.submit_control_plane_command_derived(|_| Ok(decoded.clone())),
                    ),
                ] {
                    assert!(matches!(result,
                        Err(crate::control_plane::ControlPlaneError::PeeringRetirementRejected { reason })
                            if reason.contains("locally authenticated marker completion")
                    ));
                }
                let mut replica =
                    ReplicatedControlPlaneStateMachine::new(before_admission.clone(), None)
                        .unwrap();
                let committed = replica
                    .apply_committed_command(ControlPlaneLogId::new(1, 1).unwrap(), decoded.clone())
                    .unwrap();
                assert!(matches!(committed.outcome(),
                    CommittedControlPlaneCommandOutcome::Applied(applied)
                        if applied.changed()
                ));
                assert_eq!(
                    crate::control_plane_command::encode_control_plane_snapshot(replica.snapshot())
                        .unwrap(),
                    trial.encode_v36_trial().unwrap()
                );
                let committed = replica
                    .apply_committed_command(ControlPlaneLogId::new(1, 2).unwrap(), decoded)
                    .unwrap();
                assert!(matches!(committed.outcome(),
                    CommittedControlPlaneCommandOutcome::Applied(applied)
                        if !applied.changed()
                ));
            }
            let candidate_snapshot = trial.encode_candidate_snapshot().unwrap();
            let mut restored =
                crate::control_plane::PeeringCompletionTrial::restore_candidate_snapshot(
                    &candidate_snapshot,
                )
                .unwrap();
            assert!(restored.completed(query, digest));
            assert!(!restored.replay(&input).unwrap());
            let ordinary_candidate = trial.encode_v36_trial().unwrap();
            let mut restored = crate::control_plane::PeeringCompletionTrial::restore_v36_trial(
                &ordinary_candidate,
            )
            .unwrap();
            assert!(restored.completed(query, digest));
            assert!(!restored.replay(&input).unwrap());
            assert!(matches!(
                aged_host.test_trial_peering_marker_deletion(qualified()),
                Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
            ));
            let short = prune_host
                .observe_peering_marker_deletion(
                    query,
                    Instant::now()
                        + Duration::from_millis(
                            crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS + 850,
                        ),
                )
                .unwrap_or_else(|error| panic!("{}", error.retained_diagnostic_message()));
            prune_raft
                .pause_next_proposal_after_lease_confirmation_for_test(Duration::from_secs(4));
            let error = submitter
                .submit_peering_marker_completion(short)
                .unwrap_err();
            assert!(
                error.retained_diagnostic_message().contains(
                    "Peering marker deletion completion expired while preparing the writable proposal"
                ),
                "{error:?}",
            );
            assert_eq!(
                prune_host.current_snapshot_for_test().unwrap(),
                before_admission
            );
            assert_eq!(
                runtime.block_on(prune_raft.status()).unwrap().last_log_id(),
                base
            );
            assert_eq!(state(), deleted);
            assert_eq!(
                configured_delete(&mut submitter).unwrap(),
                PeeringMarkerDeletion::ExactReplay
            );
            assert_eq!(state(), deleted);
            install_trigger("UPDATE metadata_command_peering_retirement_removals SET prune_command_sha256 = zeroblob(32)");
            let crossed_digest = state();
            assert!(configured_delete(&mut submitter).is_err());
            assert_eq!(state(), crossed_digest);
            require_deletion_rejected();
            install_trigger("CREATE TEMP TABLE saved_marker_completion AS SELECT * FROM metadata_command_peering_retirement_removals; DELETE FROM metadata_command_peering_retirement_removals");
            let missing = state();
            assert!(configured_delete(&mut submitter).is_err());
            assert_eq!(state(), missing);
            require_deletion_rejected();
            install_trigger("INSERT INTO metadata_command_peering_retirement_removals SELECT * FROM saved_marker_completion; DROP TABLE saved_marker_completion");
            storage.get_pg(pg_id.get()).unwrap().conn.execute(
                "UPDATE metadata_command_peering_retirement_removals SET prune_command_sha256 = ?1",
                [digest.as_slice()],
            ).unwrap();
            assert_eq!(
                runtime
                    .block_on(prune_raft.status())
                    .unwrap()
                    .last_log_index(),
                Some(prune_base + 1)
            );
            assert_eq!(
                prune_raft
                    .durability_metric_snapshots()
                    .checkpoint
                    .store_total,
                before + 1
            );
            let reconcile = |probe, prune| {
                prune_host.test_reconcile_peering_marker_completion(probe, prune, deadline())
            };
            let configured_completion =
                |host: &mut ControlPlaneRaftAuthorityHost, subject, prune| {
                    crate::control_plane::test_with_peering_retirement_authority_socket(
                        host,
                        &receipt_authority_socket,
                        node.as_u32(),
                        || {},
                        || {
                            server.test_read_peering_marker_completion(
                                subject,
                                prune,
                                deadline(),
                                crate::clock::current_time_millis() + 2_000,
                            )
                        },
                    )
                };
            assert!(
                !reconcile(query, digest).unwrap(),
                "authorization alone is not completion"
            );
            assert!(configured_completion(&mut submitter, query, digest).is_err());
            let before_wait = state();
            assert!(matches!(resume(&mut submitter),
                Err(crate::node_runtime::server::PeeringReceiptRetirementError::Authority(error))
                    if error.retained_diagnostic_message().contains("no exact durable marker completion")
            ));
            assert_eq!(state(), before_wait);
            let crossed_completion = qualified();
            let crossed_tip = runtime.block_on(aged_raft.status()).unwrap().last_log_id();
            assert!(matches!(
                aged_host.submit_peering_marker_completion(crossed_completion),
                Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
            ));
            assert_eq!(
                runtime.block_on(aged_raft.status()).unwrap().last_log_id(),
                crossed_tip
            );
            let retry = qualified();
            // The caller gets a lost-reply error only after the real submit
            // and its durability boundary have both succeeded.
            let lost: Result<(), _> = (|| {
                retirement_pass()?;
                Err(crate::control_plane::ControlPlaneError::rpc_remote(
                    "injected lost marker completion reply",
                ))
            })();
            assert!(matches!(lost,
                Err(error) if error.retained_diagnostic_message().contains("injected lost marker completion reply")
            ));
            assert!(reconcile(query, digest).unwrap());
            let local_before_lookup = state();
            let confirmation = configured_completion(&mut submitter, query, digest).unwrap();
            assert_eq!(confirmation.subject(), (query, digest));
            assert!(confirmation.matches_live_process("complete-log-rpc-test", node, 1));
            assert!(!confirmation.matches_live_process("complete-log-rpc-test", node, 2));
            assert!(configured_completion(&mut submitter, crossed, digest).is_err());
            assert!(configured_completion(&mut submitter, query, [0; 32]).is_err());
            assert_eq!(state(), local_before_lookup);
            assert!(!reconcile(crossed, digest).unwrap());
            assert!(!reconcile(query, [0; 32]).unwrap());
            assert!(submitter.submit_peering_marker_completion(retry).is_err());
            let restored =
                crate::control_plane_raft::ControlPlaneRaftAuthority::test_read_checkpoint_snapshot(
                    &prune_path,
                );
            assert!(restored.has_exact_peering_marker_completion(query, digest));
            assert!(!restored.test_authorizes_peering_marker_deletion(query));
            let uncheckpointed_path = dir.path().join("uncheckpointed-marker-completion.state");
            let uncheckpointed = Arc::new(runtime.block_on(
                crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
                    restored, &uncheckpointed_path,
                ),
            ).unwrap());
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(3), async {
                    while !uncheckpointed
                        .status()
                        .await
                        .unwrap()
                        .linearized_authority_serving()
                    {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
            });
            let mut host = ControlPlaneRaftAuthorityHost::new_for_test(
                runtime.handle().clone(),
                Arc::clone(&uncheckpointed),
                true,
            )
            .unwrap();
            let error = host
                .test_reconcile_peering_marker_completion(query, digest, deadline())
                .unwrap_err();
            assert!(error
                .retained_diagnostic_message()
                .contains("not yet covered by a durable checkpoint"));
            assert!(configured_completion(&mut host, query, digest).is_err());
            assert!(
                !uncheckpointed_path.exists(),
                "reconciliation must not publish a checkpoint"
            );
            runtime.block_on(uncheckpointed.shutdown()).unwrap();
            assert_eq!(marker_digest().as_deref(), Some(digest.as_slice()));
            use crate::node_runtime::server::PeeringMarkerCompletionClear;
            let clear = |host: &mut ControlPlaneRaftAuthorityHost| {
                crate::control_plane::test_with_peering_retirement_authority_socket(
                    host,
                    &receipt_authority_socket,
                    node.as_u32(),
                    require_unlocked,
                    || {
                        server.clear_peering_marker_completion_via_configured_authority(
                            query,
                            digest,
                            deadline(),
                            crate::clock::current_time_millis() + 2_000,
                        )
                    },
                )
            };
            install_trigger("CREATE TEMP TABLE saved_clear_completion AS SELECT * FROM metadata_command_peering_retirement_removals");
            for damage in [
                "UPDATE metadata_command_peering_retirement_removals SET prune_command_sha256 = NULL",
                "UPDATE metadata_command_peering_retirement_removals SET prune_command_sha256 = zeroblob(32)",
                "UPDATE metadata_command_peering_retirement_removals SET source_sha256 = zeroblob(32)",
                "INSERT INTO metadata_command_peering_retirements
                 (singleton, pg_id, source_node, source_epoch, source_index, source_checksum, source_sha256,
                  destination_epoch, successor_checksum, successor_sha256, applied_proof)
                 SELECT singleton, pg_id, source_node, source_epoch, source_index, source_checksum, source_sha256,
                        destination_epoch, successor_checksum, successor_sha256, applied_proof
                 FROM saved_clear_completion",
            ] {
                install_trigger(damage);
                let before = state();
                let before_digest = marker_digest();
                let error = clear(&mut submitter).unwrap_err();
                assert!(matches!(error, crate::node_runtime::server::PeeringReceiptRetirementError::Local(error)
                    if error.message.contains("clear durable Peering marker completion receipt")
                ));
                assert_eq!(state(), before);
                assert_eq!(marker_digest(), before_digest);
                if damage.starts_with("INSERT") {
                    assert!(discover().is_err(), "coexisting rows must not be selected");
                    assert_eq!(state(), before);
                }
                install_trigger(
                    "DELETE FROM metadata_command_peering_retirements;
                     DELETE FROM metadata_command_peering_retirement_removals;
                     INSERT INTO metadata_command_peering_retirement_removals SELECT * FROM saved_clear_completion"
                );
            }
            for damage in [
                "UPDATE metadata_command_peering_retirement_removals SET source_node = source_node + 1",
                "UPDATE metadata_command_peering_retirement_removals SET pg_id = pg_id + 1",
                "UPDATE metadata_command_peering_retirement_removals SET applied_proof = zeroblob(34)",
                "UPDATE metadata_command_peering_retirement_removals SET successor_checksum = successor_checksum + 1",
            ] {
                install_trigger(damage);
                let before = state();
                assert!(discover().is_err(), "{damage}");
                assert_eq!(state(), before);
                install_trigger(
                    "DELETE FROM metadata_command_peering_retirement_removals;
                     INSERT INTO metadata_command_peering_retirement_removals SELECT * FROM saved_clear_completion"
                );
            }
            let armed = configured_completion(&mut submitter, query, digest).unwrap();
            let frozen_now = crate::clock::current_time_millis();
            let clocks = crate::clock::test_time_and_monotonic_override_guard(
                frozen_now,
                crate::clock::monotonic_time_millis(),
            );
            let clock = crate::clock::test_time_override_guard(frozen_now);
            {
                let control = clock.control();
                storage
                    .get_pg(pg_id.get())
                    .unwrap()
                    .conn
                    .create_scalar_function(
                        "test_expire_marker_completion",
                        0,
                        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                        move |_| {
                            control.set(frozen_now + 2_001);
                            Ok(1)
                        },
                    )
                    .unwrap();
            }
            install_trigger(
                "CREATE TEMP TRIGGER expire_completion_after_delete
                 AFTER DELETE ON metadata_command_peering_retirement_removals
                 BEGIN SELECT test_expire_marker_completion(); END",
            );
            let error = server
                .test_consume_peering_marker_completion(armed)
                .unwrap_err();
            assert_eq!(
                error.code,
                crate::storage_rpc::StorageRpcErrorCode::TransportTimeout,
                "{error:?}",
            );
            assert_eq!(
                crate::clock::current_time_millis(),
                frozen_now + 2_001,
                "DELETE trigger must run"
            );
            drop(clock);
            drop(clocks);
            assert_eq!(
                marker_digest().as_deref(),
                Some(digest.as_slice()),
                "expiry before commit must roll back DELETE"
            );
            install_trigger("DROP TRIGGER expire_completion_after_delete");
            storage
                .get_pg(pg_id.get())
                .unwrap()
                .conn
                .remove_function("test_expire_marker_completion", 0)
                .unwrap();
            install_trigger(
                "CREATE TEMP TRIGGER fail_completion_after_delete
                 AFTER DELETE ON metadata_command_peering_retirement_removals
                 BEGIN SELECT RAISE(ABORT, 'injected completion clear failure'); END",
            );
            let error = clear(&mut submitter).unwrap_err();
            assert!(
                matches!(error, crate::node_runtime::server::PeeringReceiptRetirementError::Local(error)
                    if error.message.contains("injected completion clear failure")
                )
            );
            assert_eq!(marker_digest().as_deref(), Some(digest.as_slice()));
            install_trigger("DROP TRIGGER fail_completion_after_delete");
            let crossed = crate::control_plane::test_with_peering_retirement_authority_socket(
                &mut submitter,
                &receipt_authority_socket,
                node.as_u32(),
                || {
                    install_trigger(
                    "UPDATE metadata_command_peering_retirement_removals SET source_sha256 = zeroblob(32)",
                )
                },
                || {
                    server.test_resume_peering_retirement_once(
                        pg_id,
                        deadline(),
                        crate::clock::current_time_millis() + 2_000,
                    )
                },
            );
            assert!(matches!(crossed,
                Err(crate::node_runtime::server::PeeringReceiptRetirementError::Local(error))
                    if error.message.contains("clear durable Peering marker completion receipt")
            ));
            assert_eq!(marker(), Some(false), "crossed receipt must not be cleared");
            install_trigger(
                "DELETE FROM metadata_command_peering_retirement_removals;
                 INSERT INTO metadata_command_peering_retirement_removals SELECT * FROM saved_clear_completion",
            );
            let before_clear = state();
            let lost_clear: Result<(), _> = (|| {
                assert_eq!(
                    resume(&mut submitter)?,
                    PeeringRetirementResume::CompletionClear(PeeringMarkerCompletionClear::Cleared)
                );
                Err(
                    crate::node_runtime::server::PeeringReceiptRetirementError::Local(
                        crate::storage_rpc::StorageRpcErrorResponse {
                            code: crate::storage_rpc::StorageRpcErrorCode::TransportClosed,
                            message: "injected lost local receipt-clear reply".into(),
                        },
                    ),
                )
            })();
            assert!(
                matches!(lost_clear, Err(crate::node_runtime::server::PeeringReceiptRetirementError::Local(error))
                    if error.message.contains("injected lost local receipt-clear reply")
                )
            );
            assert_eq!(
                state().0,
                before_clear.0,
                "clear may not change replicated metadata"
            );
            assert_eq!(marker(), None);
            let cleared = state();
            assert_eq!(cleared.1, before_clear.1 + 1);
            assert_eq!(discover().unwrap(), None);
            assert_eq!(
                server
                    .test_resume_peering_retirement_once(
                        pg_id,
                        deadline(),
                        crate::clock::current_time_millis() + 2_000,
                    )
                    .unwrap(),
                PeeringRetirementResume::Idle
            );
            assert_eq!(
                clear(&mut submitter).unwrap(),
                PeeringMarkerCompletionClear::AlreadyAbsent
            );
            assert_eq!(state(), cleared);
            let reopened = complete_node_startup::reopen_raw(&advanced, pg_id);
            assert_eq!(
                reopened
                    .test_peering_receipt_removal_matches(query)
                    .unwrap(),
                None
            );
            assert!(reconcile(query, digest).unwrap());
            assert_eq!(
                runtime
                    .block_on(prune_raft.status())
                    .unwrap()
                    .last_log_index(),
                Some(prune_base + 2),
            );
            assert_eq!(
                prune_raft
                    .durability_metric_snapshots()
                    .checkpoint
                    .store_total,
                before + 2,
            );
            runtime.block_on(prune_raft.shutdown()).unwrap();
            runtime.block_on(aged_raft.shutdown()).unwrap();
            runtime.block_on(raft.shutdown()).unwrap();
        } else {
            storage
                .get_pg(pg_id.get())
                .unwrap()
                .conn
                .execute("DELETE FROM metadata_command_peering_retirements", [])
                .unwrap();
        }
        let absent = state();
        assert!(
            inspect_retirement().is_err(),
            "absence of both slot and receipt is not retirement"
        );
        assert_eq!(state(), absent);
    });
}

fn require_retirement_pin(error: StoreError) {
    assert!(
        matches!(
            error,
            StoreError::MetadataCommandContention {
                context: "metadata history pinned by pending Peering retirement acknowledgement"
            }
        ),
        "{error:?}"
    );
}

fn assert_retirement_prefix_pinned(
    pg: &PgStore,
    node: NodeId,
    topology: &crate::PgTopology,
    state: crate::metadata_command::MetadataCommandReplicaState,
    subject: &StagingSubject,
    bucket: crate::metadata_command::BucketRecord,
) {
    use crate::metadata_command::{PutBucketVersioningCommand, ReserveObjectVersionCommand};
    let assert_legacy = |error| match error {
        crate::BucketSnapshotLoadError::Store(error) => require_retirement_pin(error),
        other => panic!("unexpected legacy apply error: {other:?}"),
    };
    let node = node.as_u32();
    let before = (snapshot(pg), pg.conn.total_changes());
    for (epoch, index) in [
        (state.cluster_epoch, 2),
        (ClusterEpoch::new(state.cluster_epoch.get() + 1).unwrap(), 1),
    ] {
        let id = MetadataCommandId::new(
            epoch,
            subject.object_pg,
            MetadataCommandLogIndex::new(index).unwrap(),
        );
        let command = MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                subject.bucket.clone(),
                subject.key.clone(),
                s3_types::VersionId::from_u64(1),
            )),
        );
        require_retirement_pin(
            pg.try_insert_pending_metadata_command_slot_with_effect_fence(
                node,
                &command,
                Some(&subject.bucket),
                AdmittedRouteEffectFence::unbounded(epoch),
            )
            .unwrap_err(),
        );
        let bucket_command = MetadataCommandEnvelope::new(
            id,
            MetadataCommandPayload::PutBucketVersioning(PutBucketVersioningCommand::from_bucket(
                bucket.clone(),
                crate::BucketVersioningState::Enabled,
            )),
        );
        require_retirement_pin(
            pg.try_insert_bucket_control_pending_metadata_command_slot(
                node,
                &bucket_command,
                &subject.bucket,
            )
            .unwrap_err(),
        );
        assert_legacy(
            pg.apply_metadata_command_and_record(node, &command)
                .unwrap_err(),
        );
        assert_legacy(
            pg.mark_pending_metadata_command_publication_started(node, &command)
                .unwrap_err(),
        );
        require_retirement_pin(
            pg.record_metadata_command_abandoned(node, &command)
                .unwrap_err(),
        );
        let ordinary = ContextualCommand::decode_field(command, &[1, 0, 0], topology).unwrap();
        let encoded = ordinary.encode_command().unwrap();
        require_retirement_pin(
            pg.apply_complete_metadata_command_and_record(node, &encoded, topology)
                .unwrap_err()
                .into_store_error()
                .unwrap(),
        );
        match super::super::complete_pending::install(&mut ordinary.into_submission(), pg)
            .unwrap_err()
        {
            SubmissionError::Rejected(error) => require_retirement_pin(error),
            other => panic!("new installation must be definitively rejected: {other:?}"),
        }
        assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
    }
    let (bytes, checksum) = pg
        .conn
        .query_row(
            "SELECT command_bytes, command_checksum FROM metadata_command_log
         WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = 1",
            rusqlite::params![state.cluster_epoch.get() as i64, subject.object_pg.get()],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)? as u64)),
        )
        .unwrap();
    let exact = ContextualCommand::decode_command(&bytes, checksum, topology).unwrap();
    assert_eq!(
        pg.apply_complete_metadata_command_and_record(
            node,
            &exact.encode_command().unwrap(),
            topology
        )
        .unwrap(),
        state
    );
    assert_eq!((snapshot(pg), pg.conn.total_changes()), before);

    // Corruption can leave a tombstone past the pinned tip, but startup
    // recovery must not turn it into a valid newer prefix.
    let tail = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            state.cluster_epoch,
            subject.object_pg,
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            subject.bucket.clone(),
            subject.key.clone(),
            s3_types::VersionId::from_u64(1),
        )),
    );
    pg.test_insert_abandoned_metadata_command_log_entry(&tail)
        .unwrap();
    let damaged = (snapshot(pg), pg.conn.total_changes());
    require_retirement_pin(
        pg.validate_metadata_command_replay_state_preserving_pending_slot(
            node,
            state.cluster_epoch,
        )
        .unwrap_err(),
    );
    assert_eq!((snapshot(pg), pg.conn.total_changes()), damaged);
    assert_eq!(pg.conn.execute(
        "DELETE FROM metadata_command_log WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = 2",
        rusqlite::params![state.cluster_epoch.get() as i64, subject.object_pg.get()],
    ).unwrap(), 1);
}

fn assert_retirement_history_pinned(
    pg: &PgStore,
    node: NodeId,
    topology: &crate::PgTopology,
    state: crate::metadata_command::MetadataCommandReplicaState,
    subject: &StagingSubject,
) {
    use crate::metadata_command::{MetadataTransferCommand, ReserveObjectVersionCommand};
    let epoch = state.cluster_epoch;
    let target = ClusterEpoch::new(epoch.get() + 1).unwrap();
    let checkpoint = pg
        .complete_metadata_command_checkpoint(node.as_u32(), topology)
        .unwrap();
    let rebased = MetadataTransferCommand {
        command: MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                target,
                subject.object_pg,
                MetadataCommandLogIndex::new(1).unwrap(),
            ),
            MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                subject.bucket.clone(),
                subject.key.clone(),
                s3_types::VersionId::from_u64(1),
            )),
        ),
        pre_state_digest: state.state_digest,
        post_state_digest: state.state_digest,
    };
    let before = (snapshot(pg), pg.conn.total_changes());
    match pg
        .record_complete_metadata_command_checkpoint(node.as_u32(), topology)
        .unwrap_err()
    {
        crate::node_runtime::pg_store::CompleteMaintenanceError::Store(error) => {
            require_retirement_pin(error)
        }
        error => panic!("unexpected checkpoint error: {error:?}"),
    }
    for result in [
        pg.initialize_metadata_transfer_empty_state(node.as_u32(), target, state.state_digest),
        pg.initialize_metadata_transfer_matching_state(
            node.as_u32(),
            target,
            0,
            MetadataCommandLogHash::genesis(),
            state.state_digest,
        ),
        pg.install_metadata_transfer_checkpoint_base(node.as_u32(), target, &checkpoint, topology),
        pg.adopt_metadata_transfer_state_from_rebased_commands(
            node.as_u32(),
            target,
            &[rebased],
            state.state_digest,
        ),
    ] {
        require_retirement_pin(result.unwrap_err());
    }
    assert_eq!((snapshot(pg), pg.conn.total_changes()), before);

    // Simulate an already-recorded checkpoint at the successor prefix. A
    // NoCheckpoint result would not exercise the destructive compaction path.
    pg.conn.execute(
        "INSERT INTO metadata_command_checkpoints
         (cluster_epoch, pg_id, applied_log_index, applied_log_hash, state_digest, checkpoint_crc64, checkpoint_bytes)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        rusqlite::params![
            epoch.get() as i64,
            checkpoint.pg_id.get(),
            checkpoint.applied_log_index as i64,
            checkpoint.applied_log_hash.value() as i64,
            checkpoint.state_digest.value() as i64,
            checkpoint.checkpoint_crc64 as i64,
            crate::storage_rpc::encode_metadata_command_checkpoint_payload(&checkpoint).unwrap(),
        ],
    ).unwrap();
    let stats = pg.metadata_command_log_stats(epoch).unwrap();
    assert_eq!(stats.compactable_before, Some(2));
    assert_eq!(stats.retained_entries, 1);
    let before = (snapshot(pg), pg.conn.total_changes());
    require_retirement_pin(
        pg.compact_complete_metadata_command_log(topology)
            .unwrap_err(),
    );
    assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
}

#[test]
fn staging_peering_abandonment_restart_discovers_exact_source_and_successor() {
    for count in [0, 2] {
        let dir = test_util::tempdir();
        let node = NodeId::new(4);
        let pg_id = fixture(multipart_target()).subject.object_pg;
        let open = || PgStore::open(dir.path(), pg_id.get()).unwrap();
        let pg = open();
        let owner = part::initialize(&pg, count);
        let raw_source = part::command(&pg, &owner);
        let source = abandonment::source_context(&raw_source);
        let report = PendingMetadataCommandRecovery::new(node, observation(&source));
        let pending = report.pending();
        let destination = ClusterEpoch::new(source.id().cluster_epoch().get() + 1).unwrap();
        let cleanup = abandonment::cleanup(&pg, &owner, &raw_source);
        let cleanup = ContextualCommand::abandoned_part(
            crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource::capture_for_test(&raw_source)
                .unwrap().bind_cleanup(cleanup, &topology()).unwrap(),
            &topology(),
        ).unwrap().into_reissue(MetadataCommandId::new(
            destination, pg_id, MetadataCommandLogIndex::new(1).unwrap(),
        )).unwrap();
        let successor = observation(&cleanup);
        complete_application::anchor(&pg, source.id());
        let source_bytes = source.encode_command().unwrap();
        let installed_source = abandonment::source_context(&raw_source);
        complete_pending::install(&mut installed_source.into_submission(), &pg).unwrap();
        pg.test_record_complete_command_abandoned(node.as_u32(), &source_bytes)
            .unwrap();
        drop(pg);

        let inspect_until = |pg: &PgStore, report, deadline| {
            let before = (snapshot(pg), pg.conn.total_changes());
            let actual = pg.inspect_peering_abandonment_restart(
                node,
                &topology(),
                report,
                destination,
                deadline,
                AdmittedRouteEffectFence::unbounded(destination),
            );
            assert_eq!((snapshot(pg), pg.conn.total_changes()), before);
            assert!(pg.conn.is_autocommit());
            actual
        };
        let deadline = || Instant::now() + Duration::from_secs(60);
        let inspect = |pg: &PgStore| inspect_until(pg, report, deadline());
        let reopen = || {
            let pg = open();
            pg.recover_complete_command_state(PgStoreRecoveryContext::for_node(node), &topology())
                .unwrap();
            pg
        };
        let pg = reopen();
        assert_eq!(inspect(&pg).unwrap(), Recovery::OriginalSourcePending);

        // Fixture-only setup for the new primary prefix and source-bearing
        // slot. In production these must land together, never independently.
        pg.conn
            .execute("DELETE FROM metadata_command_pending_slot", [])
            .unwrap();
        assert_eq!(inspect(&pg).unwrap(), Recovery::NoPendingEvidence);
        let digest = pg.metadata_command_replica_state().unwrap().state_digest;
        pg.initialize_metadata_transfer_matching_state(
            node.as_u32(),
            destination,
            0,
            MetadataCommandLogHash::genesis(),
            digest,
        )
        .unwrap();
        let encoded = cleanup.encode_command().unwrap();
        let installed = ContextualCommand::decode_command(
            encoded.bytes(),
            encoded.checksum_crc64(),
            &topology(),
        )
        .unwrap();
        complete_pending::install(&mut installed.into_submission(), &pg).unwrap();
        drop(pg);

        let pg = reopen();
        let expected = |pg: &PgStore, phase| {
            let actual = inspect(pg).unwrap();
            let Recovery::Successor(successor_report) = actual else {
                panic!("expected {phase:?} successor, got {actual:?}");
            };
            let prefix = pg.metadata_command_replica_state().unwrap();
            assert_eq!(successor_report.pg(), pg_id);
            assert_eq!(successor_report.source(), report);
            assert_eq!(successor_report.successor(), successor);
            assert_eq!(successor_report.phase(), phase);
            assert_eq!(
                successor_report.prefix(),
                crate::control_plane::PgMetadataProof::from_carriers(
                    prefix.applied_log_index,
                    prefix.applied_log_hash,
                    prefix.state_digest,
                )
            );
            actual
        };
        reject_digest_drift(&pg, &inspect, expected(&pg, Phase::Installed));
        let source_links = usize::try_from(pending.log_index()).unwrap();
        assert!(source_links > 1);
        // Sizing already finished. Expire in the index validator, then
        // independently after it succeeded and custody rechecks the source.
        reject_expired_history(|| inspect(&pg), 1);
        reject_expired_history(|| inspect(&pg), source_links + 1);
        // At this point the destination prefix is empty. An entry failure
        // here exercises the historical source, not destination validation.
        let error = PgStore::test_with_prefix_validation_bounds(
            (0, 100_000, 16 * 1024 * 1024),
            || {},
            || inspect(&pg),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("entry budget exhausted"),
            "{error}"
        );
        let error = PgStore::test_with_prefix_validation_bounds(
            (4096, 100_000, 16 * 1024 * 1024),
            PgStore::test_expire_prefix_validation_deadline,
            || inspect(&pg),
        )
        .unwrap_err();
        assert!(
            matches!(
                error,
                CompletePendingInspectionError::Store(StoreError::OperationDeadlineExceeded { .. })
            ),
            "{error}"
        );
        let error = PgStore::test_with_prefix_validation_bounds(
            (4096, 100_000, encoded.bytes().len() - 1),
            || {},
            || inspect(&pg),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("byte budget exhausted"),
            "{error}"
        );
        assert!(matches!(
            inspect_until(&pg, report, Instant::now()),
            Err(CompletePendingInspectionError::Store(
                StoreError::OperationDeadlineExceeded { .. }
            ))
        ));
        // Failed reads do not poison or seed an observation for the next pass.
        expected(&pg, Phase::Installed);
        let mut sha = pending.command_sha256();
        sha[0] ^= 1;
        let crossed_report = PendingMetadataCommandRecovery::new(
            node,
            crate::control_plane::PendingMetadataCommandObservation::new(
                pending.cluster_epoch(),
                std::num::NonZeroU64::new(pending.log_index()).unwrap(),
                pending.command_checksum(),
                sha,
            ),
        );
        let before = (snapshot(&pg), pg.conn.total_changes());
        let error = inspect_until(&pg, crossed_report, deadline()).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("crossed retained Peering abandonment source"),
            "{error}"
        );
        assert_eq!((snapshot(&pg), pg.conn.total_changes()), before);
        pg.conn
            .execute(
                "UPDATE metadata_command_pending_slot SET publication_started = 1",
                [],
            )
            .unwrap();
        drop(pg);

        let pg = reopen();
        reject_digest_drift(&pg, &inspect, expected(&pg, Phase::PublicationStarted));
        pg.test_apply_complete_command_with_hook(&encoded, |_| Ok(()))
            .unwrap();
        drop(pg);

        let pg = reopen();
        reject_digest_drift(&pg, &inspect, expected(&pg, Phase::Applied));
        // The applied successor adds its own one-link disposition check
        // between index validation and terminal custody.
        reject_expired_history(|| inspect(&pg), source_links + 1);
        reject_expired_history(|| inspect(&pg), source_links + 2);
        pg.conn
            .execute(
                "UPDATE metadata_command_pending_slot SET publication_started = 0",
                [],
            )
            .unwrap();
        assert!(
            inspect(&pg).is_err(),
            "an applied successor without its marker cannot be reported"
        );
        pg.conn
            .execute("DELETE FROM metadata_command_pending_slot", [])
            .unwrap();
        assert_eq!(inspect(&pg).unwrap(), Recovery::NoPendingEvidence);
    }
}

#[test]
fn staging_peering_abandonment_replica_resets_and_applies_atomically_then_replays() {
    use crate::node_runtime::pg_store::command_log::{
        PeeringReplicaFixtureInputs, PeeringReplicaRestartProgress as Progress,
    };
    use crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource;

    for count in [0, 2] {
        let dir = test_util::tempdir();
        let replica_dir = test_util::tempdir();
        let primary = NodeId::new(4);
        let replica = NodeId::new(2);
        let topo = topology();
        let pg_id = fixture(multipart_target()).subject.object_pg;
        let pg = PgStore::open(dir.path(), pg_id.get()).unwrap();
        let owner = part::initialize(&pg, count);
        let raw = part::command(&pg, &owner);
        let source = abandonment::source_context(&raw);
        let report = PendingMetadataCommandRecovery::new(primary, observation(&source));
        let old_epoch = source.id().cluster_epoch();
        let destination = ClusterEpoch::new(old_epoch.get() + 1).unwrap();
        let fence = AdmittedRouteEffectFence::unbounded(destination);
        complete_application::anchor(&pg, source.id());
        let replica_db = replica_dir.path().join("metadata.db");
        pg.conn
            .execute("VACUUM INTO ?1", [replica_db.to_str().unwrap()])
            .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&replica_db, std::fs::Permissions::from_mode(0o600)).unwrap();
        let reopen = || PgStore::open(replica_dir.path(), pg_id.get()).unwrap();
        let peer = reopen();

        install(&pg, &source);
        let source_bytes = source.encode_command().unwrap();
        pg.test_record_complete_command_abandoned(primary.as_u32(), &source_bytes)
            .unwrap();
        let old = pg.metadata_command_replica_state().unwrap();
        let tip = crate::control_plane::PgMetadataProof::from_carriers(
            old.applied_log_index,
            old.applied_log_hash,
            old.state_digest,
        );
        pg.test_install_peering_abandonment_primary(&topo, &source, report, tip, deadline(), fence)
            .unwrap();
        let slot = pg
            .conn
            .query_row(
                "SELECT command_bytes, command_checksum FROM metadata_command_pending_slot",
                [],
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)? as u64)),
            )
            .unwrap();
        let command = ContextualCommand::decode_command(&slot.0, slot.1, &topo).unwrap();
        let input = || PeeringReplicaFixtureInputs {
            node: replica,
            topology: &topo,
            source: &source,
            successor: &command,
            report,
            tip,
            deadline: deadline(),
            fence,
        };
        let inspect = |pg: &PgStore, input: PeeringReplicaFixtureInputs<'_>| {
            let state = snapshot(pg);
            let changes = pg.conn.total_changes();
            let allocation = pg.allocation_lifetime.active_identity();
            let result = pg.test_inspect_peering_replica_progress(input);
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(pg.allocation_lifetime.active_identity(), allocation);
            assert_eq!(snapshot(pg), state);
            assert!(pg.conn.is_autocommit());
            assert!(!pg
                .conn
                .pragma_query_value(None, "query_only", |row| row.get::<_, bool>(0))
                .unwrap());
            result
        };
        let reject = |pg: &PgStore, input: PeeringReplicaFixtureInputs<'_>| {
            assert!(inspect(pg, input).is_err());
            let state = snapshot(pg);
            let changes = pg.conn.total_changes();
            let allocation = pg.allocation_lifetime.active_identity();
            let error = pg
                .test_apply_peering_abandonment_replica(input, |_| {
                    panic!("rejected replica reached a mutation boundary")
                })
                .unwrap_err();
            assert_eq!(pg.conn.total_changes(), changes);
            assert_eq!(pg.allocation_lifetime.active_identity(), allocation);
            assert_eq!(snapshot(pg), state);
            assert!(pg.conn.is_autocommit());
            error
        };
        reject(&peer, input()); // No historical tombstone, even though placement matches.
        peer.test_record_complete_command_abandoned(replica.as_u32(), &source_bytes)
            .unwrap();
        assert_eq!(peer.metadata_command_replica_state().unwrap(), old);
        assert_eq!(
            inspect(&peer, input()).unwrap(),
            Progress::HistoricalTip(old)
        );
        reject(
            &peer,
            PeeringReplicaFixtureInputs {
                node: primary,
                ..input()
            },
        );
        reject(
            &peer,
            PeeringReplicaFixtureInputs {
                tip: crate::control_plane::PgMetadataProof::from_carriers(
                    old.applied_log_index,
                    MetadataCommandLogHash::genesis(),
                    old.state_digest,
                ),
                ..input()
            },
        );
        let unrelated = super::complete_node_startup::next(&peer, old_epoch);
        install(&peer, &unrelated);
        assert!(matches!(
            reject(&peer, input()),
            StoreError::MetadataCommandLogConflict { .. }
        ));
        peer.conn
            .execute("DELETE FROM metadata_command_pending_slot", [])
            .unwrap();
        peer.conn
            .execute_batch(
                "PRAGMA foreign_keys = OFF;
             INSERT INTO metadata_command_pending_route_dependencies
                 (singleton, command_checksum, dependency_count, encoded_dependencies,
                  dependency_checksum, command_sha256)
                 VALUES (0, 0, 0, X'', 0, zeroblob(32));
             PRAGMA foreign_keys = ON;",
            )
            .unwrap();
        assert!(matches!(
            reject(&peer, input()),
            StoreError::MetadataCommandLogConflict { .. }
        ));
        peer.conn
            .execute(
                "DELETE FROM metadata_command_pending_route_dependencies",
                [],
            )
            .unwrap();
        if count > 0 {
            // A canonical source-bearing cleanup can omit the manifest at
            // decoding time; only the local staged owner rejects it.
            let MetadataCommandPayload::AbortStreamUpload(mut abort) =
                abandonment::cleanup(&peer, &owner, &raw).payload().clone()
            else {
                unreachable!()
            };
            abort.staged_segments.clear();
            let shortened = MetadataCommandEnvelope::new(
                command.id(),
                MetadataCommandPayload::AbortStreamUpload(abort),
            );
            let context = ContextualCommand::abandoned_part(
                PartFinalizationSource::capture_for_test(&raw)
                    .unwrap()
                    .bind_cleanup(shortened, &topo)
                    .unwrap(),
                &topo,
            )
            .unwrap();
            reject(
                &peer,
                PeeringReplicaFixtureInputs {
                    successor: &context,
                    ..input()
                },
            );
        }

        let before = snapshot(&peer);
        let injected = |diagnostic: &str| StoreError::Io {
            context: "test Peering abandonment replica apply",
            source: std::io::Error::other(diagnostic),
        };
        for stage in ["after-reset", "before-commit"] {
            let error = peer
                .test_apply_peering_abandonment_replica(input(), |current| {
                    if current == stage {
                        Err(injected(stage))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();
            assert!(
                matches!(&error, StoreError::Io { source, .. } if source.to_string() == stage),
                "{error:?}"
            );
            assert_eq!(snapshot(&peer), before);
            assert!(peer.conn.is_autocommit());
            assert_eq!(peer.allocation_lifetime.active_identity(), None);
        }
        // The replica crosses the reset, then the second historical pass
        // must stop at its first link rather than noticing expiry only after
        // walking the chain and applying the cleanup.
        let reset = std::rc::Rc::new(std::cell::Cell::new(false));
        let links = std::rc::Rc::new(std::cell::Cell::new(0));
        let armed = reset.clone();
        let seen = links.clone();
        let expired = PgStore::test_before_historical_validation_link(
            move || {
                if armed.get() {
                    seen.set(seen.get() + 1);
                    PgStore::test_expire_prefix_validation_deadline();
                }
            },
            || {
                peer.test_apply_peering_abandonment_replica(input(), |stage| {
                    if stage == "after-reset" {
                        reset.set(true);
                    }
                    Ok(())
                })
            },
        )
        .unwrap_err();
        assert!(
            matches!(expired, StoreError::OperationDeadlineExceeded { .. }),
            "{expired:?}"
        );
        assert_eq!(links.get(), 1);
        assert_eq!(snapshot(&peer), before);
        let lost = peer
            .test_apply_peering_abandonment_replica(input(), |stage| {
                if stage == "after-commit" {
                    Err(injected("lost reply"))
                } else {
                    Ok(())
                }
            })
            .unwrap_err();
        assert!(
            matches!(&lost, StoreError::Io { source, .. } if source.to_string() == "lost reply"),
            "{lost:?}"
        );
        let committed = snapshot(&peer);
        let destination_prefix = peer.metadata_command_replica_state().unwrap();
        assert_eq!(destination_prefix.cluster_epoch, destination);
        assert_eq!(destination_prefix.applied_log_index, 1);
        assert_ne!(destination_prefix.state_digest, old.state_digest);
        drop(peer);

        let peer = reopen();
        peer.recover_complete_command_state(PgStoreRecoveryContext::for_node(replica), &topo)
            .unwrap();
        assert_eq!(
            inspect(&peer, input()).unwrap(),
            Progress::Applied(destination_prefix)
        );
        let allocation = peer.allocation_lifetime.active_identity();
        let changes = peer.conn.total_changes();
        let state = peer
            .test_apply_peering_abandonment_replica(input(), |_| {
                panic!("exact replay must not apply again")
            })
            .unwrap();
        assert_eq!(state, destination_prefix);
        assert_eq!(snapshot(&peer), committed);
        assert_eq!(peer.conn.total_changes(), changes);
        assert_eq!(peer.allocation_lifetime.active_identity(), allocation);

        // Old-tip digest must match the committed bridge, not merely the
        // successor checksum and hash at the destination.
        reject(
            &peer,
            PeeringReplicaFixtureInputs {
                tip: crate::control_plane::PgMetadataProof::from_carriers(
                    old.applied_log_index,
                    old.applied_log_hash,
                    destination_prefix.state_digest,
                ),
                ..input()
            },
        );
        // Read-only discovery may not report progress if its own teardown
        // is uncertain, even though the replica evidence was exact.
        peer.fail_next_snapshot_rollback.set(true);
        let changes = peer.conn.total_changes();
        let error = peer
            .test_inspect_peering_replica_progress(input())
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("injected read-snapshot rollback failure"));
        assert_eq!(peer.conn.total_changes(), changes);
        assert!(matches!(
            peer.require_usable_connection(),
            Err(StoreError::Db {
                context: "access retired PG metadata connection",
                ..
            })
        ));
    }
}

#[test]
fn peering_replica_progress_serves_exact_evidence_with_write_selector_off() {
    use crate::control_plane::{PgMetadataProof, RuntimeMapFreshnessProof};
    use crate::node_runtime::pg_store::command_log::PeeringReplicaFixtureInputs;
    use crate::storage_rpc::{
        complete_peering_abandonment_restart as restart, complete_peering_replica_delivery as wire,
        complete_settled_prefix, StorageRpcErrorCode as Code, StorageRpcOperationDeadline,
    };

    for tls in [false, true] {
        let dir = test_util::tempdir();
        let replica_dir = test_util::tempdir();
        let node = NodeId::new(4);
        let replica = NodeId::new(2);
        let topology = topology();
        let pg = fixture(multipart_target()).subject.object_pg;
        let original = PgStore::open(dir.path(), pg.get()).unwrap();
        let owner = part::initialize(&original, 2);
        let raw = part::command(&original, &owner);
        let source = abandonment::source_context(&raw);
        let source_bytes = source.encode_command().unwrap();
        let report = PendingMetadataCommandRecovery::new(node, observation(&source));
        let old_epoch = source.id().cluster_epoch();
        let destination = ClusterEpoch::new(old_epoch.get() + 1).unwrap();
        let successor = ContextualCommand::abandoned_part(
            crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource::capture_for_test(&raw)
                .unwrap().bind_cleanup(abandonment::cleanup(&original, &owner, &raw), &topology).unwrap(),
            &topology,
        ).unwrap().into_reissue(MetadataCommandId::new(
            destination, pg, MetadataCommandLogIndex::new(1).unwrap(),
        )).unwrap();
        let encoded = successor.encode_command().unwrap();
        complete_application::anchor(&original, source.id());
        let mut config = capture::config(&owner);
        let mut historical = config.pg_routes[pg.get() as usize].clone();
        historical.cluster_epoch = old_epoch;
        config.historical_pg_routes = vec![historical];
        config.cluster_epoch = destination;
        config.route_map_validity = crate::RouteMapValidity::Until(
            crate::RouteMapValidUntilMs::new(crate::clock::current_time_millis() + 120_000)
                .unwrap(),
        );
        config.pending_metadata_command_recoveries = vec![(pg, report)];
        for route in &mut config.pg_routes {
            route.cluster_epoch = destination;
            if route.pg_id == pg.get() {
                route.state = PgState::Peering;
            }
        }
        let (mut server, client) = if tls {
            let mut config = application_sender::replica_config_from_pg(
                &original,
                &config,
                &replica_dir,
                replica,
            );
            config.socket_path = "tcp://localhost:443".into();
            super::tls::tls_server_at(config, true, destination)
        } else {
            application_sender::replica_from_pg(false, &original, &config, &replica_dir, replica)
        };
        server.test_disable_complete_log_operations();
        assert_eq!(server.advance_control_plane_node_incarnation().unwrap(), 1);
        let storage = server.test_storage_node();
        let old_prefix = {
            let store = storage.get_pg(pg.get()).unwrap();
            store
                .test_record_complete_command_abandoned(replica.as_u32(), &source_bytes)
                .unwrap();
            store.metadata_command_replica_state().unwrap()
        };
        install(&original, &source);
        original
            .test_record_complete_command_abandoned(node.as_u32(), &source_bytes)
            .unwrap();
        let observed = crate::node::SharedStorageNode::pg_heartbeat_observation_from_pg(
            &original,
            node,
            pg,
            PgState::Peering,
        )
        .unwrap();
        let route = complete_settled_prefix::Request {
            node,
            pg,
            epoch: destination,
            deadline: StorageRpcOperationDeadline::from_instant(deadline()),
            topology: complete_settled_prefix::topology_digest(&topology),
        };
        let mut authority =
            crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
                restart::Request::new(route, report).unwrap(),
                "/primary.sock",
                observed,
                &topology,
                None,
            );
        authority.test_set_peering_member_endpoint(
            replica,
            &client.test_execution_endpoint().advertised_endpoint(),
        );
        let now = crate::clock::current_time_millis();
        let single = authority
            .runtime_map_for_storage_node_refresh(now, replica, destination)
            .unwrap();
        let map = authority
            .runtime_map_for_storage_node_refresh_with_freshness_proof(
                now,
                replica,
                destination,
                RuntimeMapFreshnessProof::ReadIndex {
                    authority_incarnation: authority.authority_incarnation(),
                    read_index: crate::control_plane_command::ControlPlaneLogId::new(2, 3).unwrap(),
                    issued_at_ms: now,
                },
            )
            .unwrap();
        let members = map
            .pg_routes()
            .iter()
            .find(|route| route.pg_id() == pg)
            .unwrap()
            .acting_set();
        let cohort =
            crate::control_plane::peering_primary_cohort_sha256(members.iter().map(|member| {
                let node = map
                    .nodes()
                    .iter()
                    .find(|node| node.node_id() == *member)
                    .unwrap();
                (*member, node.node_incarnation(), node.endpoint())
            }));
        let request = wire::Request {
            route: complete_settled_prefix::Request {
                node: replica,
                ..route
            },
            authority: authority.authority_incarnation(),
            cohort,
            source: report,
            old_prefix,
            successor_checksum: encoded.checksum_crc64(),
            successor_sha256: encoded.command_sha256(),
            successor: encoded.bytes(),
        };
        let client_for = |incarnation| {
            super::super::complete_log_rpc::peering_replica_client(
                &client,
                replica,
                destination,
                node.as_u32(),
                incarnation,
            )
        };
        let probe = request.prepare_probe().unwrap();
        let primary = client_for(1);
        let send = |client: &crate::node_runtime::clients::UnixStorageNodeClient, bytes: &[u8]| {
            std::thread::scope(|scope| {
                let accept = scope.spawn(|| server.accept_one());
                let response = client
                    .test_peering_replica_progress_request_until(bytes.to_vec(), deadline())
                    .unwrap();
                accept.join().unwrap().unwrap();
                response
            })
        };
        let state = || {
            let store = storage.get_pg(pg.get()).unwrap();
            (snapshot(&store), store.conn.total_changes())
        };
        let before = state();
        assert_eq!(
            send(&primary, probe.bytes()).unwrap_err().code,
            Code::StaleShardLocation
        );
        server.test_install_peering_selection_map(&single).unwrap();
        assert_eq!(
            send(&primary, probe.bytes()).unwrap_err().code,
            Code::StaleShardLocation
        );
        server.test_install_peering_selection_map(&map).unwrap();
        for sender in [client_for(0), client_for(2)] {
            assert_eq!(
                send(&sender, probe.bytes()).unwrap_err().code,
                Code::StaleShardLocation
            );
        }
        let mut crossed_cohort = cohort;
        crossed_cohort[0] ^= 1;
        let crossed = wire::Request {
            cohort: crossed_cohort,
            ..request
        }
        .prepare_probe()
        .unwrap();
        assert_eq!(
            send(&primary, crossed.bytes()).unwrap_err().code,
            Code::StaleShardLocation
        );
        assert_eq!(
            probe
                .decode_progress(&send(&primary, probe.bytes()).unwrap())
                .unwrap(),
            wire::Progress::HistoricalTip
        );
        std::thread::scope(|scope| {
            let accept = scope.spawn(|| server.accept_one());
            let reply = primary
                .test_peering_replica_delivery_request_until(
                    request.prepare().unwrap().bytes().to_vec(),
                    deadline(),
                )
                .unwrap();
            accept.join().unwrap().unwrap();
            assert_eq!(reply.unwrap_err().code, Code::UnsupportedOperation);
        });
        assert_eq!(state(), before);
        let applied = storage
            .get_pg(pg.get())
            .unwrap()
            .test_apply_peering_abandonment_replica(
                PeeringReplicaFixtureInputs {
                    node: replica,
                    topology: &topology,
                    source: &source,
                    successor: &successor,
                    report,
                    tip: PgMetadataProof::from_carriers(
                        old_prefix.applied_log_index,
                        old_prefix.applied_log_hash,
                        old_prefix.state_digest,
                    ),
                    deadline: deadline(),
                    fence: AdmittedRouteEffectFence::unbounded(destination),
                },
                |_| Ok(()),
            )
            .unwrap();
        assert_eq!(applied.cluster_epoch, destination);
        assert_eq!(applied.applied_log_index, 1);
        let before = state();
        assert_eq!(
            probe
                .decode_progress(&send(&primary, probe.bytes()).unwrap())
                .unwrap(),
            wire::Progress::Applied(applied)
        );
        assert_eq!(state(), before);
    }
}

#[test]
fn staging_peering_abandonment_restart_reports_exact_primary_slot_over_unix_and_tls() {
    use crate::control_plane_raft_host::{ControlPlaneRaftAuthorityHost, PeeringRestartOutcome};
    use crate::storage_rpc::{
        complete_peering_abandonment_restart as wire, complete_settled_prefix,
        StorageRpcErrorCode as Code, StorageRpcOperationDeadline,
    };
    use std::sync::atomic::Ordering;

    fn spawned_cohort_pass(
        host: &ControlPlaneRaftAuthorityHost,
        pg: PgId,
    ) -> Result<PeeringRestartOutcome, crate::control_plane::ControlPlaneError> {
        let (completed, observation) = std::sync::mpsc::channel();
        let worker = host
            .test_spawn_peering_applied_cohort_worker(completed)
            .unwrap()
            .unwrap();
        let [(visited, result)] = observation
            .recv_timeout(Duration::from_secs(3))
            .expect("spawned cohort worker did not complete its attempt")
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(visited, pg);
        drop(worker);
        result
    }

    for (tls, resume_writes) in [(false, false), (false, true), (true, false)] {
        let dir = test_util::tempdir();
        let copy_dir = test_util::tempdir();
        let node = NodeId::new(4);
        let pg_id = fixture(multipart_target()).subject.object_pg;
        let original = PgStore::open(dir.path(), pg_id.get()).unwrap();
        let owner = part::initialize(&original, 2);
        let raw = part::command(&original, &owner);
        let source = abandonment::source_context(&raw);
        let report = PendingMetadataCommandRecovery::new(node, observation(&source));
        let old_epoch = source.id().cluster_epoch();
        let destination = ClusterEpoch::new(old_epoch.get() + 1).unwrap();
        let proposed = abandonment::cleanup(&original, &owner, &raw);
        let cleanup = ContextualCommand::abandoned_part(
            crate::node_runtime::pg_store::payload_staging::abandonment::source::PartFinalizationSource::capture_for_test(&raw)
                .unwrap().bind_cleanup(proposed, &topology()).unwrap(),
            &topology(),
        ).unwrap().into_reissue(MetadataCommandId::new(
            destination, pg_id, MetadataCommandLogIndex::new(1).unwrap(),
        )).unwrap();
        complete_application::anchor(&original, source.id());

        let mut config = capture::config(&owner);
        config.cluster_epoch = destination;
        config.route_map_validity = crate::RouteMapValidity::Until(
            crate::RouteMapValidUntilMs::new(crate::clock::current_time_millis() + 120_000)
                .unwrap(),
        );
        let mut historical = config.pg_routes[pg_id.get() as usize].clone();
        historical.cluster_epoch = old_epoch;
        config.historical_pg_routes = vec![historical];
        for route in &mut config.pg_routes {
            route.cluster_epoch = destination;
            if route.pg_id == pg_id.get() {
                route.state = PgState::Peering;
            }
        }
        config.pending_metadata_command_recoveries = vec![(pg_id, report)];
        let (server, client) =
            application_sender::replica_from_pg(tls, &original, &config, &copy_dir, node);
        let server = Arc::new(server);
        let storage = server.test_storage_node();
        let _worker = application_sender::RunningReplica::start(Arc::clone(&server), tls);
        let cutoff = deadline();
        let route = complete_settled_prefix::Request {
            node,
            pg: pg_id,
            epoch: destination,
            deadline: StorageRpcOperationDeadline::from_instant(cutoff),
            topology: complete_settled_prefix::topology_digest(&topology()),
        };
        let request = wire::Request::new(route, report).unwrap();
        if !resume_writes {
            let dir = test_util::tempdir();
            let (mut ordinary, client) = if tls {
                let mut config =
                    application_sender::replica_config_from_pg(&original, &config, &dir, node);
                config.socket_path = "tcp://localhost:443".into();
                super::tls::tls_server_at(config, true, destination)
            } else {
                application_sender::replica_from_pg(false, &original, &config, &dir, node)
            };
            ordinary.test_disable_complete_log_operations();
            assert_eq!(
                ordinary.advance_control_plane_node_incarnation().unwrap(),
                1
            );
            let ordinary = Arc::new(ordinary);
            let _worker =
                application_sender::RunningReplica::start_concurrent(Arc::clone(&ordinary), tls);
            let ordinary_store = ordinary.test_storage_node();
            let observed = {
                let pg = ordinary_store.get_pg(pg_id.get()).unwrap();
                install(&pg, &source);
                pg.test_record_complete_command_abandoned(
                    node.as_u32(),
                    &source.encode_command().unwrap(),
                )
                .unwrap();
                crate::node::SharedStorageNode::pg_heartbeat_observation_from_pg(
                    &pg,
                    node,
                    pg_id,
                    PgState::Peering,
                )
                .unwrap()
            };
            let inspect = || {
                client
                    .test_peering_restart_request_until(request.encode(), deadline())
                    .unwrap()
            };
            assert_eq!(
                inspect().unwrap_err().code,
                Code::StaleShardLocation,
                "a raw config cannot admit an ordinary restart read"
            );
            let authority =
                crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
                    request,
                    &client.test_execution_endpoint().advertised_endpoint(),
                    observed,
                    &topology(),
                    None,
                );
            let map = authority
                .runtime_map_for_storage_node_refresh(
                    crate::clock::current_time_millis(),
                    node,
                    destination,
                )
                .unwrap();
            let installed = ordinary.test_install_peering_selection_map(&map).unwrap();
            let capture = || {
                let pg = ordinary_store.get_pg(pg_id.get()).unwrap();
                (snapshot(&pg), pg.conn.total_changes())
            };
            let before = capture();
            let response = inspect().expect("full-map restart inspection must succeed");
            assert_eq!(
                wire::decode_response(&response, request).unwrap(),
                wire::Observation::OriginalSourcePending,
            );
            assert_eq!(capture(), before);
            // Use the provisioned authority reader, not the frontend
            // credential above. A startup directory can predate this epoch.
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let reader = crate::node_runtime::PeeringReceiptRemovalReader::new(
                super::super::complete_log_rpc::peering_receipt_reader_capability(destination),
                old_epoch,
                [(node, client.test_execution_endpoint().clone())],
                topology(),
            )
            .unwrap();
            let seed = |snapshot, filename| {
                let artifact = dir.path().join(filename);
                let raft = Arc::new(
                    runtime
                        .block_on(crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
                            snapshot, &artifact,
                        ))
                        .unwrap(),
                );
                // The first election writes a term-establishing blank
                // entry. Don't count startup as an observation-side write.
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while !raft.status().await.unwrap().linearized_authority_serving() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .expect("fixture authority did not establish its first serving term");
                });
                let host =
                    crate::control_plane_raft_host::ControlPlaneRaftAuthorityHost::new_for_test(
                        runtime.handle().clone(),
                        Arc::clone(&raft),
                        true,
                    )
                    .unwrap()
                    .test_with_peering_receipt_reader(reader.clone());
                (raft, host, artifact)
            };
            let (raft, host, artifact) = seed(authority, "restart-authority.state");
            let log = || runtime.block_on(raft.status()).unwrap().last_log_id();
            let before_log = log();
            let before_artifact = std::fs::read(&artifact).ok();
            let mut cursor =
                crate::control_plane_raft_host::PeeringRestartAuthorityCursor::default();
            assert!(host
                .test_observe_peering_restart_authority_pass(&mut cursor, deadline(), || false)
                .unwrap()
                .is_empty());
            let [(visited, result)] = host
                .test_observe_peering_restart_authority_pass(&mut cursor, deadline(), || true)
                .unwrap()
                .try_into()
                .unwrap();
            assert_eq!(visited, pg_id);
            assert!(matches!(
                result,
                Ok(crate::control_plane_raft_host::PeeringRestartObservation::OriginalSourcePending)
            ));
            let (completed, observation) = std::sync::mpsc::channel();
            let worker = host
                .test_spawn_peering_retirement_worker(completed)
                .unwrap()
                .unwrap();
            let [(visited, result)] = observation
                .recv_timeout(Duration::from_secs(3))
                .expect("spawned restart worker did not finish its pass")
                .unwrap()
                .try_into()
                .unwrap();
            assert_eq!(visited, pg_id);
            assert!(
                matches!(result, Ok(PeeringRestartOutcome::OriginalSourcePending)),
                "spawned restart worker did not qualify the original source: {result:?}"
            );
            drop(worker);
            assert_eq!(log(), before_log);
            assert_eq!(std::fs::read(&artifact).ok(), before_artifact);
            assert_eq!(capture(), before);
            ordinary
                .install_control_plane_runtime_config(installed)
                .unwrap();
            assert_eq!(
                inspect().unwrap_err().code,
                Code::StaleShardLocation,
                "replacing the full map with a raw config invalidates its projection"
            );
            assert_eq!(capture(), before);

            let heartbeat_error = |incarnation, operation| {
                let before = capture();
                let error = ordinary
                    .test_peering_restart_heartbeat(incarnation, 1_000)
                    .unwrap_err();
                let crate::storage_node_server::StorageNodeServerError::Store(failure) = error
                else {
                    panic!("expected a rejected heartbeat, got {error:?}");
                };
                assert!(
                    matches!(
                        failure.retained_store_error(),
                        Some(StoreError::RouteCapabilitySubjectMismatch { operation: actual })
                            if *actual == operation
                    ),
                    "{failure:?}"
                );
                assert_eq!(capture(), before);
            };
            const MAP_PROCESS_MISMATCH: &str =
                "project Peering restart heartbeat without matching installed map and process";
            heartbeat_error(1, MAP_PROCESS_MISMATCH);
            ordinary.test_install_peering_selection_map(&map).unwrap();
            heartbeat_error(2, MAP_PROCESS_MISMATCH);

            // Install a successor as fixture setup, not through the worker.
            // Its fresh heartbeat keeps reporting the exact old finalizer
            // while authenticating the new prefix.
            {
                let pg = ordinary_store.get_pg(pg_id.get()).unwrap();
                assert_eq!(
                    pg.conn
                        .execute("DELETE FROM metadata_command_pending_slot", [])
                        .unwrap(),
                    1,
                );
            }
            const MISSING_SLOT: &str =
                "project Peering restart heartbeat with missing nominated slot";
            heartbeat_error(1, MISSING_SLOT);
            {
                let pg = ordinary_store.get_pg(pg_id.get()).unwrap();
                let digest = pg.metadata_command_replica_state().unwrap().state_digest;
                pg.initialize_metadata_transfer_matching_state(
                    node.as_u32(),
                    destination,
                    0,
                    MetadataCommandLogHash::genesis(),
                    digest,
                )
                .unwrap();
            }
            heartbeat_error(1, MISSING_SLOT);
            install(&ordinary_store.get_pg(pg_id.get()).unwrap(), &cleanup);
            // Project the heartbeat from the same durable fixture without
            // enabling the complete-log selector for the serving receiver.
            let full_heartbeat = ordinary.test_peering_restart_heartbeat(1, 1_000).unwrap();
            let heartbeat = full_heartbeat
                .pg_observations
                .iter()
                .copied()
                .find(|observation| observation.pg_id == pg_id)
                .unwrap();
            assert_eq!(heartbeat.pending_metadata_command, Some(report.pending()));
            let mut authority =
                crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
                    request,
                    &client.test_execution_endpoint().advertised_endpoint(),
                    heartbeat,
                    &topology(),
                    None,
                );
            authority.test_retain_earlier_peering_fixture_routes(
                &full_heartbeat.cluster_map_history_route_references,
            );
            let map = authority
                .runtime_map_for_storage_node_refresh(
                    crate::clock::current_time_millis(),
                    node,
                    destination,
                )
                .unwrap();
            ordinary.test_install_peering_selection_map(&map).unwrap();

            // Pause after the old map has produced a fully projected
            // heartbeat but before the final runtime-map recheck. Replace a
            // peer endpoint without changing the epoch or historical report.
            let mut replacement = authority.clone();
            replacement.test_set_peering_member_endpoint(NodeId::new(2), "/replacement-peer.sock");
            let replacement = replacement
                .runtime_map_for_storage_node_refresh(
                    crate::clock::current_time_millis(),
                    node,
                    destination,
                )
                .unwrap();
            #[derive(Default)]
            struct RecordingSink(Vec<crate::control_plane::NodeHeartbeat>);
            impl crate::control_plane::ControlPlaneHeartbeatSink for RecordingSink {
                fn submit_node_heartbeat(
                    &mut self,
                    heartbeat: crate::control_plane::NodeHeartbeat,
                    _: u64,
                ) -> Result<
                    crate::control_plane::HeartbeatLease,
                    crate::control_plane::ControlPlaneError,
                > {
                    self.0.push(heartbeat);
                    Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
                }
            }
            let before_race = capture();
            let mut sink = RecordingSink::default();
            let error = std::thread::scope(|scope| {
                let (projected, projected_at) = std::sync::mpsc::channel();
                let (resume, resume_scan) = std::sync::mpsc::channel::<()>();
                let server = &ordinary;
                let sink = &mut sink;
                let submission = scope.spawn(move || {
                    server.test_submit_peering_restart_heartbeat(sink, |heartbeat| {
                        let pg_heartbeat = heartbeat
                            .pg_observations
                            .iter()
                            .find(|observation| observation.pg_id == pg_id)
                            .unwrap();
                        projected
                            .send((
                                pg_heartbeat.pending_metadata_command,
                                pg_heartbeat.metadata_proof,
                            ))
                            .unwrap();
                        resume_scan
                            .recv()
                            .expect_err("release by dropping the scan sender");
                    })
                });
                assert_eq!(
                    projected_at
                        .recv_timeout(Duration::from_secs(3))
                        .expect("heartbeat did not reach the post-projection gate"),
                    (Some(report.pending()), heartbeat.metadata_proof),
                );
                let (published, map_publication) = std::sync::mpsc::channel();
                let replacement = &replacement;
                scope.spawn(move || {
                    let result = server.test_install_peering_selection_map(replacement);
                    let _ = published.send(result);
                });
                map_publication
                    .recv_timeout(Duration::from_secs(3))
                    .expect("map publication waited for the paused heartbeat")
                    .unwrap();
                drop(resume);
                submission.join().unwrap().unwrap_err()
            });
            let crate::storage_node_server::StorageNodeServerError::Store(failure) = error else {
                panic!("expected post-scan map rejection, got {error:?}");
            };
            assert!(
                matches!(
                    failure.retained_store_error(),
                    Some(StoreError::RouteCapabilitySubjectMismatch {
                        operation:
                            "project Peering restart heartbeat across runtime-map replacement",
                    })
                ),
                "{failure:?}"
            );
            assert!(
                sink.0.is_empty(),
                "the stale report reached the authority sink"
            );
            assert_eq!(capture(), before_race);
            ordinary.test_install_peering_selection_map(&map).unwrap();
            let (other_raft, other_host, _) =
                seed(authority.clone(), "other-successor-authority.state");
            let (raft, host, artifact) = seed(authority, "successor-authority.state");
            let status = || runtime.block_on(raft.status()).unwrap();
            let log = status().last_log_id();
            let checkpoint = std::fs::read(artifact.as_path()).ok();
            let before = capture();
            let pick = || {
                let mut cursor =
                    crate::control_plane_raft_host::PeeringRestartAuthorityCursor::default();
                let [(visited, result)] = host
                    .test_observe_peering_restart_authority_pass(&mut cursor, deadline(), || true)
                    .unwrap()
                    .try_into()
                    .unwrap();
                assert_eq!(visited, pg_id);
                let crate::control_plane_raft_host::PeeringRestartObservation::Successor(selected) =
                    result.unwrap()
                else {
                    panic!("expected a selected successor");
                };
                selected
            };
            let selected = pick();
            let (term, _) = selected.test_view();
            assert_eq!(Some(term), status().current_term());
            assert_eq!(
                Some(term),
                runtime
                    .block_on(other_raft.status())
                    .unwrap()
                    .current_term()
            );
            assert!(matches!(
                other_host.test_revalidate_peering_successor_handoff(&selected),
                Err(crate::control_plane::ControlPlaneError::AuthorityNotServing),
            ));
            let prepared = host.prepare_peering_successor_handoff(selected).unwrap();
            prepared
                .test_selection()
                .require_report(
                    crate::node_runtime::PeeringAbandonmentSuccessorReport::installed_for_test(
                        pg_id,
                        report,
                        self::observation(&cleanup),
                        heartbeat.metadata_proof,
                    ),
                    crate::clock::current_time_millis(),
                )
                .unwrap();
            let original_deadline = prepared.test_selection().deadline();
            let encoded = prepared.into_payload().unwrap();
            let (bytes, payload_deadline) = encoded.test_view();
            use crate::storage_rpc::complete_peering_successor_handoff as handoff;
            let request = handoff::Request::decode(bytes).unwrap();
            assert_eq!(payload_deadline, original_deadline);
            assert_eq!(request.term.get(), term);
            assert_eq!(request.process.get(), 1);
            assert_eq!(request.restart.route().pg, pg_id);
            assert_eq!(request.restart.route().node, node);
            assert_eq!(request.restart.source(), report);
            assert_eq!(request.successor, self::observation(&cleanup));
            assert_eq!(request.prefix, heartbeat.metadata_proof);
            assert_eq!(request.phase, Phase::Installed);
            let spawned_pass = || {
                let (completed, observation) = std::sync::mpsc::channel();
                let worker = host
                    .test_spawn_peering_retirement_worker(completed)
                    .unwrap()
                    .unwrap();
                let [(visited, result)] = observation
                    .recv_timeout(Duration::from_secs(3))
                    .expect("spawned restart worker did not finish the handoff")
                    .unwrap()
                    .try_into()
                    .unwrap();
                assert_eq!(visited, pg_id);
                drop(worker);
                result
            };
            let (inspected, handoff_replies) = std::sync::mpsc::channel();
            let (unexpected, unexpected_cohort) = std::sync::mpsc::channel();
            let corrupt_confirmation = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let corrupt_reply = Arc::clone(&corrupt_confirmation);
            ordinary.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringAppliedCohort {
                    unexpected.send(()).unwrap();
                }
                if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringSuccessorHandoff
                {
                    let result =
                        crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap();
                    if result.is_ok() && corrupt_reply.swap(false, Ordering::SeqCst) {
                        *frame.payload.last_mut().unwrap() ^= 1;
                    }
                    inspected
                        .send(result.map(|_| ()).map_err(|error| error.code))
                        .unwrap();
                }
            }));
            let handoff_reply = || {
                handoff_replies
                    .recv_timeout(Duration::from_secs(2))
                    .expect("signed successor handoff did not reach the receiver")
            };
            assert!(
                spawned_pass().is_err(),
                "a full map without the issuing Raft term must not confirm"
            );
            assert_eq!(handoff_reply(), Err(Code::StaleShardLocation));
            assert_eq!(status().last_log_id(), log);
            assert_eq!(std::fs::read(&artifact).ok(), checkpoint);
            assert_eq!(capture(), before);
            let mut refresh_host = host.clone();
            if !tls {
                assert!(matches!(
                    runtime.block_on(raft.linearized_peering_storage_node_refresh_map(
                        crate::clock::current_time_millis(), node, destination, Some(term + 1), deadline(),
                    )),
                    Err(crate::control_plane::ControlPlaneError::LeaseGrantHorizonAuthorityTermMismatch {
                        authority_term: Some(expected), committed_term: Some(current),
                    }) if expected == term + 1 && current == term
                ));
            }
            for _ in 0..2 {
                let refresh = ordinary
                    .test_refresh_peering_restart_heartbeat(&mut refresh_host)
                    .unwrap();
                assert_eq!(
                    refresh
                        .runtime_map()
                        .freshness_proof()
                        .read_index()
                        .unwrap()
                        .term(),
                    term,
                );
                ordinary.install_control_plane_refresh(refresh).unwrap();
                let after_refresh_log = status().last_log_id();
                let after_refresh_checkpoint = std::fs::read(&artifact).ok();
                assert_eq!(
                    spawned_pass().unwrap(),
                    PeeringRestartOutcome::SuccessorConfirmed {
                        term,
                        phase: Phase::Installed
                    }
                );
                assert_eq!(handoff_reply(), Ok(()));
                assert!(
                    handoff_replies.try_recv().is_err(),
                    "one confirmation per pass"
                );
                assert_eq!(status().last_log_id(), after_refresh_log);
                assert_eq!(std::fs::read(&artifact).ok(), after_refresh_checkpoint);
                assert_eq!(capture(), before);
            }
            assert_eq!(
                spawned_cohort_pass(&host, pg_id).unwrap(),
                PeeringRestartOutcome::CohortNotApplied {
                    term,
                    phase: Phase::Installed,
                }
            );
            assert!(handoff_replies.try_recv().is_err());
            assert!(unexpected_cohort.try_recv().is_err());
            // The handoff captures its full map before waiting on the
            // command section. A normal lease-only refresh may publish
            // while it waits, but the older capture must never confirm.
            let refresh = ordinary
                .test_refresh_peering_restart_heartbeat(&mut refresh_host)
                .unwrap();
            let (waiting, waiting_on_section) = std::sync::mpsc::channel();
            ordinary.test_observe_metadata_command_lock_wait(move |pg| {
                assert_eq!(pg, pg_id);
                let _ = waiting.send(());
            });
            let selected = pick();
            let log = status().last_log_id();
            let checkpoint_before_race = std::fs::read(&artifact).ok();
            let stale = std::thread::scope(|scope| {
                let request = ordinary
                    .test_hold_peering_successor_section(pg_id, deadline(), || {
                        let host = &host;
                        let request = scope.spawn(move || {
                            host.confirm_peering_successor_handoff(selected, || true)
                        });
                        waiting_on_section
                            .recv_timeout(Duration::from_secs(2))
                            .expect("handoff did not wait on the held metadata section");
                        ordinary.install_control_plane_refresh(refresh).unwrap();
                        request
                    })
                    .unwrap();
                request.join().unwrap()
            });
            assert!(stale.is_err());
            assert_eq!(handoff_reply(), Err(Code::StaleShardLocation));
            assert_eq!(
                spawned_pass().unwrap(),
                PeeringRestartOutcome::SuccessorConfirmed {
                    term,
                    phase: Phase::Installed,
                }
            );
            assert_eq!(handoff_reply(), Ok(()));
            assert_eq!(status().last_log_id(), log);
            assert_eq!(std::fs::read(&artifact).ok(), checkpoint_before_race);
            assert_eq!(capture(), before);

            let log = status().last_log_id();
            let checkpoint = std::fs::read(&artifact).ok();
            let running_checks = std::cell::Cell::new(0);
            let stopped = host
                .confirm_peering_successor_handoff(pick(), || {
                    running_checks.set(running_checks.get() + 1);
                    running_checks.get() == 1
                })
                .unwrap_err();
            assert!(stopped
                .retained_diagnostic_message()
                .contains("Peering successor handoff stopped"));
            assert_eq!(running_checks.get(), 2);
            assert!(
                handoff_replies.try_recv().is_err(),
                "stopped handoff sent an RPC"
            );

            // Once the signed reply has arrived, cancellation must still
            // prevent minting the owner, both before and after the final read.
            for stop_at in [3, 4] {
                let checks = std::cell::Cell::new(0);
                let stopped = host
                    .confirm_peering_successor_handoff(pick(), || {
                        checks.set(checks.get() + 1);
                        checks.get() < stop_at
                    })
                    .unwrap_err();
                assert_eq!(checks.get(), stop_at);
                assert!(stopped
                    .retained_diagnostic_message()
                    .contains("Peering successor handoff stopped"));
                assert_eq!(handoff_reply(), Ok(()));
                assert!(handoff_replies.try_recv().is_err());
            }

            corrupt_confirmation.store(true, Ordering::SeqCst);
            assert!(
                spawned_pass().is_err(),
                "a crossed signed reply cannot confirm the pass"
            );
            assert_eq!(
                handoff_reply(),
                Ok(()),
                "the receiver must have observed the exact successor"
            );
            assert!(
                handoff_replies.try_recv().is_err(),
                "the failed pass retried the handoff"
            );
            assert_eq!(status().last_log_id(), log);
            assert_eq!(std::fs::read(&artifact).ok(), checkpoint);
            assert_eq!(capture(), before);

            if !tls {
                // Change the term on the actual issuing authority, not by
                // rewriting the selection or asking another process.
                let mut cursor =
                    crate::control_plane_raft_host::PeeringRestartAuthorityCursor::default();
                let [(_, result)] = other_host
                    .test_observe_peering_restart_authority_pass(&mut cursor, deadline(), || true)
                    .unwrap()
                    .try_into()
                    .unwrap();
                let crate::control_plane_raft_host::PeeringRestartObservation::Successor(old_term) =
                    result.unwrap()
                else {
                    panic!("expected a successor before changing term");
                };
                let (term, _) = old_term.test_view();
                runtime.block_on(async {
                    assert!(other_raft.force_step_down_for_test(2).await.unwrap());
                    other_raft.trigger_local_election_for_test().await.unwrap();
                    tokio::time::timeout(Duration::from_secs(2), async {
                        loop {
                            let status = other_raft.status().await.unwrap();
                            if status.linearized_authority_serving()
                                && status.current_term().unwrap() > term
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await
                    .unwrap();
                });
                old_term
                    .test_view()
                    .1
                    .require_live(crate::clock::current_time_millis())
                    .unwrap();
                assert!(matches!(
                    other_host.prepare_peering_successor_handoff(old_term),
                    Err(crate::control_plane::ControlPlaneError::AuthorityNotServing)
                ));
                assert_eq!(capture(), before);
            }

            let selected = pick();
            // Installed and publication-started have the same heartbeat
            // prefix. Only the receiver can detect this phase change.
            {
                let pg = ordinary_store.get_pg(pg_id.get()).unwrap();
                assert_eq!(
                    pg.conn
                        .execute(
                            "UPDATE metadata_command_pending_slot SET publication_started = 1",
                            [],
                        )
                        .unwrap(),
                    1
                );
            }
            let before = capture();
            assert!(
                host.confirm_peering_successor_handoff(selected, || true)
                    .is_err(),
                "an installed-phase handoff must reject the publication-started slot"
            );
            assert_eq!(handoff_reply(), Err(Code::StaleShardLocation));
            assert_eq!(
                spawned_pass().unwrap(),
                PeeringRestartOutcome::SuccessorConfirmed {
                    term,
                    phase: Phase::PublicationStarted
                }
            );
            assert_eq!(handoff_reply(), Ok(()));
            assert_eq!(capture(), before);
            assert_eq!(status().last_log_id(), log);

            assert_eq!(
                spawned_cohort_pass(&host, pg_id).unwrap(),
                PeeringRestartOutcome::CohortNotApplied {
                    term,
                    phase: Phase::PublicationStarted,
                }
            );
            assert!(handoff_replies.try_recv().is_err());
            assert!(unexpected_cohort.try_recv().is_err());

            let selected = pick();
            let original_deadline = selected.test_view().1.deadline();
            let original_request = selected
                .test_view()
                .1
                .handoff_request(request.term)
                .unwrap();
            let confirmed = host
                .confirm_peering_successor_handoff(selected, || true)
                .unwrap();
            assert_eq!(handoff_reply(), Ok(()));
            assert_eq!(confirmed.test_selection().deadline(), original_deadline);
            assert_eq!(
                confirmed
                    .test_selection()
                    .handoff_request(request.term)
                    .unwrap(),
                original_request,
            );
            assert_eq!(
                confirmed.into_observation(),
                PeeringRestartOutcome::SuccessorConfirmed {
                    term,
                    phase: Phase::PublicationStarted,
                }
            );

            let stale_marked = pick();
            let applied = ordinary_store
                .get_pg(pg_id.get())
                .unwrap()
                .test_apply_complete_command_with_hook(&cleanup.encode_command().unwrap(), |_| {
                    Ok(())
                })
                .unwrap();
            assert_eq!(applied.cluster_epoch, destination);
            assert_eq!(applied.applied_log_index, 1);
            let applied_prefix = crate::control_plane::PgMetadataProof::from_carriers(
                applied.applied_log_index,
                applied.applied_log_hash,
                applied.state_digest,
            );
            let before = capture();
            assert!(
                host.confirm_peering_successor_handoff(stale_marked, || true)
                    .is_err(),
                "the receiver must not confirm a marked selection after apply"
            );
            assert_eq!(handoff_reply(), Err(Code::StaleShardLocation));
            assert_eq!(capture(), before);
            assert_eq!(status().last_log_id(), log);
            assert_eq!(std::fs::read(&artifact).ok(), checkpoint);

            // Publish the applied prefix via the normal heartbeat refresh,
            // without changing the source anchor or enabling the write selector.
            let refresh = ordinary
                .test_refresh_peering_restart_heartbeat(&mut refresh_host)
                .unwrap();
            ordinary.install_control_plane_refresh(refresh).unwrap();
            let log = status().last_log_id();
            let checkpoint = std::fs::read(&artifact).ok();
            let selected = pick();
            let confirmed = host
                .confirm_peering_successor_handoff(selected, || true)
                .unwrap();
            assert_eq!(handoff_reply(), Ok(()));
            let applied_request = confirmed
                .test_selection()
                .handoff_request(request.term)
                .unwrap();
            assert_eq!(applied_request.restart.source(), report);
            assert_eq!(applied_request.successor, self::observation(&cleanup));
            assert_eq!(applied_request.prefix, applied_prefix);
            assert_eq!(applied_request.phase, Phase::Applied);
            assert_eq!(
                spawned_pass().unwrap(),
                PeeringRestartOutcome::SuccessorConfirmed {
                    term,
                    phase: Phase::Applied,
                }
            );
            assert_eq!(handoff_reply(), Ok(()));
            assert_eq!(capture(), before);
            assert_eq!(status().last_log_id(), log);
            assert_eq!(std::fs::read(&artifact).ok(), checkpoint);

            if !tls {
                let selected = pick();
                let checks = std::cell::Cell::new(0);
                let demoted = host
                    .confirm_peering_successor_handoff(selected, || {
                        checks.set(checks.get() + 1);
                        if checks.get() == 3 {
                            // A real Raft stepdown after transport correlation
                            // but before the post-response authority read.
                            assert_eq!(handoff_reply(), Ok(()));
                            assert!(runtime.block_on(raft.force_step_down_for_test(2)).unwrap());
                        }
                        true
                    })
                    .unwrap_err();
                assert_eq!(checks.get(), 3);
                assert!(matches!(
                    demoted,
                    crate::control_plane::ControlPlaneError::AuthorityNotServing
                        | crate::control_plane::ControlPlaneError::OpenRaftOperation {
                            kind: crate::control_plane::ControlPlaneRaftOperationErrorKind::ForwardToLeader,
                            ..
                        }
                ));
                assert!(handoff_replies.try_recv().is_err());
                assert_eq!(status().last_log_id(), log);
                assert_eq!(std::fs::read(&artifact).ok(), checkpoint);
                assert_eq!(capture(), before);
            }
        }
        if !tls {
            let dir = test_util::tempdir();
            let mut crossed = config.clone();
            let pg = &mut crossed.pg_routes[pg_id.get() as usize];
            pg.acting_set.swap(0, 1);
            pg.primary_node_id = pg.acting_set[0];
            let (server, client) =
                application_sender::replica_from_pg(false, &original, &crossed, &dir, node);
            let _worker = application_sender::RunningReplica::start(Arc::new(server), false);
            let error = client
                .test_peering_restart_request_until(request.encode(), deadline())
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, Code::StaleShardLocation);
        }
        if !tls {
            use std::os::unix::fs::PermissionsExt;
            let dir = test_util::tempdir();
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            let mut unauthenticated = config.clone();
            unauthenticated.data_dir = dir.path().join("node");
            unauthenticated.socket_path = dir.path().join("node.sock");
            let mut server =
                crate::storage_node_server::PreparedStorageNodeServer::new(unauthenticated.clone())
                    .bind()
                    .unwrap();
            server.select_complete_log_operations_for_test();
            let client = crate::node_client::UnixStorageNodeClient::new(
                node,
                destination,
                unauthenticated.socket_path,
            );
            let _worker = application_sender::RunningReplica::start(Arc::new(server), false);
            let error = client
                .test_peering_restart_request_until(request.encode(), deadline())
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, Code::UnsupportedOperation);
            assert!(error.message.contains("requires RPC authentication"));
        }
        let state = || {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            (snapshot(&pg), pg.conn.total_changes())
        };
        let inspect = || {
            let before = state();
            let observation = client
                .inspect_peering_abandonment_restart_until(request, cutoff)
                .unwrap();
            assert_eq!(state(), before);
            observation
        };
        let heartbeat_pg = || {
            let before = state();
            let heartbeat = server.control_plane_heartbeat(1, 1_000).unwrap();
            assert_eq!(state(), before);
            heartbeat
                .pg_observations
                .into_iter()
                .find(|observation| observation.pg_id == pg_id)
                .unwrap()
        };
        let reject_missing_slot = || {
            assert_eq!(inspect(), wire::Observation::NoPendingEvidence);
            let before = state();
            let error = server.control_plane_heartbeat(1, 1_000).unwrap_err();
            let crate::storage_node_server::StorageNodeServerError::Store(failure) = error else {
                panic!("expected missing-slot storage failure, got {error:?}");
            };
            assert!(
                matches!(
                    failure.retained_store_error(),
                    Some(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "project Peering restart heartbeat with missing nominated slot",
                    })
                ),
                "{failure:?}"
            );
            assert_eq!(state(), before);
        };
        reject_missing_slot();
        install(&storage.get_pg(pg_id.get()).unwrap(), &source);
        assert_eq!(
            heartbeat_pg().pending_metadata_command,
            Some(report.pending())
        );

        // Install a canonical alternative finalizer at the SAME position,
        // with the same subject and reservation. The built indexes are
        // correct and the replica prefix stays unchanged. Position-only
        // validation is not enough to preserve the configured identity.
        let mut crossed = raw.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(part) = &mut crossed else {
            unreachable!("fixture uses a part finalizer");
        };
        part.part.last_modified += 1;
        let crossed = abandonment::source_context(&MetadataCommandEnvelope::new(raw.id(), crossed));
        let crossed_identity = observation(&crossed);
        assert_eq!(crossed.id(), source.id());
        assert_ne!(crossed_identity, report.pending());
        {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            let prefix = pg.metadata_command_replica_state().unwrap();
            assert_eq!(
                pg.conn
                    .execute("DELETE FROM metadata_command_pending_slot", [])
                    .unwrap(),
                1
            );
            install(&pg, &crossed);
            let ordinary = crate::node::SharedStorageNode::pg_heartbeat_observation_from_pg(
                &pg,
                node,
                pg_id,
                PgState::Peering,
            )
            .unwrap();
            assert_eq!(ordinary.pending_metadata_command, Some(crossed_identity));
            assert_eq!(ordinary.metadata_log_epoch, old_epoch);
            let topo = topology();
            let validated =
                crate::node_runtime::pg_store::CompletePendingRequest::new(pg_id, old_epoch, &topo)
                    .unwrap()
                    .read(&pg, node.as_u32())
                    .unwrap();
            assert_eq!(observation(validated.context().unwrap()), crossed_identity);
            assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
        }
        let before_crossed = state();
        let error = server.control_plane_heartbeat(1, 1_000).unwrap_err();
        let crate::storage_node_server::StorageNodeServerError::Store(failure) = error else {
            panic!("expected crossed-slot storage failure, got {error:?}");
        };
        assert!(
            matches!(
                failure.retained_store_error(),
                Some(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "project Peering restart heartbeat from exact historical source",
                })
            ),
            "{failure:?}"
        );
        assert_eq!(state(), before_crossed);

        {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            assert_eq!(
                pg.conn
                    .execute("DELETE FROM metadata_command_pending_slot", [])
                    .unwrap(),
                1
            );
            install(&pg, &source);
            pg.test_record_complete_command_abandoned(
                node.as_u32(),
                &source.encode_command().unwrap(),
            )
            .unwrap();
        }
        assert_eq!(inspect(), wire::Observation::OriginalSourcePending);
        let original_heartbeat = heartbeat_pg();
        assert_eq!(
            original_heartbeat.pending_metadata_command,
            Some(report.pending())
        );
        assert_eq!(original_heartbeat.metadata_log_epoch, old_epoch);

        let successor = observation(&cleanup);
        let encoded = cleanup.encode_command().unwrap();
        {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            let prefix = pg.metadata_command_replica_state().unwrap();
            assert_eq!(prefix.cluster_epoch, old_epoch);
            assert_eq!(
                pg.conn
                    .execute("DELETE FROM metadata_command_pending_slot", [])
                    .unwrap(),
                1
            );
            assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
        }
        reject_missing_slot();
        {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            let digest = pg.metadata_command_replica_state().unwrap().state_digest;
            pg.initialize_metadata_transfer_matching_state(
                node.as_u32(),
                destination,
                0,
                MetadataCommandLogHash::genesis(),
                digest,
            )
            .unwrap();
        }
        reject_missing_slot();
        install(&storage.get_pg(pg_id.get()).unwrap(), &cleanup);
        let assert_successor = |phase| {
            let prefix = storage
                .get_pg(pg_id.get())
                .unwrap()
                .metadata_command_replica_state()
                .unwrap();
            let prefix = crate::control_plane::PgMetadataProof::from_carriers(
                prefix.applied_log_index,
                prefix.applied_log_hash,
                prefix.state_digest,
            );
            assert_eq!(
                inspect(),
                wire::Observation::Successor {
                    successor,
                    prefix,
                    phase,
                }
            );
            let observation = heartbeat_pg();
            assert_eq!(observation.metadata_log_epoch, destination);
            assert_eq!(observation.metadata_proof, prefix);
            assert_eq!(observation.pending_metadata_command, Some(report.pending()));
            observation
        };
        // The local admission candidate requires a full-map projection with
        // this process's advertised Unix endpoint. TLS still exercises the
        // authenticated restart read above and below.
        let peers: Vec<_> = if tls {
            Vec::new()
        } else {
            [2, 0, 3, 1]
                .map(NodeId::new)
                .into_iter()
                .map(|member| {
                    let dir = test_util::tempdir();
                    let (mut server, client) = application_sender::replica_from_pg(
                        false, &original, &config, &dir, member,
                    );
                    if !resume_writes {
                        server.test_disable_complete_log_operations();
                    }
                    assert_eq!(server.advance_control_plane_node_incarnation().unwrap(), 1);
                    server
                        .test_storage_node()
                        .get_pg(pg_id.get())
                        .unwrap()
                        .test_record_complete_command_abandoned(
                            member.as_u32(),
                            &source.encode_command().unwrap(),
                        )
                        .unwrap();
                    (member, Arc::new(server), client, dir)
                })
                .collect()
        };
        let clients: std::collections::BTreeMap<_, _> = peers
            .iter()
            .map(|(member, _, outbound, _)| {
                (
                    *member,
                    super::super::complete_log_rpc::peering_replica_client(
                        outbound,
                        *member,
                        destination,
                        4,
                        1,
                    ),
                )
            })
            .collect();
        let authority_for = |observed| {
            let mut authority =
                crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
                    request,
                    &client.test_execution_endpoint().advertised_endpoint(),
                    observed,
                    &topology(),
                    None,
                );
            for (member, _, outbound, _) in &peers {
                authority.test_set_peering_member_endpoint(
                    *member,
                    &outbound.test_execution_endpoint().advertised_endpoint(),
                );
            }
            authority
        };
        let select = |authority: &crate::control_plane::ClusterControlSnapshot| {
            let probe = authority
                .prepare_peering_abandonment_restart(pg_id, report, deadline())
                .unwrap();
            authority
                .select_peering_abandonment_successor(
                    client.send_peering_abandonment_restart(probe).unwrap(),
                )
                .unwrap()
        };
        let assert_admitted = |selection, phase| {
            let before = state();
            server
                .test_with_selected_peering_successor(selection, deadline(), |section| {
                    let observed = section.report();
                    assert_eq!(observed.pg(), pg_id);
                    assert_eq!(observed.source(), report);
                    assert_eq!(observed.successor(), successor);
                    assert_eq!(observed.phase(), phase);
                })
                .unwrap();
            assert_eq!(state(), before);
        };
        let reject_admission = |selection, cutoff, operation| {
            let before = state();
            let error = server
                .test_with_selected_peering_successor(selection, cutoff, |_| {
                    panic!("recovery without matched durable evidence")
                })
                .unwrap_err();
            let crate::node_runtime::pg_store::CompletePendingInspectionError::Store(error) = error
            else {
                panic!("expected a local admission failure: {error:?}");
            };
            if let Some(operation) = operation {
                assert!(
                    matches!(error, StoreError::RouteCapabilitySubjectMismatch { operation: actual } if actual == operation),
                    "{error:?}"
                );
            } else {
                assert!(
                    matches!(error, StoreError::OperationDeadlineExceeded { .. }),
                    "{error:?}"
                );
            }
            assert_eq!(state(), before);
        };
        let installed_authority = authority_for(assert_successor(Phase::Installed));
        let now = crate::clock::current_time_millis();
        let peer_map = installed_authority
            .runtime_map_with_freshness_proof(
                now,
                crate::control_plane::RuntimeMapFreshnessProof::ReadIndex {
                    authority_incarnation: installed_authority.authority_incarnation(),
                    read_index: crate::control_plane_command::ControlPlaneLogId::new(2, 3).unwrap(),
                    issued_at_ms: now,
                },
            )
            .unwrap();
        let _peer_workers: Vec<_> = peers
            .iter()
            .map(|(_, server, _, _)| {
                server
                    .test_install_peering_selection_map(&peer_map)
                    .unwrap();
                application_sender::RunningReplica::start(Arc::clone(server), false)
            })
            .collect();
        let replica_state = || {
            peers
                .iter()
                .map(|(_, server, _, _)| {
                    let node = server.test_storage_node();
                    let pg = node.get_pg(pg_id.get()).unwrap();
                    (
                        snapshot(&pg),
                        pg.conn.total_changes(),
                        pg.allocation_lifetime.active_identity(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let clients_ref = clients
            .iter()
            .map(|(member, client)| (*member, client))
            .collect();
        let collect = |authority: &crate::control_plane::ClusterControlSnapshot,
                       expected_applied: Option<usize>| {
            use crate::storage_rpc::complete_peering_replica_delivery::Progress;
            let before = (state(), replica_state());
            server.test_with_selected_peering_successor(select(authority), deadline(), |section| {
                let result = section.inspect_cohort(&clients_ref);
                if let Some(count) = expected_applied {
                    let cohort = result.unwrap();
                    assert_eq!(cohort.observations().keys().copied().collect::<Vec<_>>(),
                        clients.keys().copied().collect::<Vec<_>>());
                    assert_eq!(cohort.observations().values().filter(|progress| matches!(progress, Progress::Applied(_))).count(), count);
                } else {
                    assert!(matches!(result,
                        Err(crate::node_runtime::pg_store::CompletePendingInspectionError::Store(
                            StoreError::RouteCapabilitySubjectMismatch { operation: "verify exact Peering successor cohort" }
                        ))
                    ));
                }
            }).unwrap();
            assert_eq!((state(), replica_state()), before);
        };
        let apply_peer = |index: usize| {
            let (member, server, _, _) = &peers[index];
            let node = server.test_storage_node();
            let pg = node.get_pg(pg_id.get()).unwrap();
            pg.test_apply_peering_abandonment_replica(
                crate::node_runtime::pg_store::command_log::PeeringReplicaFixtureInputs {
                    node: *member,
                    topology: &topology(),
                    source: &source,
                    successor: &cleanup,
                    report,
                    tip: original_heartbeat.metadata_proof,
                    deadline: deadline(),
                    fence: AdmittedRouteEffectFence::unbounded(destination),
                },
                |_| Ok(()),
            )
            .unwrap();
        };
        let installed_selection = (!tls).then(|| {
            assert_eq!(server.advance_control_plane_node_incarnation().unwrap(), 1);
            let map = peer_map.clone();
            let config = server.test_install_peering_selection_map(&map).unwrap();
            assert_admitted(select(&installed_authority), Phase::Installed);
            collect(&installed_authority, Some(0));
            let before = (state(), replica_state());
            server
                .test_with_selected_peering_successor(
                    select(&installed_authority),
                    deadline(),
                    |section| {
                        assert!(section
                            .inspect_cohort(&std::collections::BTreeMap::new())
                            .is_err());
                    },
                )
                .unwrap();
            assert_eq!((state(), replica_state()), before);
            // Force a replica apply before the primary's publication marker.
            // After the marker, the same split cohort is legitimate.
            if !resume_writes {
                apply_peer(0);
                collect(&installed_authority, None);
            }
            reject_admission(select(&installed_authority), Instant::now(), None);
            let mut crossed = installed_authority.clone();
            crossed.test_set_peering_member_endpoint(
                NodeId::new(2),
                "/crossed/successor/witness.sock",
            );
            let crossed_map = crossed
                .runtime_map(crate::clock::current_time_millis())
                .unwrap();
            server
                .test_install_peering_selection_map(&crossed_map)
                .unwrap();
            reject_admission(
                select(&installed_authority),
                deadline(),
                Some("admit selected Peering abandonment successor"),
            );
            server.install_control_plane_runtime_config(config).unwrap();
            reject_admission(
                select(&installed_authority),
                deadline(),
                Some("admit selected Peering abandonment successor"),
            );
            server.test_install_peering_selection_map(&map).unwrap();
            select(&installed_authority)
        });
        let resume = |authority: &crate::control_plane::ClusterControlSnapshot| {
            server
                .test_with_selected_peering_successor(select(authority), deadline(), |section| {
                    section
                        .inspect_cohort(&clients_ref)
                        .unwrap()
                        .resume(&clients_ref)
                })
                .unwrap()
        };
        let deliveries: Vec<_> = peers
            .iter()
            .map(|_| Arc::new(std::sync::atomic::AtomicUsize::new(0)))
            .collect();
        if resume_writes {
            use crate::node_runtime::pg_store::{
                CompleteApplicationSendError, PeeringRestartResumeError,
            };
            for ((member, peer, _, _), attempts) in peers.iter().zip(&deliveries) {
                let attempts = Arc::clone(attempts);
                let lose_confirmation = *member == NodeId::new(0);
                peer.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind
                        == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringReplicaDelivery
                    {
                        let attempt = attempts.fetch_add(1, Ordering::Relaxed);
                        if lose_confirmation && attempt == 0 {
                            // SQLite committed, but the signed response no
                            // longer confirms the request it was sent for.
                            frame.payload[12] ^= 1;
                        }
                    }
                }));
            }
            assert!(matches!(
                resume(&installed_authority),
                Err(PeeringRestartResumeError::Replica {
                    recipient,
                    error: CompleteApplicationSendError::Unconfirmed(_),
                }) if recipient == NodeId::new(0)
            ));
            assert_eq!(
                deliveries
                    .iter()
                    .map(|count| count.load(Ordering::Relaxed))
                    .sum::<usize>(),
                1
            );
        } else {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            pg.conn
                .execute(
                    "UPDATE metadata_command_pending_slot SET publication_started = 1",
                    [],
                )
                .unwrap();
        }
        let marked_authority = authority_for(assert_successor(Phase::PublicationStarted));
        if let Some(selected) = installed_selection {
            reject_admission(
                selected,
                deadline(),
                Some("match selected Peering abandonment successor to durable slot"),
            );
            assert_admitted(select(&marked_authority), Phase::PublicationStarted);
            collect(&marked_authority, Some(1));
        }
        if resume_writes {
            let applied = resume(&marked_authority).unwrap();
            assert_eq!(applied.applied_log_index, 1);
            assert!(deliveries
                .iter()
                .all(|count| count.load(Ordering::Relaxed) == 1));
        } else {
            storage
                .get_pg(pg_id.get())
                .unwrap()
                .test_apply_complete_command_with_hook(&encoded, |_| Ok(()))
                .unwrap();
        }
        let applied_heartbeat = assert_successor(Phase::Applied);
        let applied_authority = authority_for(applied_heartbeat);
        let applied_selection = (!tls).then(|| {
            assert_admitted(select(&applied_authority), Phase::Applied);
            if resume_writes {
                let before = (state(), replica_state());
                assert_eq!(
                    resume(&applied_authority).unwrap().state_digest,
                    applied_heartbeat.metadata_proof.state_digest()
                );
                assert_eq!((state(), replica_state()), before);
                assert!(deliveries
                    .iter()
                    .all(|count| count.load(Ordering::Relaxed) == 1));
            } else {
                collect(&applied_authority, None);
                for index in 1..peers.len() {
                    apply_peer(index);
                }
            }
            collect(&applied_authority, Some(peers.len()));
            if !resume_writes {
                // The primary admitted the exact applied successor. Require
                // the owning collector to reject a crossed roster before any
                // dispatch, and discard a partial scan after a crossed reply.
                let order: Vec<_> = peer_map
                    .pg_routes()
                    .iter()
                    .find(|route| route.pg_id() == pg_id)
                    .unwrap()
                    .acting_set()
                    .iter()
                    .copied()
                    .filter(|member| *member != node)
                    .collect();
                let crossed_member = order[order.len() - 2];
                let crossed_reply = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let (observed, dispatched) = std::sync::mpsc::channel();
                for (member, peer, _, _) in &peers {
                    let member = *member;
                    let observed = observed.clone();
                    let crossed_reply = Arc::clone(&crossed_reply);
                    peer.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringReplicaProgress {
                            assert!(crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                            if member == crossed_member && crossed_reply.swap(false, Ordering::SeqCst) {
                                // Change the first request-digest byte before
                                // signing the otherwise valid progress reply.
                                let digest_at = frame.payload.len() - (32 + 1 + 34);
                                frame.payload[digest_at] ^= 1;
                            }
                            let _ = observed.send(member);
                        }
                    }));
                }
                let before = (state(), replica_state());
                let mut crossed_roster = clients_ref.clone();
                crossed_roster.insert(*order.last().unwrap(), clients_ref[&order[0]]);
                server.test_with_selected_peering_successor(select(&applied_authority), deadline(), |section| {
                    assert!(matches!(section.inspect_cohort(&crossed_roster),
                        Err(crate::node_runtime::pg_store::CompletePendingInspectionError::Store(
                            StoreError::RouteCapabilitySubjectMismatch { operation: "verify exact Peering successor cohort" }
                        ))
                    ));
                }).unwrap();
                assert!(dispatched.try_recv().is_err());

                crossed_reply.store(true, Ordering::SeqCst);
                server.test_with_selected_peering_successor(select(&applied_authority), deadline(), |section| {
                    assert!(matches!(section.inspect_cohort(&clients_ref),
                        Err(crate::node_runtime::pg_store::CompletePendingInspectionError::Store(
                            StoreError::StorageRpc { node_id, failure: Code::PayloadDecode, .. }
                        )) if node_id == crossed_member.as_u32()
                    ));
                }).unwrap();
                assert!(!crossed_reply.load(Ordering::SeqCst));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order[..order.len() - 1]);

                let provisioned_endpoints: Vec<_> = peers
                    .iter()
                    .map(|(member, _, client, _)| (*member, client.test_execution_endpoint().clone()))
                    .collect();
                let provisioned_auth = |incarnation| {
                    super::super::complete_log_rpc::peering_replica_auth(destination, 4, incarnation)
                };
                let inspect_provisioned = |endpoints, auth| {
                    server.test_inspect_provisioned_peering_cohort(
                        select(&applied_authority), deadline(), endpoints, auth, |cohort| {
                            assert_eq!(cohort.len(), order.len());
                            assert!(cohort.values().all(|reply| matches!(reply,
                                crate::storage_rpc::complete_peering_replica_delivery::Progress::Applied(_)
                            )));
                        },
                    )
                };
                let require_provisioning_rejection = |routes, auth| {
                    assert!(matches!(inspect_provisioned(routes, auth),
                        Err(crate::node_runtime::pg_store::CompletePendingInspectionError::Store(
                            StoreError::RouteCapabilitySubjectMismatch { operation: "bind provisioned Peering progress peers" }
                        ))
                    ));
                    assert!(dispatched.try_recv().is_err());
                };
                for incarnation in [0, 2] {
                    require_provisioning_rejection(provisioned_endpoints.clone(), provisioned_auth(incarnation));
                }
                let mut missing = provisioned_endpoints.clone();
                let last = missing.pop().unwrap();
                require_provisioning_rejection(missing.clone(), provisioned_auth(1));
                missing.push((last.0, missing[0].1.clone()));
                require_provisioning_rejection(missing, provisioned_auth(1));

                let termless = applied_authority.runtime_map(crate::clock::current_time_millis()).unwrap();
                server.test_install_peering_selection_map(&termless).unwrap();
                require_provisioning_rejection(provisioned_endpoints.clone(), provisioned_auth(1));
                server.test_install_peering_selection_map(&peer_map).unwrap();
                inspect_provisioned(provisioned_endpoints.clone(), provisioned_auth(1)).unwrap();
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert_eq!((state(), replica_state()), before);

                assert!(matches!(
                    server.test_inspect_startup_peering_cohort(select(&applied_authority), deadline()),
                    Err(CompletePendingInspectionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "collect Peering progress without startup transport",
                    }))
                ));
                assert!(dispatched.try_recv().is_err());

                // Reopen the exact applied primary image through the managed
                // bootstrap. Only startup supplies the cohort transport.
                let boot_dir = test_util::tempdir();
                let boot_config = {
                    let pg = storage.get_pg(pg_id.get()).unwrap();
                    application_sender::primary_config_from_pg(&pg, &config, &boot_dir, node)
                };
                use std::os::unix::fs::PermissionsExt;
                let socket_dir = boot_config.socket_path.parent().unwrap();
                std::fs::create_dir_all(socket_dir).unwrap();
                std::fs::set_permissions(socket_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
                let proof = raw.payload().primary_bucket_write_reservation_proof().unwrap();
                let bucket_pg = PgId::new(topology().bucket_pg_for(&proof.bucket));
                assert_ne!(bucket_pg, pg_id);
                // Use a TLS connector for the last member of the provisioned
                // cohort. Its real listener address is resolved separately
                // from the advertised endpoint carried by the map.
                let tls_member = *order.last().unwrap();
                let (_, unix_peer, _, _) = peers.iter().find(|(member, _, _, _)| *member == tls_member).unwrap();
                let tls_dir = test_util::tempdir();
                let mut tls_config = {
                    let replica_node = unix_peer.test_storage_node();
                    let pg = replica_node.get_pg(pg_id.get()).unwrap();
                    application_sender::replica_config_from_pg(&pg, &config, &tls_dir, tls_member)
                };
                let advertised = "tcp://localhost:443";
                tls_config.socket_path = advertised.into();
                let (mut tls_peer, tls_client) = super::tls::tls_server_at(tls_config, true, destination);
                tls_peer.test_disable_complete_log_operations();
                assert_eq!(tls_peer.advance_control_plane_node_incarnation().unwrap(), 1);
                let mut boot_endpoints = provisioned_endpoints;
                let tls_endpoint = tls_client.test_execution_endpoint();
                boot_endpoints.iter_mut().find(|(member, _)| *member == tls_member).unwrap().1 = tls_endpoint.clone();
                let authority_for_bucket = |historical_primary| {
                    let mut authority = crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
                        request, boot_config.socket_path.to_str().unwrap(), applied_heartbeat,
                        &topology(), Some((bucket_pg, historical_primary)),
                    );
                    for (member, endpoint) in &boot_endpoints {
                        authority.test_set_peering_member_endpoint(*member, &endpoint.advertised_endpoint());
                    }
                    authority
                };
                let boot_authority = authority_for_bucket(node);
                let now = crate::clock::current_time_millis();
                let boot_map = boot_authority.runtime_map_with_freshness_proof(now,
                    crate::control_plane::RuntimeMapFreshnessProof::ReadIndex {
                        authority_incarnation: boot_authority.authority_incarnation(),
                        read_index: crate::control_plane_command::ControlPlaneLogId::new(2, 4).unwrap(),
                        issued_at_ms: now,
                    }).unwrap();
                let boot = crate::storage_node_server::StorageNodeBootstrap::open_complete_for_test(
                    node, &boot_config.data_dir, &boot_config.pg_ids,
                    boot_config.default_ec_shape, &boot_config.socket_path,
                ).unwrap();
                assert_eq!(boot.node_incarnation(), 1);
                let receipt_socket = boot_dir.path().join("signed-retirement-authority.sock");
                let receipt_reader = crate::ControlPlaneStorageNodeClient::with_socket_paths(
                    [receipt_socket.clone()], Some("complete-log-rpc-test"), node.as_u32(), 1,
                    vec![crate::control_plane::ControlPlaneStorageNodeAuthCredentialInput {
                        node_id: node,
                        credential_id: format!("storage-node-{}", node.as_u32()),
                        credential_version: 1,
                        secret: format!("storage-node-{}-secret", node.as_u32()).into_bytes(),
                    }], None,
                ).unwrap();
                let (prepared, boot_client) = super::super::complete_log_rpc::authenticated(
                    boot.prepare(&boot_map).unwrap().with_peering_retirement_reader(receipt_reader),
                );
                let booted = Arc::new(prepared.with_peering_progress_transport(boot_endpoints.clone(), provisioned_auth(1)).unwrap().bind().unwrap());
                let _boot_worker = application_sender::RunningReplica::start(Arc::clone(&booted), false);
                booted.test_install_peering_selection_map(&boot_map).unwrap();
                for (member, peer, _, _) in &peers {
                    if *member != tls_member {
                        peer.test_install_peering_selection_map(&boot_map).unwrap();
                    }
                }
                tls_peer.test_install_peering_selection_map(&boot_map).unwrap();
                let tls_observed = observed.clone();
                let corrupt_cohort_reply = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let corrupt_replica = Arc::clone(&corrupt_cohort_reply);
                let progress_hook = Arc::new(move |kind, frame: &mut crate::storage_rpc::StorageRpcFrame| {
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringReplicaProgress);
                    assert!(crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                    if corrupt_replica.swap(false, Ordering::SeqCst) {
                        // Re-sign a reply that is bound to a different progress request.
                        let digest_at = frame.payload.len() - (32 + 1 + 34);
                        frame.payload[digest_at] ^= 1;
                    }
                    let _ = tls_observed.send(tls_member);
                });
                tls_peer.set_response_frame_test_hook(progress_hook.clone());
                let tls_peer = Arc::new(tls_peer);
                // A rejected certificate closes only its connection, as it
                // does in the production concurrent accept loop.
                let tls_worker = application_sender::RunningReplica::start_concurrent(Arc::clone(&tls_peer), true);
                let select_boot_from = |authority: &crate::control_plane::ClusterControlSnapshot| {
                    let probe = authority.prepare_peering_abandonment_restart(pg_id, report, deadline()).unwrap();
                    authority.select_peering_abandonment_successor(boot_client.send_peering_abandonment_restart(probe).unwrap()).unwrap()
                };
                let select_boot = || select_boot_from(&boot_authority);
                let boot_storage = booted.test_storage_node();
                terminal_release::seed_pg_reservations(
                    &boot_storage.get_pg(bucket_pg.get()).unwrap(), proof, None,
                );
                let reservations = || {
                    use crate::node_runtime::traits::PgMetadataStore;
                    boot_storage.get_pg(bucket_pg.get()).unwrap()
                        .durable_bucket_write_reservations(&proof.bucket).unwrap()
                };
                let original_reservations = reservations();
                assert_eq!(original_reservations.len(), 2);
                let boot_state = || {
                    let pg = boot_storage.get_pg(pg_id.get()).unwrap();
                    (snapshot(&pg), pg.conn.total_changes())
                };
                let boot_before = boot_state();
                let tls_storage = tls_peer.test_storage_node();
                let tls_state = || {
                    let pg = tls_storage.get_pg(pg_id.get()).unwrap();
                    (snapshot(&pg), pg.conn.total_changes())
                };
                let tls_before = tls_state();
                let applied = boot_storage.get_pg(pg_id.get()).unwrap().metadata_command_replica_state().unwrap();

                let inspect_boot_override = |endpoints| booted.test_inspect_provisioned_peering_cohort(
                    select_boot(), deadline(), endpoints, provisioned_auth(1), |_| panic!("invalid transport confirmed a cohort"),
                );
                let changed_last = |replacement: crate::storage_rpc_transport::StorageRpcClientEndpoint| boot_endpoints.iter().map(|(id, endpoint)| {
                    (*id, if *id == tls_member { replacement.clone() } else { endpoint.clone() })
                }).collect();
                assert!(matches!(inspect_boot_override(changed_last(crate::storage_rpc_transport::StorageRpcClientEndpoint::unix(advertised))),
                    Err(CompletePendingInspectionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "bind provisioned Peering progress peers",
                    }))
                ));
                assert!(dispatched.try_recv().is_err());

                let wrong_name = tls_endpoint.test_with_tls_server_name("wrong-storage.example");
                let rejected = inspect_boot_override(changed_last(wrong_name)).unwrap_err();
                assert!(matches!(rejected, CompletePendingInspectionError::Store(StoreError::Io {
                    context: "connect storage-node RPC endpoint", ref source,
                }) if source.get_ref().and_then(|error| error.downcast_ref::<rustls::Error>()).is_some_and(|error| matches!(error,
                    rustls::Error::InvalidCertificate(rustls::CertificateError::NotValidForName
                        | rustls::CertificateError::NotValidForNameContext { .. })
                ))), "{rejected:?}");
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order[..order.len() - 1]);

                let tls_raw = super::super::complete_log_rpc::peering_replica_client(&tls_client, tls_member, destination, 4, 1);
                let mut raw_roster = clients_ref.clone();
                raw_roster.insert(tls_member, &tls_raw);
                booted.test_with_selected_peering_successor(select_boot(), deadline(), |section| {
                    assert!(matches!(section.inspect_cohort(&raw_roster),
                        Err(CompletePendingInspectionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                            operation: "verify exact Peering successor cohort",
                        }))
                    ));
                }).unwrap();
                assert!(dispatched.try_recv().is_err());

                let collected = booted.test_inspect_startup_peering_cohort(select_boot(), deadline()).unwrap();
                assert_eq!(collected, order.iter().map(|&member| (member,
                    crate::storage_rpc::complete_peering_replica_delivery::Progress::Applied(applied)
                )).collect());
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                let cohort_reader = crate::node_runtime::PeeringReceiptRemovalReader::new(
                    super::super::complete_log_rpc::peering_receipt_reader_capability(destination),
                    old_epoch, [(node, boot_client.test_execution_endpoint().clone())], topology(),
                ).unwrap();
                let restart_receipt_reader = crate::node_runtime::PeeringReceiptRemovalReader::new(
                    super::super::complete_log_rpc::peering_receipt_reader_capability(destination),
                    destination, [(node, boot_client.test_execution_endpoint().clone())], topology(),
                ).unwrap();
                let selected = select_boot();
                let selected_deadline = selected.deadline();
                let applied_request = selected.handoff_request(NonZeroU64::new(2).unwrap()).unwrap();
                let mut not_applied = applied_request;
                not_applied.phase = Phase::PublicationStarted;
                not_applied.prefix = crate::control_plane::PgMetadataProof::current(0, 0, 42);
                assert!(matches!(cohort_reader.test_applied_cohort_handoff(not_applied, selected_deadline),
                    Err(StoreError::StorageRpc { failure: Code::StaleShardLocation, .. })
                ));
                assert!(dispatched.try_recv().is_err());

                // Exercise the owning sender against an actual Raft term,
                // rather than manufacturing an applied request for the rest
                // of the canary. The receiver sees the same term via ReadIndex.
                let runtime = tokio::runtime::Runtime::new().unwrap();
                let artifact = boot_dir.path().join("applied-cohort-authority.state");
                let raft = Arc::new(runtime.block_on(
                    crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(boot_authority.clone(), &artifact),
                ).unwrap());
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while !raft.status().await.unwrap().linearized_authority_serving() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }).await.unwrap();
                });
                let host = crate::control_plane_raft_host::ControlPlaneRaftAuthorityHost::new_for_test(
                    runtime.handle().clone(), Arc::clone(&raft), true,
                ).unwrap().test_with_peering_receipt_reader(cohort_reader.clone());
                let status = || runtime.block_on(raft.status()).unwrap();
                let bound = status();
                let term = bound.current_term().unwrap();
                let term_map = runtime.block_on(raft.linearized_peering_storage_node_refresh_map(
                    crate::clock::current_time_millis(), node, destination, Some(term), deadline(),
                )).unwrap();
                let bound_config = booted.test_install_peering_selection_map(&term_map).unwrap();
                for (member, peer, _, _) in &peers {
                    if *member != tls_member {
                        peer.test_install_peering_selection_map(&term_map).unwrap();
                    }
                }
                tls_peer.test_install_peering_selection_map(&term_map).unwrap();
                let pick_cohort = || {
                    use crate::control_plane_raft_host::{PeeringRestartAuthorityCursor, PeeringRestartObservation};
                    let [(pg, result)] = host.test_observe_peering_restart_authority_pass(
                        &mut PeeringRestartAuthorityCursor::default(), deadline(), || true,
                    ).unwrap().try_into().unwrap();
                    assert_eq!(pg, pg_id);
                    let PeeringRestartObservation::Successor(selected) = result.unwrap() else {
                        panic!("expected Applied successor for cohort confirmation");
                    };
                    assert_eq!(selected.test_view().1.phase(), Phase::Applied);
                    selected
                };
                let (responded, cohort_replies) = std::sync::mpsc::channel();
                let (unexpected, primary_only_replies) = std::sync::mpsc::channel();
                booted.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringSuccessorHandoff {
                        unexpected.send(()).unwrap();
                    }
                    if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringAppliedCohort {
                        let reply = crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap();
                        responded.send(reply.map(|_| ()).map_err(|err| err.code)).unwrap();
                    }
                }));
                let cohort_reply = || cohort_replies.recv_timeout(Duration::from_secs(2)).unwrap();
                let checkpoint = std::fs::read(&artifact).ok();

                corrupt_cohort_reply.store(true, Ordering::SeqCst);
                assert!(spawned_cohort_pass(&host, pg_id).is_err());
                assert_eq!(cohort_reply(), Err(Code::Internal));
                assert!(!corrupt_cohort_reply.load(Ordering::SeqCst));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert!(primary_only_replies.try_recv().is_err());
                assert!(cohort_replies.try_recv().is_err());

                assert_eq!(spawned_cohort_pass(&host, pg_id).unwrap(), PeeringRestartOutcome::AppliedCohortConfirmed { term });
                assert_eq!(cohort_reply(), Ok(()));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert!(primary_only_replies.try_recv().is_err());
                assert!(cohort_replies.try_recv().is_err());

                let selected = pick_cohort();
                let term_value = NonZeroU64::new(term).unwrap();
                let request = selected.test_view().1.handoff_request(term_value).unwrap();
                let cutoff = selected.test_view().1.deadline();
                let confirmed = host.test_confirm_peering_applied_cohort(selected, || true).unwrap();
                assert_eq!(cohort_reply(), Ok(()));
                assert_eq!(confirmed.test_view().test_view().0, term);
                assert_eq!(confirmed.test_view().test_view().1.deadline(), cutoff);
                assert_eq!(confirmed.test_view().test_view().1.handoff_request(term_value).unwrap(), request);
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);

                let checks = std::cell::Cell::new(0);
                let stopped = host.test_confirm_peering_applied_cohort(pick_cohort(), || {
                    checks.set(checks.get() + 1);
                    checks.get() < 3
                }).unwrap_err();
                assert_eq!(checks.get(), 3);
                assert!(stopped.retained_diagnostic_message().contains("Peering successor handoff stopped"));
                assert_eq!(cohort_reply(), Ok(()));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);

                let selected = pick_cohort();
                let wall_cutoff = selected.test_view().1.handoff_request(term_value).unwrap()
                    .restart.route().deadline.portable_wall_valid_until_ms;
                let late_clock = std::cell::RefCell::new(None);
                let checks = std::cell::Cell::new(0);
                let expired = host.test_confirm_peering_applied_cohort(selected, || {
                    checks.set(checks.get() + 1);
                    if checks.get() == 4 {
                        *late_clock.borrow_mut() = Some(crate::clock::test_time_override_guard(wall_cutoff));
                    }
                    true
                }).unwrap_err();
                drop(late_clock);
                assert_eq!(checks.get(), 4);
                assert!(expired.retained_diagnostic_message().contains("expired"));
                assert_eq!(cohort_reply(), Ok(()));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);

                let checks = std::cell::Cell::new(0);
                let demoted = host.test_confirm_peering_applied_cohort(pick_cohort(), || {
                    checks.set(checks.get() + 1);
                    if checks.get() == 3 {
                        assert_eq!(cohort_reply(), Ok(()));
                        assert!(runtime.block_on(raft.force_step_down_for_test(2)).unwrap());
                    }
                    true
                }).unwrap_err();
                assert_eq!(checks.get(), 3);
                assert!(matches!(demoted, crate::control_plane::ControlPlaneError::AuthorityNotServing
                    | crate::control_plane::ControlPlaneError::OpenRaftOperation {
                        kind: crate::control_plane::ControlPlaneRaftOperationErrorKind::ForwardToLeader,
                        ..
                    }
                ));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert_eq!(status().last_log_id(), bound.last_log_id());
                assert_eq!(std::fs::read(&artifact).ok(), checkpoint);

                let selected_before_map_loss = select_boot();
                let terminal_before_map_loss = select_boot();
                booted.install_control_plane_runtime_config(bound_config).unwrap();
                assert!(matches!(
                    booted.test_inspect_startup_peering_cohort(selected_before_map_loss, deadline()),
                    Err(CompletePendingInspectionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "admit selected Peering abandonment successor",
                    }))
                ));
                assert!(dispatched.try_recv().is_err());
                assert_eq!(boot_state(), boot_before);
                assert_eq!(tls_state(), tls_before);

                // Exercise local terminal admission separately from the
                // authority worker. The read-only worker did not grant it.
                use crate::node_runtime::pg_store::PeeringRestartResumeError;
                assert!(matches!(
                    booted.test_finish_startup_local_peering_successor(terminal_before_map_loss, deadline()),
                    Err(PeeringRestartResumeError::Inspection(CompletePendingInspectionError::Store(
                        StoreError::RouteCapabilitySubjectMismatch { operation: "admit selected Peering abandonment successor" }
                    )))
                ));
                assert!(dispatched.try_recv().is_err());

                // This reachable TLS peer has a valid startup connector,
                // but that only authorizes replica-progress reads.
                let remote_bucket = authority_for_bucket(tls_member);
                let now = crate::clock::current_time_millis();
                let remote_map = remote_bucket.runtime_map_with_freshness_proof(now,
                    crate::control_plane::RuntimeMapFreshnessProof::ReadIndex {
                        authority_incarnation: remote_bucket.authority_incarnation(),
                        read_index: crate::control_plane_command::ControlPlaneLogId::new(2, 5).unwrap(),
                        issued_at_ms: now,
                    }).unwrap();
                booted.test_install_peering_selection_map(&remote_map).unwrap();
                let remote_selection = select_boot_from(&remote_bucket);
                assert!(matches!(
                    booted.test_finish_startup_local_peering_successor(remote_selection, deadline()),
                    Err(PeeringRestartResumeError::Inspection(CompletePendingInspectionError::Store(
                        StoreError::RouteCapabilitySubjectMismatch {
                            operation: "finish provisioned Peering successor on local historical bucket primary",
                        }
                    )))
                ));
                assert!(dispatched.try_recv().is_err());
                assert_eq!(reservations(), original_reservations);
                assert_eq!(boot_state(), boot_before);
                assert_eq!(tls_state(), tls_before);

                use crate::storage_rpc::complete_peering_finalizer_preparation as preparation;
                for (member, peer, _, _) in &peers {
                    if *member != tls_member {
                        peer.test_install_peering_selection_map(&remote_map).unwrap();
                    }
                }
                tls_peer.test_install_peering_selection_map(&remote_map).unwrap();
                let prepare_request = preparation::Request {
                    applied: select_boot_from(&remote_bucket).handoff_request(NonZeroU64::new(2).unwrap()).unwrap(),
                    nonce: [0x73; 16],
                };
                let mut crossed = prepare_request;
                crossed.applied.term = NonZeroU64::new(3).unwrap();
                let primary_endpoint = boot_client.test_execution_endpoint().advertised_endpoint();
                assert!(matches!(cohort_reader.test_prepare_peering_finalizer(crossed, deadline(), &primary_endpoint),
                    Err(StoreError::StorageRpc { failure: Code::StaleShardLocation, .. })
                ));
                assert!(dispatched.try_recv().is_err());

                let prepare = |nonce| {
                    let request = preparation::Request { nonce: [nonce; 16], ..prepare_request };
                    (request, cohort_reader.test_prepare_peering_finalizer(request, deadline(), &primary_endpoint))
                };
                corrupt_cohort_reply.store(true, Ordering::SeqCst);
                assert!(matches!(prepare(0x73).1, Err(StoreError::StorageRpc { failure: Code::Internal, .. })));
                assert!(!corrupt_cohort_reply.load(Ordering::SeqCst));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert_eq!(reservations(), original_reservations);
                assert_eq!(boot_state(), boot_before);

                let (prepare_request, evidence) = prepare(0x74);
                let evidence = evidence.unwrap();
                let release_target = preparation::BucketTarget {
                    node: tls_member, process: NonZeroU64::new(1).unwrap(), pg: bucket_pg,
                };
                evidence.require_target(release_target).unwrap();
                assert!(evidence.matches_proof(prepare_request, proof));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert_eq!(reservations(), original_reservations);
                assert_eq!(boot_state(), boot_before);
                assert_eq!(tls_state(), tls_before);

                use crate::storage_rpc::complete_peering_finalizer_release as release;
                terminal_release::seed_pg_reservations(
                    &tls_storage.get_pg(bucket_pg.get()).unwrap(), proof, None,
                );
                let remote_reservations = || {
                    use crate::node_runtime::traits::PgMetadataStore;
                    let pg = tls_storage.get_pg(bucket_pg.get()).unwrap();
                    (pg.durable_bucket_write_reservations(&proof.bucket).unwrap(), pg.conn.total_changes())
                };
                let remote_before = remote_reservations();
                let release_payload = release::Request::from_evidence(evidence).encode(&topology()).unwrap();
                tls_peer.test_inspect_remote_finalizer_release_admission(&release_payload, || {}).unwrap();
                assert_eq!(remote_reservations(), remote_before);
                for mutation in 0..4 {
                    let mut crossed = prepare_request;
                    let mut target = release_target;
                    match mutation {
                        0 => crossed.applied.term = NonZeroU64::new(3).unwrap(),
                        1 => crossed.applied.process = NonZeroU64::new(2).unwrap(),
                        2 => target.process = NonZeroU64::new(2).unwrap(),
                        3 => crossed.applied.cohort[0] ^= 1,
                        _ => unreachable!(),
                    }
                    let reply = crossed.encode_response(target, proof, &topology()).unwrap();
                    let evidence = crossed.decode_response(&reply, &topology()).unwrap();
                    let bytes = release::Request::from_evidence(evidence).encode(&topology()).unwrap();
                    assert_eq!(tls_peer.test_inspect_remote_finalizer_release_admission(&bytes, || {
                        panic!("crossed selection must fail before taking the bucket lock");
                    }).unwrap_err().code, Code::StaleShardLocation);
                }
                // Same coherent payload, but the retained bucket route in this
                // projection names the other primary.
                tls_peer.test_install_peering_selection_map(&boot_map).unwrap();
                assert_eq!(tls_peer.test_inspect_remote_finalizer_release_admission(&release_payload, || {
                    panic!("non-primary must not reach the bucket lock");
                }).unwrap_err().code, Code::NonActingSetAccess);
                tls_peer.test_install_peering_selection_map(&remote_map).unwrap();
                assert_eq!(tls_peer.test_inspect_remote_finalizer_release_admission(&release_payload, || {
                    // Replace even a value-identical map between validation and lock.
                    tls_peer.test_install_peering_selection_map(&remote_map).unwrap();
                }).unwrap_err().code, Code::StaleShardLocation);
                let cutoff = prepare_request.applied.restart.route().deadline.portable_wall_valid_until_ms;
                let late = std::cell::RefCell::new(None);
                assert_eq!(tls_peer.test_inspect_remote_finalizer_release_admission(&release_payload, || {
                    *late.borrow_mut() = Some(crate::clock::test_time_override_guard(cutoff));
                }).unwrap_err().code, Code::TransportTimeout);
                drop(late);
                assert_eq!(remote_reservations(), remote_before);
                assert_eq!(tls_state(), tls_before);
                assert!(dispatched.try_recv().is_err());

                // Now qualify the signed reply through a serving authority
                // that has independently selected the remote historical target.
                let preparation_artifact = boot_dir.path().join("finalizer-preparation-authority.state");
                let preparation_raft = Arc::new(runtime.block_on(
                    crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(remote_bucket.clone(), &preparation_artifact),
                ).unwrap());
                runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        while !preparation_raft.status().await.unwrap().linearized_authority_serving() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }).await.unwrap();
                });
                let preparation_host = ControlPlaneRaftAuthorityHost::new_for_test(
                    runtime.handle().clone(), Arc::clone(&preparation_raft), true,
                ).unwrap().test_with_peering_receipt_reader(cohort_reader.clone());
                let preparation_status = || runtime.block_on(preparation_raft.status()).unwrap();
                let before_qualification = preparation_status();
                let preparation_term = before_qualification.current_term().unwrap();
                // This copied fixture has no heartbeat retention summary
                // for its separate bucket PG. Install the full ReadIndex
                // map: a scoped refresh need not project that bucket route.
                let preparation_map = runtime.block_on(
                    preparation_raft.linearized_runtime_map_snapshot(crate::clock::current_time_millis()),
                ).unwrap();
                assert!(preparation_map.historical_pg_routes().iter().any(|route|
                    route.pg_id() == bucket_pg && route.cluster_epoch() == old_epoch
                        && route.primary_node_id() == tls_member));
                booted.test_install_peering_selection_map(&preparation_map).unwrap();
                for (member, peer, _, _) in &peers {
                    if *member != tls_member {
                        peer.test_install_peering_selection_map(&preparation_map).unwrap();
                    }
                }
                tls_peer.test_install_peering_selection_map(&preparation_map).unwrap();
                let pick_preparation = || {
                    use crate::control_plane_raft_host::{PeeringRestartAuthorityCursor, PeeringRestartObservation};
                    let [(pg, result)] = preparation_host.test_observe_peering_restart_authority_pass(
                        &mut PeeringRestartAuthorityCursor::default(), deadline(), || true,
                    ).unwrap().try_into().unwrap();
                    assert_eq!(pg, pg_id);
                    let PeeringRestartObservation::Successor(selected) = result.unwrap() else {
                        panic!("expected Applied successor for preparation");
                    };
                    selected
                };
                let cross_target = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let cross_response = Arc::clone(&cross_target);
                booted.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringFinalizerPrepare
                        && crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok()
                        && cross_response.swap(false, Ordering::SeqCst)
                    {
                        // Success envelope (6), PFRR header (6), digest (32), node (4).
                        // Keep the exact proof, request digest and outer signature valid.
                        frame.payload[48] ^= 2;
                    }
                }));
                let preparation_checkpoint = std::fs::read(&preparation_artifact).ok();
                cross_target.store(true, Ordering::SeqCst);
                let Err(rejected) = preparation_host.test_qualify_peering_finalizer_preparation(pick_preparation(), || true) else {
                    panic!("a correctly signed reply cannot change the bucket process");
                };
                let diagnostic = rejected.retained_diagnostic_message();
                assert!(diagnostic.contains("destination changed after nomination"), "{diagnostic}");
                assert!(!cross_target.load(Ordering::SeqCst));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                let selected = pick_preparation();
                let selected_deadline = selected.test_view().1.deadline();
                let owner_cutoff = |selected: &crate::control_plane_raft_host::TermBoundPeeringSuccessor| {
                    selected.test_view().1.handoff_request(NonZeroU64::new(preparation_term).unwrap()).unwrap()
                        .restart.route().deadline.portable_wall_valid_until_ms
                };
                let selected_cutoff = owner_cutoff(&selected);
                use crate::control_plane_raft_host::{AppliedPeeringFinalizerProgress as Progress, PeeringFinalizerReleaseObservation as Release};
                use crate::control_plane_raft_host::{ReportedPeeringRecoveryProgress as Restart, RetainedAppliedPeeringPass};
                let mut recovery_pass = RetainedAppliedPeeringPass::default();
                recovery_pass.start(&preparation_host, selected, || true).unwrap();
                assert!(recovery_pass.owner(pg_id).unwrap().qualified().test_matches(preparation_term, selected_deadline, preparation::BucketTarget {
                    node: tls_member, process: NonZeroU64::new(1).unwrap(), pg: bucket_pg,
                }, advertised, proof));
                let run_recovery = |pass: &mut RetainedAppliedPeeringPass, host: &ControlPlaneRaftAuthorityHost, client: &_| {
                    let [(pg, result)] = pass.run(host, |_, _, _| Ok(client), deadline(), || true).try_into().unwrap();
                    assert_eq!(pg, pg_id);
                    result
                };
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert!(recovery_pass.start(&preparation_host, pick_preparation(), || true).unwrap_err().retained_diagnostic_message().contains("no free slot for this PG"));
                assert!(dispatched.try_recv().is_err(), "a second selection must not prepare another owner");
                let no_connector = |_, _, _: &str| -> Result<&crate::node_runtime::clients::UnixStorageNodeClient, _> {
                    panic!("this pass must not resolve an effect connector")
                };
                assert!(recovery_pass.run(&preparation_host, no_connector, deadline(), || false).is_empty());
                let short = selected_deadline - Duration::from_millis(1);
                let [(visited, stopped)] = recovery_pass.run(&preparation_host, no_connector, short, || true).try_into().unwrap();
                assert_eq!(visited, pg_id);
                assert!(stopped.unwrap_err().retained_diagnostic_message().contains("effect cutoff is outside the pass"));
                assert!(recovery_pass.owner(pg_id).is_some(), "a shorter pass does not expire the owner");
                let expire_owner = |pass: &mut RetainedAppliedPeeringPass, cutoff| {
                    let clock = crate::clock::test_time_override_guard(cutoff);
                    let [(visited, result)] = pass.run(&preparation_host, no_connector, deadline(), || true).try_into().unwrap();
                    drop(clock);
                    assert_eq!(visited, pg_id);
                    result
                };
                assert_eq!(expire_owner(&mut recovery_pass, selected_cutoff).unwrap(), Progress::ExpiredBeforeDispatch);
                assert!(recovery_pass.owner(pg_id).is_none());
                assert_eq!(boot_state(), boot_before);
                assert_eq!(remote_reservations(), remote_before);
                assert!(dispatched.try_recv().is_err());
                let selected = pick_preparation();
                let selected_cutoff = owner_cutoff(&selected);
                recovery_pass.start(&preparation_host, selected, || true).unwrap();
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);

                let expire_at_sql = |payload: &[u8], cutoff| {
                    let guard = std::rc::Rc::new(std::cell::RefCell::new(None));
                    let hook_guard = std::rc::Rc::clone(&guard);
                    let result = PgStore::test_with_before_proof_release_effect_hook(
                        move |in_transaction, deadline| {
                            assert!(in_transaction);
                            assert!(deadline.is_some_and(|deadline| Instant::now() < deadline));
                            *hook_guard.borrow_mut() = Some(crate::clock::test_time_override_guard(cutoff));
                        },
                        || tls_peer.test_apply_remote_finalizer_release(payload),
                    );
                    assert!(guard.borrow().is_some(), "must expire at the SQL boundary");
                    drop(guard);
                    assert_eq!(result.unwrap_err().code, Code::TransportTimeout);
                };
                let mut fixture_prepare = prepare_request;
                fixture_prepare.applied.term = NonZeroU64::new(preparation_term).unwrap();
                let reply = fixture_prepare.encode_response(release_target, proof, &topology()).unwrap();
                let evidence = fixture_prepare.decode_response(&reply, &topology()).unwrap();
                let fixture_payload = release::Request::from_evidence(evidence).encode(&topology()).unwrap();
                expire_at_sql(&fixture_payload, fixture_prepare.applied.restart.route().deadline.portable_wall_valid_until_ms);
                assert_eq!(remote_reservations(), remote_before);

                let finalizer_client = super::super::complete_log_rpc::peering_finalizer_release_client;
                let retirement_client = finalizer_client(&boot_client, node, destination);
                assert!(run_recovery(&mut recovery_pass, &preparation_host, &boot_client).unwrap_err().retained_diagnostic_message().contains("bind Peering finalizer retirement connector"));
                let wrong_connector = preparation_host.clone()
                    .test_with_peering_finalizer_connectors([
                        finalizer_client(&boot_client, tls_member, destination),
                    ]).unwrap();
                assert!(run_recovery(&mut recovery_pass, &wrong_connector, &retirement_client).is_err());
                assert_eq!(recovery_pass.owner(pg_id).unwrap().qualified().release_observation(), Release::NotSent);
                assert!(recovery_pass.owner(pg_id).unwrap().retirement().is_none());
                assert_eq!(remote_reservations(), remote_before);

                let bucket_connector = || finalizer_client(&tls_client, tls_member, destination);
                assert!(matches!(
                    preparation_host.clone().test_with_peering_finalizer_connectors([bucket_connector(), bucket_connector()]),
                    Err(error) if error.retained_diagnostic_message().contains("duplicate node")
                ));
                let verifier = super::super::complete_log_rpc::peering_finalizer_connector_verifier(destination);
                let credential = super::super::complete_log_rpc::peering_finalizer_release_credential();
                let endpoints = vec![
                    (tls_member.as_u32(), tls_client.test_execution_endpoint().clone()),
                    (node.as_u32(), boot_client.test_execution_endpoint().clone()),
                ];
                let incompatible = super::super::complete_log_rpc::window_receiver_credential();
                assert!(matches!(
                    crate::node_client::PeeringFinalizerConnectors::prepare(incompatible, &verifier, destination, endpoints.clone(), topology()),
                    Err(error) if error.retained_diagnostic_message().contains("configured dedicated service credential")
                ));
                assert!(old_epoch < destination);
                // The manifest starts at the old epoch. The signer still uses
                // its configured topology generation; no epoch-specific signer
                // or endpoint replacement is provisioned for the destination.
                let directory = crate::node_client::PeeringFinalizerConnectors::prepare(
                    credential, &verifier, old_epoch, endpoints, topology(),
                ).unwrap();
                let mut release_host = preparation_host.clone();
                release_host.install_peering_finalizer_connectors(directory.clone()).unwrap();
                assert!(matches!(
                    release_host.install_peering_finalizer_connectors(directory),
                    Err(error) if error.retained_diagnostic_message().contains("already configured")
                ));
                assert!(dispatched.try_recv().is_err(), "provisioning must not contact a storage peer");
                assert_eq!(remote_reservations(), remote_before);
                assert_eq!(boot_state(), boot_before);
                drop(tls_worker);
                let (release_replied, release_replies) = std::sync::mpsc::channel();
                let release_progress = Arc::clone(&progress_hook);
                tls_peer.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringReplicaProgress {
                        release_progress(kind, frame);
                        return;
                    }
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringFinalizerRelease);
                    release_replied.send(crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap()).unwrap();
                }));
                let lose_release = |pass: &mut RetainedAppliedPeeringPass| std::thread::scope(|scope| {
                    let worker = scope.spawn(|| {
                        crate::storage_node_server::StorageNodeServer::test_lose_proof_release_reply();
                        tls_peer.accept_one().unwrap();
                    });
                    let result = run_recovery(pass, &release_host, &retirement_client);
                    worker.join().unwrap();
                    result
                });
                let lost = lose_release(&mut recovery_pass);
                assert!(lost.is_err());
                assert_eq!(recovery_pass.owner(pg_id).unwrap().qualified().release_observation(), Release::Unconfirmed);
                assert!(recovery_pass.owner(pg_id).unwrap().retirement().is_none());
                let lost_confirmation = release_replies.try_recv().unwrap();
                let released = remote_reservations();
                assert_eq!(released.0, remote_before.0.iter()
                    .filter(|record| !proof.matches_record(record)).cloned().collect::<Vec<_>>());
                assert_eq!(released.1, remote_before.1 + 1);
                assert!(expire_owner(&mut recovery_pass, selected_cutoff).unwrap_err().retained_diagnostic_message().contains("effect cutoff is outside the pass"));
                assert_eq!(recovery_pass.owner(pg_id).unwrap().qualified().release_observation(), Release::Unconfirmed);
                assert!(recovery_pass.owner(pg_id).unwrap().retirement().is_none());
                assert_eq!(remote_reservations(), released);
                assert!(release_replies.try_recv().is_err());
                assert!(lose_release(&mut recovery_pass).is_err());
                assert_eq!(release_replies.try_recv().unwrap(), lost_confirmation, "retry of the original owner preserves the exact release request");
                assert_eq!(remote_reservations(), released);
                assert_eq!(recovery_pass.owner(pg_id).unwrap().qualified().release_observation(), Release::Unconfirmed);

                // Lose the worker's entire volatile queue. The exact applied
                // slot and retained proof, not the old request nonce, justify
                // the new read-only preparation and idempotent release.
                drop(recovery_pass);
                let _tls_worker = application_sender::RunningReplica::start_concurrent(Arc::clone(&tls_peer), true);
                use crate::control_plane_raft_host::RetainedPeeringWorkerEvent as WorkerEvent;
                use std::ops::ControlFlow::{Break, Continue};
                let publish = |completed: std::sync::mpsc::Sender<WorkerEvent>, stop_after_resume| move |event| {
                    let stop = stop_after_resume && matches!(&event, WorkerEvent::Resumed(_));
                    if completed.send(event).is_err() || stop { Break(()) } else { Continue(()) }
                };
                let discover_one = |pass: &mut RetainedAppliedPeeringPass, host: &ControlPlaneRaftAuthorityHost| {
                    let [(visited, result)] = pass.discover_reported(host, deadline(), || true).unwrap().try_into().unwrap();
                    assert_eq!(visited, pg_id);
                    result
                };
                let wrong_object_host = preparation_host.clone().test_with_peering_finalizer_connectors([
                    bucket_connector(), finalizer_client(&tls_client, node, destination),
                ]).unwrap();
                let (completed, events) = std::sync::mpsc::channel();
                let crossed_worker = wrong_object_host.test_spawn_retained_peering_worker(
                    RetainedAppliedPeeringPass::default(), publish(completed, true),
                ).unwrap();
                assert!(matches!(events.recv_timeout(Duration::from_secs(4)).unwrap(),
                    WorkerEvent::Discovered(Ok(attempts))
                        if matches!(attempts.as_slice(), [(visited, Ok(Restart::RetainedAppliedOwner))] if *visited == pg_id)
                ));
                let WorkerEvent::Resumed(attempts) = events.recv_timeout(Duration::from_secs(4)).unwrap() else {
                    panic!("crossed connector was not exercised by the worker");
                };
                let [(visited, outcome)] = attempts.try_into().unwrap();
                assert_eq!(visited, pg_id);
                assert!(outcome.unwrap_err().retained_diagnostic_message().contains("bind configured Peering finalizer endpoint"));
                let crossed_pass = crossed_worker.stop_and_join();
                assert_eq!(crossed_pass.owner(pg_id).unwrap().qualified().release_observation(), Release::NotSent);
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert!(release_replies.try_recv().is_err());
                assert_eq!(remote_reservations(), released);
                assert_eq!(boot_state(), boot_before);

                let (completed, events) = std::sync::mpsc::channel();
                let release_worker = release_host.test_spawn_retained_peering_worker(
                    RetainedAppliedPeeringPass::default(), publish(completed, true),
                ).unwrap();
                let WorkerEvent::Discovered(attempts) = events.recv_timeout(Duration::from_secs(4)).unwrap() else {
                    panic!("worker attempted release before discovery");
                };
                let [(visited, outcome)] = attempts.unwrap().try_into().unwrap();
                assert_eq!(visited, pg_id);
                assert_eq!(outcome.unwrap(), Restart::RetainedAppliedOwner);
                let WorkerEvent::Resumed(attempts) = events.recv_timeout(Duration::from_secs(4)).unwrap() else {
                    panic!("worker did not resume its discovered owner");
                };
                let [(visited, outcome)] = attempts.try_into().unwrap();
                assert_eq!(visited, pg_id);
                assert_eq!(outcome.unwrap(), Progress::ReleaseConfirmed);
                let mut recovery_pass = release_worker.stop_and_join();
                assert!(events.try_recv().is_err());
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert!(recovery_pass.discover_reported(&release_host, deadline(), || true).unwrap().is_empty(),
                    "an already owned PG must not enter a new recovery attempt");
                assert!(dispatched.try_recv().is_err());
                assert_eq!(recovery_pass.owner(pg_id).unwrap().qualified().release_observation(), Release::Confirmed);
                assert!(recovery_pass.owner(pg_id).unwrap().retirement().is_none());
                let (selected_deadline, selected_cutoff) = recovery_pass.owner(pg_id).unwrap().test_effect_bounds();
                assert_eq!(boot_state(), boot_before);
                assert_eq!(remote_reservations(), released);
                assert!(expire_owner(&mut recovery_pass, selected_cutoff).is_err());
                assert_eq!(recovery_pass.owner(pg_id).unwrap().qualified().release_observation(), Release::Confirmed);
                assert!(recovery_pass.owner(pg_id).unwrap().retirement().is_none());
                let reconstructed_confirmation = release_replies.try_recv().unwrap();
                assert_ne!(reconstructed_confirmation, lost_confirmation, "a fresh qualification has new release correlation");
                assert_eq!(remote_reservations(), released, "the exact proof was released only once");
                assert_eq!(run_recovery(&mut recovery_pass, &release_host, &retirement_client).unwrap(), Progress::RetirementPrepared);
                let (retirement_bytes, retirement_deadline) = recovery_pass.owner(pg_id).unwrap().retirement().unwrap().test_view();
                let retirement_bytes = retirement_bytes.to_vec();
                let retirement = crate::storage_rpc::complete_peering_finalizer_retirement::Request::decode(&retirement_bytes).unwrap();
                assert_eq!(retirement_deadline, selected_deadline);
                assert_eq!(retirement.bucket_target, release_target);
                assert_eq!(retirement.release_sha256.as_slice(), &reconstructed_confirmation[6..]);
                retirement.require_release(proof, &topology()).unwrap();
                {
                    // Retirement should need only the fresh object section;
                    // no bucket lock or network work is part of the preview.
                    let _held_bucket = boot_storage.get_pg(bucket_pg.get()).unwrap();
                    booted.test_inspect_remote_finalizer_retirement(&retirement_bytes).unwrap();
                }
                let mut bad_digest = retirement;
                bad_digest.release_sha256[0] ^= 1;
                assert_eq!(booted.test_inspect_remote_finalizer_retirement(&bad_digest.encode().unwrap()).unwrap_err().code, Code::StaleShardLocation);
                let mut crossed_target = retirement;
                crossed_target.bucket_target.process = NonZeroU64::new(2).unwrap();
                let mut crossed_proof = proof.clone();
                crossed_proof.owner_token.push('x');
                for (mut crossed, selected_proof) in [(crossed_target, proof), (retirement, &crossed_proof)] {
                    // Rebuild validly correlated release material so each
                    // rejection isolates the independent durable check.
                    let prepare = crossed.preparation;
                    let reply = prepare.encode_response(crossed.bucket_target, selected_proof, &topology()).unwrap();
                    let evidence = prepare.decode_response(&reply, &topology()).unwrap();
                    let bytes = release::Request::from_evidence(evidence).encode(&topology()).unwrap();
                    crossed.release_sha256 = checksum::sha256::digest(&bytes);
                    crossed.require_release(selected_proof, &topology()).unwrap();
                    assert_eq!(booted.test_inspect_remote_finalizer_retirement(&crossed.encode().unwrap()).unwrap_err().code, Code::StaleShardLocation);
                }
                assert!(dispatched.try_recv().is_err());
                assert_eq!(boot_state(), boot_before);
                assert!(release_replies.try_recv().is_err(), "confirmed work must skip dispatch");
                assert_eq!(remote_reservations(), released);

                assert_eq!(preparation_status().last_log_id(), before_qualification.last_log_id());
                assert_eq!(std::fs::read(&preparation_artifact).ok(), preparation_checkpoint);
                assert_eq!(reservations(), original_reservations);
                assert_eq!(boot_state(), boot_before);
                assert_eq!(tls_state(), tls_before);

                booted.test_install_peering_selection_map(&boot_map).unwrap();
                for (member, peer, _, _) in &peers {
                    if *member != tls_member {
                        peer.test_install_peering_selection_map(&boot_map).unwrap();
                    }
                }
                tls_peer.test_install_peering_selection_map(&boot_map).unwrap();
                let finish = || booted.test_finish_startup_local_peering_successor(select_boot(), deadline());
                corrupt_cohort_reply.store(true, Ordering::SeqCst);
                let rejected = finish().unwrap_err();
                assert!(matches!(rejected, PeeringRestartResumeError::Inspection(
                    CompletePendingInspectionError::Store(StoreError::StorageRpc {
                        node_id,
                        operation: "inspect exact Peering replica progress",
                        failure: Code::PayloadDecode,
                        ..
                    })
                ) if node_id == tls_member.as_u32()), "{rejected:?}");
                assert!(!corrupt_cohort_reply.load(Ordering::SeqCst));
                assert_eq!(dispatched.try_iter().collect::<Vec<_>>(), order);
                assert_eq!(reservations(), original_reservations);
                assert_eq!(boot_state(), boot_before);

                // Switch back to the term-bearing remote-bucket projection.
                booted.test_install_peering_selection_map(&preparation_map).unwrap();
                let inspect_retirement_receipt = || {
                    let probe = remote_bucket.prepare_peering_abandonment_restart(pg_id, report, deadline()).unwrap();
                    boot_client.send_peering_retirement_probe(probe)
                };
                assert!(inspect_retirement_receipt().is_err(), "an applied successor is not a retirement receipt");
                let receipt_probe_host = ControlPlaneRaftAuthorityHost::new_for_test(runtime.handle().clone(), Arc::clone(&preparation_raft), true)
                    .unwrap().test_with_peering_receipt_reader(restart_receipt_reader.clone());
                let (missing, missing_replies) = std::sync::mpsc::channel();
                booted.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringRetirementInspect);
                    missing.send(crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap_err()).unwrap();
                }));
                let missing_receipt = receipt_probe_host.test_recover_reported_peering_retirement(pg_id, report, deadline(), || true).unwrap_err();
                let rejection = missing_replies.try_recv().unwrap_or_else(|_| panic!("receipt read did not reach the storage receiver: {missing_receipt:?}"));
                assert!(rejection.message.contains("inspect exact Peering terminal retirement receipt"), "{rejection:?}");
                assert_eq!(preparation_status().last_log_id(), before_qualification.last_log_id());
                let retirement_sql = |sql: &str| {
                    boot_storage.get_pg(pg_id.get()).unwrap().conn.execute_batch(sql).unwrap();
                };
                retirement_sql("CREATE TEMP TRIGGER fail_retirement_receipt BEFORE INSERT ON metadata_command_peering_retirements BEGIN SELECT RAISE(ABORT, 'injected retirement receipt failure'); END");
                let failure = booted.test_apply_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().retirement().unwrap()).unwrap_err();
                assert!(failure.message.contains("injected retirement receipt failure"), "{failure:?}");
                assert!(boot_storage.get_pg(pg_id.get()).unwrap().pending_metadata_command_route_references(node.as_u32()).unwrap().is_some());
                assert_eq!(boot_state().0, boot_before.0);
                retirement_sql("DROP TRIGGER fail_retirement_receipt");
                use crate::control_plane_raft_host::PeeringFinalizerRetirementObservation as Retire;
                assert!(run_recovery(&mut recovery_pass, &release_host, &boot_client).is_err());
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().observation(), Retire::NotSent);
                let (sent_reply, replies) = std::sync::mpsc::channel();
                let cross_reply = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let cross_next = Arc::clone(&cross_reply);
                let lose_reply = Arc::new(std::sync::atomic::AtomicBool::new(true));
                let lose_next = Arc::clone(&lose_reply);
                let (missing, missing_replies) = std::sync::mpsc::channel();
                booted.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringAbandonmentRestartInspect {
                        return;
                    }
                    if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringRetirementInspect {
                        missing.send(crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap_err()).unwrap();
                        return;
                    }
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringFinalizerRetire);
                    let reply = crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                    sent_reply.send(reply).unwrap();
                    if lose_next.swap(false, Ordering::SeqCst) {
                        crate::storage_node_server::StorageNodeServer::test_disconnect_after_finalizer_retirement();
                    }
                    if cross_next.swap(false, Ordering::SeqCst) {
                        // The response will be signed after the hook. The
                        // request transcript still matches, but PFTR does not.
                        *frame.payload.last_mut().unwrap() ^= 1;
                    }
                }));
                {
                    // Neither retirement nor replay can access the bucket PG.
                    let _held_bucket = boot_storage.get_pg(bucket_pg.get()).unwrap();
                    let (completed, events) = std::sync::mpsc::channel();
                    let retirement_worker = release_host.test_spawn_retained_peering_worker(
                        recovery_pass, publish(completed, true),
                    ).unwrap();
                    let WorkerEvent::Resumed(attempts) = events.recv_timeout(Duration::from_secs(4)).unwrap() else {
                        panic!("worker did not resume its prepared retirement");
                    };
                    let [(visited, result)] = attempts.try_into().unwrap();
                    assert_eq!(visited, pg_id);
                    recovery_pass = retirement_worker.stop_and_join();
                    assert!(result.is_err(), "a committed response lost to disconnect must not confirm");
                    assert!(!lose_reply.load(Ordering::SeqCst), "must lose a committed retirement reply");
                    assert!(events.try_recv().is_err());
                }
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().observation(), Retire::Unconfirmed);
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().test_view(), (&retirement_bytes[..], retirement_deadline));
                let first = replies.try_recv().unwrap();
                retirement.require_confirmation(&first).unwrap();
                assert!(release_replies.try_recv().is_err(), "retirement must not re-release the proof");
                tls_peer.set_response_frame_test_hook(progress_hook);
                assert!(dispatched.try_recv().is_err(), "object retirement must not dispatch to replicas");
                assert_eq!(reservations(), original_reservations);
                assert_eq!(remote_reservations(), released);
                let pg = boot_storage.get_pg(pg_id.get()).unwrap();
                assert_eq!(pg.metadata_command_replica_state().unwrap(), applied);
                assert!(pg.pending_metadata_command_route_references(node.as_u32()).unwrap().is_none());
                let receipt: Vec<u8> = pg.conn.query_row(
                    "SELECT successor_sha256 FROM metadata_command_peering_retirements WHERE singleton = 0",
                    [], |row| row.get(0),
                ).unwrap();
                assert_eq!(receipt, successor.command_sha256());
                let inspect_retired = |request| pg.inspect_retired_remote_finalizer_subject(
                    &topology(), request, deadline(), AdmittedRouteEffectFence::unbounded(destination),
                );
                assert_eq!(inspect_retired(retirement).unwrap(), RetiredRemoteFinalizerSubject::ExactRequest);
                let mut crossed_release = retirement;
                crossed_release.release_sha256[0] ^= 1;
                assert!(matches!(inspect_retired(crossed_release), Err(CompletePendingInspectionError::Store(
                    StoreError::RouteCapabilitySubjectMismatch { operation: "inspect retired remote Peering finalizer subject" }
                ))));
                let mut different_attempt = retirement;
                different_attempt.preparation.nonce[0] ^= 1;
                let reply = different_attempt.preparation.encode_response(different_attempt.bucket_target, proof, &topology()).unwrap();
                let evidence = different_attempt.preparation.decode_response(&reply, &topology()).unwrap();
                let bytes = release::Request::from_evidence(evidence).encode(&topology()).unwrap();
                different_attempt.release_sha256 = checksum::sha256::digest(&bytes);
                let different_attempt_bytes = different_attempt.encode().unwrap();
                assert_ne!(different_attempt_bytes, retirement_bytes);
                assert_eq!(inspect_retired(different_attempt).unwrap(), RetiredRemoteFinalizerSubject::DifferentRequest);
                drop(pg);
                let mut empty_pass = RetainedAppliedPeeringPass::default();
                retirement_sql("CREATE TEMP TABLE saved_restart_receipt AS SELECT * FROM metadata_command_peering_retirements;
                    DELETE FROM metadata_command_peering_retirements;");
                let absent = boot_state();
                assert!(discover_one(&mut empty_pass, &receipt_probe_host).is_err());
                assert!(missing_replies.try_recv().unwrap().message.contains("inspect exact Peering terminal retirement receipt"));
                assert_eq!(boot_state(), absent);
                assert_eq!(preparation_status().last_log_id(), before_qualification.last_log_id());
                retirement_sql("INSERT INTO metadata_command_peering_retirements SELECT * FROM saved_restart_receipt; DROP TABLE saved_restart_receipt;");
                assert!(empty_pass.owner(pg_id).is_none());
                assert!(dispatched.try_recv().is_err(), "an absent slot cannot authorize another preparation");
                // Keep the sender that actually lost its reply unconfirmed
                // through acknowledgement and receipt cleanup. A separate
                // holder exercises exact PFTR replay without changing it.
                let send_retirement = |holder: &mut _| release_host.test_relay_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().qualified(), holder, &retirement_client, || true);
                let mut retire = release_host.test_prepare_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().qualified()).unwrap();
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().test_view(), retire.test_view());
                let before_absent_preview = boot_state();
                // The first response was lost. A correctly signed but crossed
                // replay still cannot confirm or rewrite the receipt.
                cross_reply.store(true, Ordering::SeqCst);
                assert!(send_retirement(&mut retire).is_err());
                assert!(!cross_reply.load(Ordering::SeqCst));
                assert_eq!(replies.try_recv().unwrap(), first);
                assert_eq!(retire.observation(), Retire::Unconfirmed);
                assert_eq!(retire.test_view(), (&retirement_bytes[..], retirement_deadline));
                assert_eq!(boot_state(), before_absent_preview);
                send_retirement(&mut retire).unwrap();
                assert_eq!(retire.observation(), Retire::Confirmed);
                assert_eq!(replies.try_recv().unwrap(), first);
                assert!(!release_host.test_reconcile_remote_finalizer_retirement(&mut retire, deadline(), || true).unwrap(),
                    "a valid PFTR must not stand in for the committed acknowledgement");
                assert_eq!(retire.observation(), Retire::Confirmed);
                send_retirement(&mut retire).unwrap();
                assert!(replies.try_recv().is_err(), "confirmed retirement must not dispatch again");
                assert_eq!(booted.test_inspect_remote_finalizer_retirement(&retirement_bytes).unwrap_err().code, Code::StaleShardLocation);
                assert_eq!(booted.test_inspect_remote_finalizer_retirement(&different_attempt_bytes).unwrap_err().code, Code::StaleShardLocation);
                assert_eq!(boot_state(), before_absent_preview);
                retirement_sql("CREATE TEMP TABLE saved_finalizer_binding AS SELECT retirement_request_sha256 FROM metadata_command_peering_retirements;
                    UPDATE metadata_command_peering_retirements SET retirement_request_sha256 = NULL;");
                assert_eq!(booted.test_apply_remote_finalizer_retirement(&retire).unwrap_err().code, Code::StaleShardLocation);
                retirement_sql("UPDATE metadata_command_peering_retirements SET retirement_request_sha256 = (SELECT retirement_request_sha256 FROM saved_finalizer_binding);
                    DROP TABLE saved_finalizer_binding;");
                assert_eq!(tls_state(), tls_before);
                assert!(primary_only_replies.try_recv().is_err());
                assert!(cohort_replies.try_recv().is_err());

                let cancel_during_read = |holder: &mut _, reached: Arc<tokio::sync::Notify>, resume: Arc<tokio::sync::Barrier>| {
                    let running = std::sync::atomic::AtomicBool::new(true);
                    std::thread::scope(|threads| {
                        let cancel = threads.spawn(|| runtime.block_on(async {
                            tokio::time::timeout(Duration::from_secs(3), async {
                                reached.notified().await;
                                running.store(false, Ordering::SeqCst);
                                resume.wait().await;
                            }).await.expect("retirement must reach its paused Raft read");
                        }));
                        let result = release_host.test_relay_remote_finalizer_retirement(
                            recovery_pass.owner(pg_id).unwrap().qualified(), holder, &retirement_client, || running.load(Ordering::SeqCst),
                        );
                        cancel.join().unwrap();
                        let diagnostic = result.unwrap_err().retained_diagnostic_message();
                        assert!(diagnostic.contains("Peering finalizer retirement stopped"), "{diagnostic}");
                    });
                };

                // A cancelled retry must not report success, but cannot
                // erase its past confirmation or dispatch another RPC.
                let before_cancel = boot_state();
                let reached = Arc::new(tokio::sync::Notify::new());
                let resume = Arc::new(tokio::sync::Barrier::new(2));
                preparation_raft.set_observed_linearized_read_gate_for_test(Arc::clone(&resume), Some(Arc::clone(&reached)));
                cancel_during_read(&mut retire, reached, resume);
                assert_eq!(retire.observation(), Retire::Confirmed);
                assert!(replies.try_recv().is_err());

                // Arm the gate from the signed replay's response hook so
                // only the post-RPC revalidation can consume it.
                let mut cancelled = release_host.test_prepare_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().qualified()).unwrap();
                let reached = Arc::new(tokio::sync::Notify::new());
                let resume = Arc::new(tokio::sync::Barrier::new(2));
                let (sent, cancelled_replies) = std::sync::mpsc::channel();
                let raft = Arc::clone(&preparation_raft);
                let hook_reached = Arc::clone(&reached);
                let hook_resume = Arc::clone(&resume);
                booted.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringFinalizerRetire);
                    raft.set_observed_linearized_read_gate_for_test(Arc::clone(&hook_resume), Some(Arc::clone(&hook_reached)));
                    sent.send(crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap()).unwrap();
                }));
                cancel_during_read(&mut cancelled, reached, resume);
                assert_eq!(cancelled_replies.try_recv().unwrap(), first);
                assert_eq!(cancelled.observation(), Retire::Unconfirmed);
                assert_eq!(cancelled.test_view(), (&retirement_bytes[..], retirement_deadline));
                assert_eq!(boot_state(), before_cancel);

                // A fresh sender observation for these same immutable bytes
                // cannot become Confirmed if the authority loses its term
                // after the exact replay has been processed by the receiver.
                let mut demoted = release_host.test_prepare_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().qualified()).unwrap();
                let (replayed, replayed_replies) = std::sync::mpsc::channel();
                booted.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringFinalizerRetire);
                    replayed.send(crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap()).unwrap();
                }));
                let demotion_reply = std::cell::RefCell::new(None);
                let result = release_host.test_relay_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().qualified(), &mut demoted, &retirement_client, || {
                    if let Ok(reply) = replayed_replies.try_recv() {
                        assert!(demotion_reply.replace(Some(reply)).is_none());
                        assert!(runtime.block_on(preparation_raft.force_step_down_for_test(2)).unwrap());
                    }
                    true
                });
                assert_eq!(demotion_reply.into_inner(), Some(first));
                assert_eq!(demoted.observation(), Retire::Unconfirmed);
                assert!(matches!(result, Err(crate::control_plane::ControlPlaneError::AuthorityNotServing
                    | crate::control_plane::ControlPlaneError::OpenRaftOperation {
                        kind: crate::control_plane::ControlPlaneRaftOperationErrorKind::ForwardToLeader, ..
                    })));
                assert!(release_host.test_prepare_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().qualified()).is_err());

                // Give the bucket receiver a full projection in which it
                // is outside both object acting sets, while retaining its
                // exact historical bucket route.
                assert!(tls_peer.test_has_object_peering_projection(pg_id, report));
                let mut outside = remote_bucket.clone();
                outside.test_remove_peering_object_replica(pg_id, old_epoch, tls_member);
                let now = crate::clock::current_time_millis();
                let outside_map = outside.runtime_map_with_freshness_proof(now,
                    crate::control_plane::RuntimeMapFreshnessProof::ReadIndex {
                        authority_incarnation: outside.authority_incarnation(),
                        read_index: crate::control_plane_command::ControlPlaneLogId::new(2, 6).unwrap(),
                        issued_at_ms: now,
                    },
                ).unwrap();
                let object = outside_map.pg_routes().iter().find(|route| route.pg_id() == pg_id).unwrap();
                let historical = outside_map.historical_pg_routes().iter().find(|route|
                    route.pg_id() == pg_id && route.cluster_epoch() == old_epoch).unwrap();
                assert!(!object.acting_set().contains(&tls_member));
                assert!(!historical.acting_set().contains(&tls_member));
                assert_eq!(historical.acting_set(), object.acting_set());
                let cohort = crate::control_plane::peering_primary_cohort_sha256(object.acting_set().iter().map(|&member| {
                    let entry = outside_map.nodes().iter().find(|entry| entry.node_id() == member).unwrap();
                    (member, entry.node_incarnation(), entry.endpoint())
                }));
                let mut outside_prepare = prepare_request;
                outside_prepare.applied.authority = outside.authority_incarnation();
                outside_prepare.applied.cohort = cohort;
                let mut route = outside_prepare.applied.restart.route();
                route.deadline = StorageRpcOperationDeadline::from_instant(deadline());
                outside_prepare.applied.restart = wire::Request::new(route, report).unwrap();
                outside_prepare.applied.issued_at_ms = now;
                let outside_reply = outside_prepare.encode_response(release_target, proof, &topology()).unwrap();
                let outside_evidence = outside_prepare.decode_response(&outside_reply, &topology()).unwrap();
                let outside_payload = release::Request::from_evidence(outside_evidence).encode(&topology()).unwrap();
                let outside_config = tls_peer.test_install_peering_selection_map(&outside_map).unwrap();
                assert!(!tls_peer.test_has_object_peering_projection(pg_id, report));
                tls_peer.test_inspect_remote_finalizer_release_admission(&outside_payload, || {}).unwrap();
                assert_eq!(tls_peer.test_inspect_remote_finalizer_release_admission(&release_payload, || {
                    panic!("old object cohort must not reach the bucket lock");
                }).unwrap_err().code, Code::StaleShardLocation);
                tls_peer.install_control_plane_runtime_config(outside_config).unwrap();
                assert_eq!(tls_peer.test_inspect_remote_finalizer_release_admission(&outside_payload, || {
                    panic!("bare config must not reach the bucket lock");
                }).unwrap_err().code, Code::StaleShardLocation);
                assert_eq!(remote_reservations(), released);
                assert_eq!(tls_state(), tls_before);
                assert!(dispatched.try_recv().is_err());

                // The local effect fixture consumes the admitted request.
                // A coherently encoded but crossed owner token must not
                // delete the reservation at the same key.
                tls_peer.test_install_peering_selection_map(&outside_map).unwrap();
                let mut crossed_proof = proof.clone();
                crossed_proof.reservation_id = released.0[0].reservation_id.clone();
                crossed_proof.owner_token.push('x');
                let crossed_reply = outside_prepare.encode_response(release_target, &crossed_proof, &topology()).unwrap();
                let crossed_evidence = outside_prepare.decode_response(&crossed_reply, &topology()).unwrap();
                let crossed_payload = release::Request::from_evidence(crossed_evidence).encode(&topology()).unwrap();
                let error = tls_peer.test_apply_remote_finalizer_release(&crossed_payload).unwrap_err();
                assert_eq!(error.code, Code::BucketWriteReservationConflict);
                assert!(!error.message.contains(&crossed_proof.owner_token));
                expire_at_sql(&outside_payload, outside_prepare.applied.restart.route().deadline.portable_wall_valid_until_ms);
                assert_eq!(remote_reservations(), released);
                assert_eq!(tls_state(), tls_before);
                assert!(dispatched.try_recv().is_err());

                // The durable object receipt, not the former issuer's
                // in-memory confirmation, is the input to acknowledgement.
                // Use an independent serving authority over the same retained
                // report after the issuer above has stepped down.
                use crate::control_plane::PeeringRetirementReceiptQuery;
                let exact = PeeringRetirementReceiptQuery {
                    pg: pg_id,
                    source: report,
                    successor: retirement.preparation.applied.successor,
                    prefix: retirement.preparation.applied.prefix,
                };
                let acknowledgement_artifact = boot_dir.path().join("remote-retirement-acknowledgement.state");
                let acknowledgement_raft = Arc::new(runtime.block_on(
                    crate::control_plane_raft::ControlPlaneRaftAuthority::test_seeded_peering_retirement_authority(
                        remote_bucket.clone(), &acknowledgement_artifact,
                    ),
                ).unwrap());
                let before_ack = runtime.block_on(async {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        loop {
                            let status = acknowledgement_raft.status().await.unwrap();
                            if status.linearized_authority_serving() {
                                return status.last_log_id().unwrap();
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }).await.unwrap()
                });
                let mut acknowledgement_host = ControlPlaneRaftAuthorityHost::new_for_test(
                    runtime.handle().clone(), Arc::clone(&acknowledgement_raft), true,
                ).unwrap().test_with_peering_receipt_reader(restart_receipt_reader);
                use crate::node_runtime::server::{PeeringMarkerCompletionClear, PeeringMarkerDeletion, PeeringReceiptRemoval, PeeringReceiptRetirementError, PeeringRetirementResume, PeeringRetirementWork};
                let discover_receipt = || booted.test_discover_peering_retirement_work(pg_id, deadline()).unwrap();
                let resume_receipt = |host: &mut ControlPlaneRaftAuthorityHost| {
                    crate::control_plane::test_with_peering_retirement_authority_socket(
                        host, &receipt_socket, node.as_u32(),
                        || {
                            let pg = boot_storage.get_pg_until(pg_id.get(), Instant::now() + Duration::from_secs(1)).unwrap();
                            assert!(pg.conn.is_autocommit(), "no object transaction may span the acknowledgement RPC");
                        },
                        || booted.test_resume_peering_retirement_once(pg_id, deadline(), crate::clock::current_time_millis() + 2_000),
                    )
                };
                let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let observed_reads = Arc::clone(&receipt_reads);
                booted.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if kind == crate::storage_rpc::StorageRpcMessageKind::StagingPeeringAbandonmentRestartInspect {
                        return;
                    }
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringRetirementInspect);
                    let payload = crate::storage_rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                    assert!(payload.starts_with(b"PTRR"));
                    observed_reads.fetch_add(1, Ordering::SeqCst);
                }));
                let before_ack_object = boot_state();
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().observation(), Retire::Unconfirmed);
                let [(visited, unresolved)] = recovery_pass.run::<&crate::node_runtime::clients::UnixStorageNodeClient>(
                    &acknowledgement_host, |_, _, _| Err(crate::control_plane::ControlPlaneError::rpc_protocol("fixture has no object connector")), deadline(), || true,
                ).try_into().unwrap();
                assert_eq!(visited, pg_id);
                assert!(unresolved.is_err(), "no acknowledgement or object connector");
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().observation(), Retire::Unconfirmed);
                assert_eq!(discover_receipt(), Some(PeeringRetirementWork::RetirementReceipt(exact)));
                assert!(!acknowledgement_host.peering_retirement_acknowledged(exact, 1).unwrap());
                assert!(matches!(resume_receipt(&mut acknowledgement_host),
                    Err(PeeringReceiptRetirementError::Authority(error))
                        if error.retained_diagnostic_message().contains("no exact committed retirement acknowledgement")
                ));
                assert_eq!(discover_receipt(), Some(PeeringRetirementWork::RetirementReceipt(exact)));
                assert_eq!(boot_state(), before_ack_object);
                let cancelled = acknowledgement_host.test_recover_reported_peering_retirement(pg_id, report, deadline(), || receipt_reads.load(Ordering::SeqCst) == 0).unwrap_err();
                assert!(cancelled.retained_diagnostic_message().contains("receipt recovery stopped or expired"));
                assert_eq!(receipt_reads.load(Ordering::SeqCst), 1);
                assert_eq!(runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id(), Some(before_ack));
                assert_eq!(boot_state(), before_ack_object);
                assert!(!acknowledgement_host.peering_retirement_acknowledged(exact, 1).unwrap());

                // Poll the actual submission while holding its serialization
                // lock. Cancellation happens after the submission has waited,
                // not while the receipt RPC is still returning.
                let observation = inspect_retirement_receipt().unwrap();
                let stopped = runtime.block_on(async {
                    let gate = acknowledgement_raft.test_hold_peering_retirement_serialization().await;
                    let running = std::cell::Cell::new(true);
                    let mut submission = std::pin::pin!(acknowledgement_raft.test_submit_peering_retirement_with_clock(
                        observation, |_, _| Ok(crate::clock::current_time_millis()), || running.get(),
                    ));
                    std::future::poll_fn(|cx| {
                        assert!(std::future::Future::poll(submission.as_mut(), cx).is_pending());
                        std::task::Poll::Ready(())
                    }).await;
                    running.set(false);
                    drop(gate);
                    submission.await
                }).unwrap_err();
                assert!(stopped.retained_diagnostic_message().contains("retirement proposal stopped before dispatch"));
                assert_eq!(runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id(), Some(before_ack));
                assert!(!acknowledgement_artifact.exists());
                assert_eq!(boot_state(), before_ack_object);

                // Cancellation at the last proposal-time sample must also
                // work; a check just after the serialization wait is not enough.
                let running = std::cell::Cell::new(true);
                let mut clock_reads = 0;
                let stopped = runtime.block_on(acknowledgement_raft.test_submit_peering_retirement_with_clock(
                    inspect_retirement_receipt().unwrap(), |_, _| {
                        clock_reads += 1;
                        if clock_reads == 2 { running.set(false); }
                        Ok(crate::clock::current_time_millis())
                    }, || running.get(),
                )).unwrap_err();
                assert_eq!(clock_reads, 2);
                assert!(stopped.retained_diagnostic_message().contains("retirement proposal stopped before dispatch"));
                assert_eq!(runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id(), Some(before_ack));
                assert!(!acknowledgement_artifact.exists());
                assert_eq!(boot_state(), before_ack_object);
                let (completed, events) = std::sync::mpsc::channel();
                let worker = acknowledgement_host.test_spawn_retained_peering_worker(
                    empty_pass, publish(completed, false),
                ).unwrap();
                let WorkerEvent::Discovered(attempts) = events.recv_timeout(Duration::from_secs(3)).unwrap() else {
                    panic!("receipt-only worker tried to resume an owner");
                };
                let [(visited, outcome)] = attempts.unwrap().try_into().unwrap();
                assert_eq!(visited, pg_id);
                assert_eq!(outcome.unwrap(), Restart::AcknowledgedRetirement);
                assert!(worker.stop_and_join().owner(pg_id).is_none());
                assert!(events.try_recv().is_err());
                assert_eq!(receipt_reads.load(Ordering::SeqCst), 4);
                let after_ack = runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id().unwrap();
                assert_eq!(after_ack.index(), before_ack.index() + 1);
                assert!(acknowledgement_host.peering_retirement_acknowledged(exact, 1).unwrap());
                let checkpoint = crate::control_plane_raft::ControlPlaneRaftAuthority::test_read_checkpoint_snapshot(&acknowledgement_artifact);
                assert!(checkpoint.acknowledges_peering_retirement(exact));
                assert!(checkpoint.pending_metadata_command_recoveries().tasks().is_empty());
                let artifact = std::fs::read(&acknowledgement_artifact).unwrap();
                assert!(RetainedAppliedPeeringPass::default().discover_reported(&acknowledgement_host, deadline(), || true).unwrap().is_empty());

                // The primary has not consumed the acknowledged receipt yet.
                // Its repeated signed read may succeed, but cannot append a
                // second acknowledgement after the recovery anchor is gone.
                assert!(acknowledgement_host.test_recover_reported_peering_retirement(pg_id, report, deadline(), || true).is_err());
                assert_eq!(receipt_reads.load(Ordering::SeqCst), 4, "recovery must not read storage without a current recovery anchor");
                assert!(acknowledgement_host.acknowledge_peering_retirement(inspect_retirement_receipt().unwrap()).is_err());
                assert_eq!(receipt_reads.load(Ordering::SeqCst), 5);
                assert_eq!(runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id(), Some(after_ack));
                assert_eq!(std::fs::read(&acknowledgement_artifact).unwrap(), artifact);
                assert_eq!(boot_state(), before_ack_object);

                // The worker may now atomically replace the request-bound
                // receipt with its exact removal marker. A failure between
                // those writes must leave the original binding intact.
                retirement_sql("CREATE TEMP TRIGGER fail_bound_receipt_removal BEFORE DELETE ON metadata_command_peering_retirements BEGIN SELECT RAISE(ABORT, 'injected bound receipt removal failure'); END");
                let error = resume_receipt(&mut acknowledgement_host).unwrap_err();
                assert!(matches!(error, PeeringReceiptRetirementError::Local(error) if error.message.contains("injected bound receipt removal failure")));
                assert_eq!(discover_receipt(), Some(PeeringRetirementWork::RetirementReceipt(exact)));
                {
                    let pg = boot_storage.get_pg(pg_id.get()).unwrap();
                    assert_eq!(pg.inspect_retired_remote_finalizer_subject(
                        &topology(), retirement, deadline(), AdmittedRouteEffectFence::unbounded(destination),
                    ).unwrap(), RetiredRemoteFinalizerSubject::ExactRequest);
                    assert_eq!(pg.test_peering_receipt_removal_matches(exact).unwrap(), None);
                }
                retirement_sql("DROP TRIGGER fail_bound_receipt_removal");
                let before_removal = boot_state();
                assert_eq!(resume_receipt(&mut acknowledgement_host).unwrap(),
                    PeeringRetirementResume::ReceiptRemoval(PeeringReceiptRemoval::Removed));
                assert_eq!(discover_receipt(), Some(PeeringRetirementWork::RemovalMarker(exact)));
                assert_eq!(boot_state(), (before_removal.0, before_removal.1 + 2));
                assert_eq!(boot_storage.get_pg(pg_id.get()).unwrap().test_peering_receipt_removal_matches(exact).unwrap(), Some(true));
                let removed = boot_state();
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().observation(), Retire::Unconfirmed);
                assert_eq!(recovery_pass.owner(pg_id).unwrap().retirement().unwrap().test_view(), (&retirement_bytes[..], retirement_deadline));
                assert!(Instant::now() < retirement_deadline);
                assert!(crate::clock::current_time_millis() < retirement.preparation.applied.restart.route().deadline.portable_wall_valid_until_ms);
                assert_eq!(booted.test_apply_remote_finalizer_retirement(recovery_pass.owner(pg_id).unwrap().retirement().unwrap()).unwrap_err().code, Code::StaleShardLocation);
                let applied = retirement.preparation.applied;
                let mut crossed_cohort = applied.cohort;
                crossed_cohort[0] ^= 1;
                assert!(!checkpoint.reconcile_peering_retirement_acknowledgement(exact, applied.authority, crossed_cohort).unwrap());
                let id = exact.successor;
                let mut crossed_digest = id.command_sha256();
                crossed_digest[0] ^= 1;
                let crossed = PeeringRetirementReceiptQuery {
                    successor: PendingMetadataCommandObservation::new(id.cluster_epoch(), NonZeroU64::new(id.log_index()).unwrap(), id.command_checksum(), crossed_digest),
                    ..exact
                };
                assert!(!checkpoint.reconcile_peering_retirement_acknowledgement(crossed, applied.authority, applied.cohort).unwrap());
                // No pending report, original authority, or object connector
                // is needed to reconcile the retained owner after cleanup.
                assert!(recovery_pass.run(&acknowledgement_host, no_connector, deadline(), || false).is_empty());
                assert!(recovery_pass.owner(pg_id).is_some());
                let (completed, events) = std::sync::mpsc::channel();
                let worker = acknowledgement_host.test_spawn_retained_peering_worker(
                    recovery_pass, publish(completed, false),
                ).unwrap();
                for expected in [Progress::Retired(Retire::Acknowledged), Progress::HandedOff] {
                    let WorkerEvent::Resumed(attempts) = events.recv_timeout(Duration::from_secs(3)).unwrap() else {
                        panic!("retained worker did not resume its owner");
                    };
                    let [(visited, outcome)] = attempts.try_into().unwrap();
                    assert_eq!(visited, pg_id);
                    assert_eq!(outcome.unwrap(), expected);
                    if expected == Progress::Retired(Retire::Acknowledged) {
                        let WorkerEvent::Discovered(attempts) = events.recv_timeout(Duration::from_secs(3)).unwrap() else {
                            panic!("retained worker missed its initial discovery scan");
                        };
                        assert!(attempts.unwrap().is_empty(), "the acknowledged report is gone");
                    }
                }
                assert!(worker.stop_and_join().owner(pg_id).is_none());
                assert!(events.try_recv().is_err(), "the handed-off owner was visited again");
                assert_eq!(boot_state(), removed, "reconciling a Raft acknowledgement must not mutate the object PG");
                assert_eq!(receipt_reads.load(Ordering::SeqCst), 5, "reconciliation does not read or replay the storage receipt");
                assert!(matches!(resume_receipt(&mut acknowledgement_host),
                    Err(PeeringReceiptRetirementError::Authority(error))
                        if error.retained_diagnostic_message().contains("no exact committed marker deletion authorization")
                ));
                assert_eq!(boot_state(), removed);
                assert_eq!(runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id(), Some(after_ack));
                assert_eq!(std::fs::read(&acknowledgement_artifact).unwrap(), artifact);
                assert_eq!(reservations(), original_reservations);
                assert_eq!(remote_reservations(), released);
                assert!(dispatched.try_recv().is_err());

                // Finish the signed retirement through the real authority
                // and storage worker passes. Each pass owns one transition;
                // neither passive discovery nor an absent row authorizes one.
                let completion_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let observed_reads = Arc::clone(&completion_reads);
                booted.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    assert_eq!(kind, crate::storage_rpc::StorageRpcMessageKind::StagingPeeringReceiptRemovalInspect);
                    observed_reads.fetch_add(1, Ordering::SeqCst);
                }));
                let mut authority_cursor = crate::control_plane_raft_host::PeeringRetirementAuthorityCursor::default();
                let authority_pass = |host: &ControlPlaneRaftAuthorityHost, cursor: &mut _| {
                    let [(visited, result)] = host.run_peering_retirement_authority_pass(cursor, deadline(), || true).unwrap().try_into().unwrap();
                    assert_eq!(visited, pg_id);
                    result
                };
                authority_pass(&acknowledgement_host, &mut authority_cursor).unwrap();
                assert_eq!(completion_reads.load(Ordering::SeqCst), 1);
                let after_prune = runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id().unwrap();
                assert_eq!(after_prune.index(), after_ack.index() + 1);
                assert_eq!(discover_receipt(), Some(PeeringRetirementWork::RemovalMarker(exact)));
                assert_eq!(boot_state(), removed);
                let pruned = crate::control_plane_raft::ControlPlaneRaftAuthority::test_read_checkpoint_snapshot(&acknowledgement_artifact);
                let work = pruned.peering_retirement_authority_work(None, 2);
                let [crate::control_plane::PeeringRetirementAuthorityWork::Complete(receipt, prune_digest)] = work.as_slice() else {
                    panic!("expected exactly one committed marker deletion authorization: {work:?}");
                };
                assert_eq!(*receipt, exact);
                let prune_digest = *prune_digest;

                assert!(authority_pass(&acknowledgement_host, &mut authority_cursor).is_err(), "an active removal marker is not deletion evidence");
                assert_eq!(completion_reads.load(Ordering::SeqCst), 2);
                assert_eq!(runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id(), Some(after_prune));
                assert_eq!(boot_state(), removed);
                assert_eq!(resume_receipt(&mut acknowledgement_host).unwrap(),
                    PeeringRetirementResume::MarkerDeletion(PeeringMarkerDeletion::Deleted));
                let deleted = boot_state();
                assert_eq!(deleted, (removed.0, removed.1 + 1));
                assert_eq!(discover_receipt(), Some(PeeringRetirementWork::DeletionReceipt(exact, prune_digest)));
                assert!(matches!(resume_receipt(&mut acknowledgement_host),
                    Err(PeeringReceiptRetirementError::Authority(error))
                        if error.retained_diagnostic_message().contains("no exact durable marker completion")
                ));
                assert_eq!(boot_state(), deleted);
                authority_pass(&acknowledgement_host, &mut authority_cursor).unwrap();
                assert_eq!(completion_reads.load(Ordering::SeqCst), 3);
                let after_completion = runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id().unwrap();
                assert_eq!(after_completion.index(), after_prune.index() + 1);
                let completed = crate::control_plane_raft::ControlPlaneRaftAuthority::test_read_checkpoint_snapshot(&acknowledgement_artifact);
                assert!(completed.has_exact_peering_marker_completion(exact, prune_digest));
                assert!(completed.peering_retirement_authority_work(None, 2).is_empty());
                assert_eq!(boot_state(), deleted);
                assert_eq!(resume_receipt(&mut acknowledgement_host).unwrap(),
                    PeeringRetirementResume::CompletionClear(PeeringMarkerCompletionClear::Cleared));
                assert_eq!(discover_receipt(), None);
                assert_eq!(boot_state(), (deleted.0, deleted.1 + 1));
                assert_eq!(booted.test_resume_peering_retirement_once(pg_id, deadline(), crate::clock::current_time_millis() + 2_000).unwrap(), PeeringRetirementResume::Idle);
                assert!(acknowledgement_host.run_peering_retirement_authority_pass(&mut authority_cursor, deadline(), || true).unwrap().is_empty());
                assert_eq!(runtime.block_on(acknowledgement_raft.status()).unwrap().last_log_id(), Some(after_completion));
                assert_eq!(completion_reads.load(Ordering::SeqCst), 3);
                assert_eq!(reservations(), original_reservations);
                assert_eq!(remote_reservations(), released);
                assert!(dispatched.try_recv().is_err());

                for (member, peer, _, _) in &peers {
                    if *member != tls_member {
                        peer.test_install_peering_selection_map(&peer_map).unwrap();
                    }
                }
                assert_eq!((state(), replica_state()), before);
            }
            peers[0]
                .1
                .set_response_frame_test_hook(Arc::new(|kind, frame| {
                    assert_eq!(
                        kind,
                        crate::storage_rpc::StorageRpcMessageKind::StagingPeeringReplicaProgress
                    );
                    *frame.payload.last_mut().unwrap() ^= 1;
                }));
            collect(&applied_authority, None);
            select(&applied_authority)
        });

        let historical_bytes = {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            pg.conn.query_row(
                "SELECT command_bytes FROM metadata_command_log WHERE cluster_epoch = ?1 AND log_index = ?2",
                rusqlite::params![old_epoch.get() as i64, report.pending().log_index() as i64],
                |row| row.get::<_, Vec<u8>>(0),
            ).unwrap()
        };
        let replace_history = |bytes: &[u8]| {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            assert_eq!(pg.conn.execute(
                "UPDATE metadata_command_log SET command_bytes = ?3 WHERE cluster_epoch = ?1 AND log_index = ?2",
                rusqlite::params![old_epoch.get() as i64, report.pending().log_index() as i64, bytes],
            ).unwrap(), 1);
        };
        let mut damaged = historical_bytes.clone();
        *damaged.last_mut().unwrap() ^= 1;
        replace_history(&damaged);
        let damaged = state();
        assert!(
            server.control_plane_heartbeat(1, 1_000).is_err(),
            "heartbeat cannot project from an unauthenticated historical tombstone"
        );
        assert_eq!(state(), damaged);
        replace_history(&historical_bytes);
        assert_eq!(heartbeat_pg(), applied_heartbeat);

        let before = state();
        let authority =
            crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
                request,
                &client.test_execution_endpoint().advertised_endpoint(),
                applied_heartbeat,
                &topology(),
                None,
            );
        let probe = authority
            .prepare_peering_abandonment_restart(pg_id, report, deadline())
            .unwrap();
        let reply = client.send_peering_abandonment_restart(probe).unwrap();
        let crate::control_plane::PeeringAbandonmentRestartDiscovery::Successor(task) = authority
            .qualify_peering_abandonment_restart(reply)
            .unwrap()
        else {
            panic!("authenticated report must qualify the applied successor");
        };
        assert_eq!(task.successor_for_test(), successor);
        let crossed = crate::control_plane::ClusterControlSnapshot::test_peering_restart_authority(
            request,
            "/wrong/restart/endpoint.sock",
            applied_heartbeat,
            &topology(),
            None,
        );
        let probe = crossed
            .prepare_peering_abandonment_restart(pg_id, report, deadline())
            .unwrap();
        assert!(matches!(
            client.send_peering_abandonment_restart(probe),
            Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "authenticated Peering abandonment restart inspection",
            })
        ));

        let mut sha = report.pending().command_sha256();
        sha[0] ^= 1;
        let crossed_report = PendingMetadataCommandRecovery::new(
            node,
            PendingMetadataCommandObservation::new(
                old_epoch,
                NonZeroU64::new(report.pending().log_index()).unwrap(),
                report.pending().command_checksum(),
                sha,
            ),
        );
        let mut crossed_topology = route;
        crossed_topology.topology[0] ^= 1;
        let mut expired = route;
        expired.deadline.portable_wall_valid_until_ms = 1;
        for (crossed, code) in [
            (
                wire::Request::new(route, crossed_report).unwrap(),
                Code::StaleShardLocation,
            ),
            (
                wire::Request::new(crossed_topology, report).unwrap(),
                Code::StaleShardLocation,
            ),
            (
                wire::Request::new(expired, report).unwrap(),
                Code::StaleShardLocation,
            ),
        ] {
            let error = client
                .test_peering_restart_request_until(crossed.encode(), deadline())
                .unwrap()
                .unwrap_err();
            assert_eq!(error.code, code, "{error:?}");
        }
        assert_eq!(state(), before);

        // Removing the exact, applied slot (and its indexes) leaves a valid
        // destination prefix but no evidence that retirement was authorized.
        {
            let pg = storage.get_pg(pg_id.get()).unwrap();
            let prefix = pg.metadata_command_replica_state().unwrap();
            assert_eq!(prefix.cluster_epoch, destination);
            assert_eq!(prefix.applied_log_index, 1);
            assert_eq!(
                pg.conn
                    .execute("DELETE FROM metadata_command_pending_slot", [])
                    .unwrap(),
                1
            );
            assert_eq!(pg.metadata_command_replica_state().unwrap(), prefix);
        }
        reject_missing_slot();
        if let Some(selected) = applied_selection {
            reject_admission(
                selected,
                deadline(),
                Some("match selected Peering abandonment successor to durable slot"),
            );
        }
    }
}
