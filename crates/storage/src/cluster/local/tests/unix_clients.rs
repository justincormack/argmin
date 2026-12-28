// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::cluster::request_ops;
use crate::control_plane::{PendingMetadataCommandObservation, PendingMetadataCommandRecovery};
use crate::control_plane_auth::{
    ControlPlaneAuthPrincipal, ControlPlaneScopedCredential, ControlPlaneScopedCredentialInput,
    ControlPlaneScopedCredentialStore,
};
use crate::node_client::{
    ObjectPayloadLeaseKind, ObjectPayloadLeaseRoute, PlacedShardRoute, RetainedPlacedShardRoute,
    RetainedShardAckRoute, ShardAckRoute,
};
use crate::node_runtime::payload_placement::PayloadPlacementInput;
use crate::storage_node_server::PreparedStorageNodeServer;
use crate::storage_rpc::StorageRpcErrorCode;
use crate::types::{
    AdmittedRouteEffectFence, PlacedSegmentShardRepairClaimAcquire,
    PlacedSegmentShardRepairClaimRecord, PlacedSegmentShardRepairRecord,
};
use crate::{
    ObjectPayloadReclaimKind, PlacedSegmentShardBackfillClaimAcquire,
    PlacedSegmentShardBackfillClaimRecord, PlacedSegmentShardBackfillRecord,
    PlacedSegmentShardBackfillWorkItem,
};

#[test]
fn unix_direct_put_reservation_rejects_unavailable_captured_placement_before_remote_mutation() {
    let (_serial, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let epoch = ClusterEpoch::INITIAL;
    let ec = EcShape { k: 1, m: 0 };
    let pg_ids = (0..8).collect::<Vec<_>>();
    let socket = tmp.path().join("sockets/reservation.sock");
    private_socket_dir(socket.parent().unwrap());
    let config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: epoch,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: tmp.path().join("remote"),
        default_ec_shape: ec,
        pg_ids: pg_ids.clone(),
        socket_path: socket.clone(),
        pg_routes: pg_ids
            .iter()
            .map(|&pg_id| StorageNodePgRoute {
                pg_id,
                cluster_epoch: epoch,
                state: PgState::Active,
                primary_node_id: node_id,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: vec![node_id],
            })
            .collect(),
        pending_metadata_command_recoveries: vec![],
        historical_pg_routes: vec![],
    };
    let server = StorageNodeServer::bind(config).unwrap();
    let remote = server.test_storage_node();
    let _server = spawn_storage_node_server(server);
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("frontend"),
        )],
        &pg_ids,
        ec,
    )
    .unwrap();
    map.install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
        node_id,
        socket.clone(),
    )])
    .unwrap();
    map.install_unix_object_generation_metadata_clients([
        LocalUnixObjectGenerationMetadataNodeClientConfig::new(node_id, socket),
    ])
    .unwrap();
    let bucket = crate::tests::bucket_name("unix-reservation-placement");
    let key = (0..1000)
        .map(|n| crate::tests::object_key(format!("key-{n}")))
        .find(|key| {
            map.object_generation_segment_data_pg(&bucket, key, GenerationId::MIN, 0)
                .get()
                != map.pg_topology().object_pg_for(&bucket, key)
        })
        .unwrap();
    let object_pg = map.pg_topology().object_pg_for(&bucket, &key);
    let data_pg = map
        .object_generation_segment_data_pg(&bucket, &key, GenerationId::MIN, 0)
        .get();
    assert_ne!(object_pg, data_pg);
    let healthy_map = Arc::new(map);
    let healthy = StorageCluster::from_static_local_map(healthy_map.clone()).unwrap();
    let restricted_map = healthy_map
        .test_clone_with_pg_routes(
            epoch,
            healthy_map.pg_routes.values().map(|route| {
                PgRouteSnapshot::reconstructed(
                    epoch,
                    route.pg_id(),
                    route.primary_node_id(),
                    route.acting_set().to_vec(),
                    if route.pg_id().get() == data_pg {
                        PgState::Peering
                    } else {
                        PgState::Active
                    },
                )
            }),
            [],
        )
        .unwrap();
    let restricted = StorageCluster::from_static_local_map(Arc::new(restricted_map)).unwrap();
    let id = crate::tests::stream_session_id("unix-place");
    let observe = || {
        let pg = remote.get_pg(object_pg).unwrap();
        assert!(matches!(
            crate::PgMetadataStore::get_object_generation_reservation(&*pg, &bucket, &key, &id),
            Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
        ));
        assert!(pg
            .pending_metadata_command_envelope(node_id.as_u32(), epoch)
            .unwrap()
            .is_none());
        (
            pg.metadata_command_replica_state().unwrap(),
            pg.max_metadata_command_log_index(epoch).unwrap(),
            crate::PgMetadataStore::next_generation_id(&*pg, &bucket, &key).unwrap(),
        )
    };
    let before = observe();
    assert!(
        matches!(restricted.reserve_put_object_generation(&bucket, &key, &id),
        Err(crate::ObjectPgActionError::Store(StoreError::PgNotActive { pg_id, .. })) if pg_id == data_pg)
    );
    assert_eq!(observe(), before);
    assert_eq!(
        healthy
            .reserve_put_object_generation(&bucket, &key, &id)
            .unwrap(),
        GenerationId::MIN
    );
    let pg = remote.get_pg(object_pg).unwrap();
    assert_eq!(
        crate::PgMetadataStore::get_object_generation_reservation(&*pg, &bucket, &key, &id)
            .unwrap(),
        GenerationId::MIN
    );
    assert_eq!(
        pg.max_metadata_command_log_index(epoch).unwrap(),
        before.1 + 1
    );
    let shadow = healthy_map
        .node(node_id)
        .unwrap()
        .storage_node()
        .get_pg(object_pg)
        .unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_generation_reservation(&*shadow, &bucket, &key, &id),
        Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
}

#[test]
fn unix_stream_creation_atomically_publishes_generation_and_session_with_one_command() {
    let (_serial, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let socket_path = tmp.path().join("sockets/atomic-stream.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: tmp.path().join("remote"),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    })
    .unwrap();
    let remote = server.test_storage_node();
    let _server = spawn_storage_node_server(server);
    let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("frontend"),
        )],
        &[0],
        ec_shape,
        ClusterEpoch::INITIAL,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let map = Arc::new(map);
    let cluster = current_cluster(&map);
    let bucket = crate::tests::bucket_name("unix-atomic-stream");
    let key = crate::tests::object_key("key");
    create_test_bucket(&cluster, &bucket);
    let upload_id = upload_id_from_label("unixatomic");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("owner"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_, _| Ok::<_, ()>(((), create.clone())),
        )
        .unwrap()
        .unwrap();
    let upload = cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    for (index, part) in [false, true].into_iter().enumerate() {
        let session_id = crate::tests::stream_session_id(format!("unix-atomic-{index}"));
        let before = remote
            .get_pg(0)
            .unwrap()
            .max_metadata_command_log_index(ClusterEpoch::INITIAL)
            .unwrap();
        if part {
            cluster
                .create_upload_part_stream_session(
                    &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload.clone()),
                    1,
                    &session_id,
                )
                .unwrap();
        } else {
            cluster
                .create_put_object_stream_session_record(
                    &bucket,
                    &key,
                    &session_id,
                    create.encryption.clone(),
                )
                .unwrap();
        }
        let (request, expected) = {
            let pg = remote.get_pg(0).unwrap();
            assert_eq!(
                pg.max_metadata_command_log_index(ClusterEpoch::INITIAL)
                    .unwrap(),
                before + 1
            );
            let session = crate::PgMetadataStore::get_stream_upload(&*pg, &session_id).unwrap();
            let generation = crate::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &session_id,
            )
            .unwrap();
            let entries = pg
                .retained_metadata_command_log_entries(
                    node_id.as_u32(),
                    ClusterEpoch::INITIAL,
                    MetadataCommandLogIndex::new(before + 1).unwrap(),
                    MetadataCommandLogIndex::new(before + 1).unwrap(),
                )
                .unwrap();
            let crate::metadata_command::MetadataCommandLogRangeEntryKind::Applied(command) =
                &entries[0].kind
            else {
                panic!("creation must be applied");
            };
            let MetadataCommandPayload::CreateStreamUpload(expected) = command.payload() else {
                panic!("creation must be one combined command");
            };
            assert_eq!(expected.payload_generation, generation);
            (
                crate::CreateStreamUploadReq {
                    session_id,
                    bucket: bucket.clone(),
                    key: key.clone(),
                    target: session.target,
                    encryption: session.encryption,
                },
                expected.clone(),
            )
        };
        let client = map.node(node_id).unwrap().object_mutation_metadata_client();
        let route = client
            .open_stream_upload_creation_metadata_route(
                ClusterEpoch::INITIAL,
                ObjectMetadataPgId::new_for_test(PgId::new(0)),
                &bucket,
                &key,
            )
            .unwrap();
        assert!(route
            .matching_stream_upload_exists(&request, Some(&expected))
            .unwrap());
        let mut crossed = expected;
        crossed.payload_generation =
            GenerationId::new(crossed.payload_generation.get() + 1).unwrap();
        assert!(route
            .matching_stream_upload_exists(&request, Some(&crossed))
            .is_err());
        assert_eq!(
            remote
                .get_pg(0)
                .unwrap()
                .max_metadata_command_log_index(ClusterEpoch::INITIAL)
                .unwrap(),
            before + 1
        );
    }
}

#[test]
fn shard_backfill_worker_executes_remote_storage_node_work() {
    let tmp = test_util::tempdir();
    let source_node_ids = [0, 1, 2, 3, 4, 5].map(NodeId::new);
    let desired_node_ids = [0, 2, 3, 4, 5, 6].map(NodeId::new);
    let all_node_ids = [0, 1, 2, 3, 4, 5, 6].map(NodeId::new);
    let ec_shape = EcShape { k: 4, m: 2 };
    let pg_id = PgId::new(0);
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            source_node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("sockets")
                            .join(format!("node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            vec![pg_id],
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    authority
        .set_node_membership(
            NodeId::new(6),
            crate::control_plane::NodeMembershipState::Active,
        )
        .unwrap();
    authority
        .set_pg_acting_set(pg_id, desired_node_ids.to_vec())
        .unwrap();
    let source_route = authority
        .snapshot()
        .reconstructed_pg_route_at_epoch(pg_id, source_epoch)
        .unwrap();
    let source_route = crate::control_plane::PgRouteSnapshot::reconstructed(
        source_route.cluster_epoch(),
        source_route.pg_id(),
        source_route.primary_node_id(),
        source_route.acting_set().to_vec(),
        PgState::Active,
    );
    let desired_route = authority
        .snapshot()
        .reconstructed_pg_route_at_epoch(pg_id, authority.snapshot().cluster_epoch())
        .unwrap();
    let desired_route = crate::control_plane::PgRouteSnapshot::reconstructed(
        desired_route.cluster_epoch(),
        desired_route.pg_id(),
        desired_route.primary_node_id(),
        desired_route.acting_set().to_vec(),
        PgState::Active,
    );
    assert_eq!(source_route.acting_set(), &source_node_ids);
    assert_eq!(desired_route.acting_set(), &desired_node_ids);

    let configs = all_node_ids
        .iter()
        .map(|&node_id| {
            LocalNodeStoreConfig::new(
                node_id,
                tmp.path()
                    .join("storage")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            configs.iter().take(source_node_ids.len()).cloned(),
            &[pg_id.get()],
            ec_shape,
            source_route.cluster_epoch(),
            [LocalPgRoute::from(&source_route)],
        )
        .unwrap(),
    );
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    let bucket = BucketName::try_from("remote-backfill-bucket").unwrap();
    let key = ObjectKey::try_from("remote-backfill-key").unwrap();
    let segment_okh = [0xD7; 16];
    let segment_vid = GenerationId::MIN;
    let payload = b"remote storage-node shard backfill worker";
    let written_segment = source_cluster
        .test_write_direct_put_segment_payload_shards(
            &bucket,
            &key,
            segment_vid,
            0,
            &segment_okh,
            payload,
        )
        .unwrap();
    source_cluster
        .test_register_payload_shard_acks(
            written_segment.data_pg_id,
            &written_segment.written_shards,
        )
        .unwrap();
    let work_item = PlacedSegmentShardBackfillWorkItem {
        request: crate::SegmentStoredBytesRequest {
            data_pg_id: written_segment.data_pg_id,
            segment_okh,
            segment_vid,
            stored_size: payload.len(),
            segment_crc64: checksum::crc64::checksum(payload),
            ec: written_segment.ec,
        },
        source_cluster_epoch: source_route.cluster_epoch(),
        desired_cluster_epoch: desired_route.cluster_epoch(),
    };
    // Simulate a previous primary's durable row on a disk that will be
    // reached over RPC as a replica. The new primary can enqueue the same
    // segment independently before the old queue is visited.
    assert_ne!(desired_route.primary_node_id(), NodeId::new(2));
    source_map
        .node(NodeId::new(2))
        .unwrap()
        .test_node()
        .get_pg(pg_id.get())
        .unwrap()
        .record_placed_segment_shard_backfill(&work_item, 0, None)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    let socket_dir = tmp.path().join("sockets-desired");
    private_socket_dir(&socket_dir);
    let mut server_guards = Vec::new();
    let mut client_configs = Vec::new();
    for config in &configs {
        let socket_path = socket_dir.join(format!("node-{}.sock", config.node_id().as_u32()));
        let server_config = StorageNodeProcessConfig {
            node_id: config.node_id(),
            cluster_epoch: desired_route.cluster_epoch(),
            route_map_validity: RouteMapValidity::Forever,
            data_dir: config.data_dir().to_path_buf(),
            default_ec_shape: ec_shape,
            pg_ids: vec![pg_id.get()],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute::from(&desired_route)],
            historical_pg_routes: vec![StorageNodePgRoute::from(&source_route)],
            pending_metadata_command_recoveries: Vec::new(),
        };
        let server = Arc::new(StorageNodeServer::bind(server_config).unwrap());
        server_guards.push(spawn_shared_storage_node_server_pool(server, 4));
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            config.node_id(),
            socket_path,
        ));
    }

    let mut desired_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        configs,
        &[pg_id.get()],
        ec_shape,
        desired_route.cluster_epoch(),
        [LocalPgRoute::from(&desired_route)],
    )
    .unwrap();
    desired_map.test_install_historical_pg_routes([source_route.clone()]);
    desired_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let desired_cluster =
        crate::StorageCluster::from_static_local_map(Arc::new(desired_map)).unwrap();
    let source_health = desired_cluster
        .placed_segment_payload_shard_health_for_pg_route_snapshot(&source_route, work_item.request)
        .unwrap();
    assert_eq!(
        source_health.risk,
        crate::cluster::PlacedSegmentShardSetRisk::Healthy
    );
    let before = desired_cluster
        .placed_segment_payload_shard_health_for_pg_route_snapshot(
            &desired_route,
            work_item.request,
        )
        .unwrap();
    assert!(
        matches!(
            before.risk,
            crate::cluster::PlacedSegmentShardSetRisk::Unrecoverable
        ),
        "expected unrecoverable desired-route health before backfill, got {before:?}"
    );
    assert!(before
        .shards
        .iter()
        .any(|shard| shard.location.node_id() == NodeId::new(6) && !shard.validation.is_valid()));

    desired_cluster
        .record_placed_segment_shard_backfill(&work_item, None)
        .unwrap();
    let sweeper = crate::StorageShardBackfillSweeper::disabled(
        crate::StorageClusterRouteHandle::from_static_cluster(Arc::clone(&desired_cluster))
            .unwrap(),
    );
    let depth = || {
        desired_cluster
            .placed_segment_shard_backfill_backlog_depth()
            .unwrap()
    };
    assert_eq!(depth(), 2);
    sweeper.test_backfill_one_pending("remote-backfill-test");
    assert_eq!(depth(), 1);
    sweeper.test_backfill_one_pending("remote-backfill-test");
    assert_eq!(depth(), 0);

    let rows = desired_cluster
        .list_placed_segment_shard_backfills(written_segment.data_pg_id)
        .unwrap();
    assert!(rows.is_empty(), "backfill row should complete: {rows:?}");
    let after = desired_cluster
        .placed_segment_payload_shard_health_for_pg_route_snapshot(
            &desired_route,
            work_item.request,
        )
        .unwrap();
    assert_eq!(
        after.risk,
        crate::cluster::PlacedSegmentShardSetRisk::Healthy
    );
    assert!(after
        .shards
        .iter()
        .filter(|shard| shard.location.node_id() == NodeId::new(6))
        .all(|shard| shard.validation.is_valid()));

    drop(server_guards);
}

fn object_payload_lease_route<'a>(
    client: &'a UnixStorageNodeClient,
    epoch: ClusterEpoch,
    bucket: &BucketName,
    key: &ObjectKey,
    generation_id: GenerationId,
) -> Box<dyn ObjectPayloadLeaseRoute + 'a> {
    client
        .open_object_payload_lease_route(epoch, bucket, key, generation_id)
        .unwrap()
}

struct RecordingPlacedShardClient {
    node_id: NodeId,
    writes: Mutex<Vec<(DataPgId, ShardKey, Vec<u8>)>>,
}

struct RecordingPlacedShardRoute<'a> {
    client: &'a RecordingPlacedShardClient,
    location: ShardLocation,
    key: ShardKey,
}

struct RecordingRetainedPlacedShardRoute;

impl RecordingPlacedShardClient {
    fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            writes: Mutex::new(Vec::new()),
        }
    }
}

impl PlacedShardNodeClient for RecordingPlacedShardClient {
    fn node_id(&self) -> NodeId {
        self.node_id
    }

    fn open_placed_shard_route(
        &self,
        location: ShardLocation,
        key: &ShardKey,
    ) -> Result<Box<dyn PlacedShardRoute + '_>, StoreError> {
        Ok(Box::new(RecordingPlacedShardRoute {
            client: self,
            location,
            key: key.clone(),
        }))
    }
}

impl PlacedShardRoute for RecordingPlacedShardRoute<'_> {
    fn write_placed_shard(&self, data: &[u8]) -> Result<WriteAck, StoreError> {
        self.client
            .writes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((self.location.data_pg_id(), self.key.clone(), data.to_vec()));
        Ok(WriteAck {
            crc64: checksum::crc64::checksum(data),
            stored_size: data.len() as u64,
        })
    }

    fn write_placed_shard_with_effect_fence(
        &self,
        data: &[u8],
        effect_fence: AdmittedRouteEffectFence,
    ) -> Result<WriteAck, StoreError> {
        effect_fence.require_valid_for(self.location.cluster_epoch())?;
        self.write_placed_shard(data)
    }

    fn repair_placed_shard(&self, data: &[u8]) -> Result<WriteAck, StoreError> {
        self.write_placed_shard(data)
    }

    fn read_placed_shard(&self, _expected_ack: WriteAck) -> Result<Vec<u8>, StoreError> {
        Err(StoreError::Io {
            context: "recording shard client read",
            source: std::io::Error::from(std::io::ErrorKind::Unsupported),
        })
    }

    fn read_placed_shard_into(
        &self,
        expected_ack: WriteAck,
        dst: &mut [u8],
    ) -> Result<(), StoreError> {
        let data = self.read_placed_shard(expected_ack)?;
        dst.copy_from_slice(&data);
        Ok(())
    }

    fn delete_placed_shard(&self) -> Result<(), StoreError> {
        Ok(())
    }
}

impl RetainedPlacedShardNodeClient for RecordingPlacedShardClient {
    fn open_retained_placed_shard_route(
        &self,
        _location: ShardLocation,
        _key: &ShardKey,
    ) -> Result<Box<dyn RetainedPlacedShardRoute + '_>, StoreError> {
        Ok(Box::new(RecordingRetainedPlacedShardRoute))
    }
}

impl RetainedPlacedShardRoute for RecordingRetainedPlacedShardRoute {
    fn acquire_read(
        self: Box<Self>,
    ) -> Result<Box<dyn crate::node_client::RetainedShardReadLease>, StoreError> {
        unreachable!("recording client only supports writes")
    }

    fn read_placed_shard_for_historical_inspection(
        &self,
    ) -> Result<(Vec<u8>, WriteAck), StoreError> {
        Err(StoreError::Io {
            context: "recording shard client historical read",
            source: std::io::Error::from(std::io::ErrorKind::Unsupported),
        })
    }

    fn read_placed_shard_range_for_historical_inspection_into(
        &self,
        _expected_ack: WriteAck,
        _offset: u64,
        _dst: &mut [u8],
    ) -> Result<(), StoreError> {
        Err(StoreError::Io {
            context: "recording shard client historical range read",
            source: std::io::Error::from(std::io::ErrorKind::Unsupported),
        })
    }

    fn delete_placed_shard_for_historical_cleanup(
        &self,
        _revocation_cutoff: Option<u64>,
    ) -> Result<(), StoreError> {
        Ok(())
    }
}

struct StorageNodeServerGuard {
    stop: Arc<std::sync::atomic::AtomicBool>,
    socket_path: std::path::PathBuf,
    thread: Option<std::thread::JoinHandle<()>>,
}

struct StorageNodeServerPoolGuard {
    stop: Arc<std::sync::atomic::AtomicBool>,
    socket_path: std::path::PathBuf,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Drop for StorageNodeServerPoolGuard {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        for _ in 0..self.threads.len() {
            let _ = std::os::unix::net::UnixStream::connect(&self.socket_path);
        }
        for thread in self.threads.drain(..) {
            if let Err(panic) = thread.join() {
                if std::thread::panicking() {
                    return;
                }
                std::panic::resume_unwind(panic);
            }
        }
    }
}

impl Drop for StorageNodeServerGuard {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        let _ = std::os::unix::net::UnixStream::connect(&self.socket_path);
        if let Some(thread) = self.thread.take() {
            if let Err(panic) = thread.join() {
                if std::thread::panicking() {
                    return;
                }
                std::panic::resume_unwind(panic);
            }
        }
    }
}

fn spawn_storage_node_server(server: StorageNodeServer) -> StorageNodeServerGuard {
    let socket_path = server.socket_path_for_test();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let thread_stop = Arc::clone(&stop);
    let thread = thread::spawn(move || {
        server.serve_until_stop_for_test(&thread_stop).unwrap();
    });
    StorageNodeServerGuard {
        stop,
        socket_path,
        thread: Some(thread),
    }
}

fn spawn_shared_storage_node_server(server: Arc<StorageNodeServer>) -> StorageNodeServerGuard {
    let socket_path = server.socket_path_for_test();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let thread_stop = Arc::clone(&stop);
    let thread = thread::spawn(move || {
        server.serve_until_stop_for_test(&thread_stop).unwrap();
    });
    StorageNodeServerGuard {
        stop,
        socket_path,
        thread: Some(thread),
    }
}

fn spawn_shared_storage_node_server_pool(
    server: Arc<StorageNodeServer>,
    thread_count: usize,
) -> StorageNodeServerPoolGuard {
    let socket_path = server.socket_path_for_test();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let threads = (0..thread_count)
        .map(|_| {
            let thread_server = Arc::clone(&server);
            let thread_stop = Arc::clone(&stop);
            thread::spawn(move || {
                thread_server
                    .serve_until_stop_for_test(&thread_stop)
                    .unwrap();
            })
        })
        .collect();
    StorageNodeServerPoolGuard {
        stop,
        socket_path,
        threads,
    }
}

static UNIX_CLIENT_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn unix_client_tempdir() -> (std::sync::MutexGuard<'static, ()>, test_util::TempDir) {
    let guard = UNIX_CLIENT_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    (guard, test_util::tempdir())
}

#[test]
fn unix_peering_metadata_certificate_preserves_get_and_list_without_write_authority() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(0);
    let node_ids = [node_id];
    let pg_id = PgId::new(0);
    let ec_shape = EcShape { k: 1, m: 0 };
    let active_epoch = ClusterEpoch::INITIAL;
    let socket_path = tmp.path().join("sockets").join("peering-read.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let valid_until_ms = crate::clock::current_time_millis().saturating_add(60_000);
    let active_route = StorageNodePgRoute {
        pg_id: pg_id.get(),
        cluster_epoch: active_epoch,
        state: PgState::Active,
        primary_node_id: node_id,
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: node_ids.to_vec(),
    };
    let active_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: active_epoch,
        route_map_validity: RouteMapValidity::until_ms(valid_until_ms).unwrap(),
        data_dir: tmp.path().join("peering-read-node"),
        default_ec_shape: ec_shape,
        pg_ids: vec![pg_id.get()],
        socket_path: socket_path.clone(),
        pg_routes: vec![active_route.clone()],
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = Arc::new(StorageNodeServer::bind(active_config.clone()).unwrap());
    let _server = spawn_shared_storage_node_server_pool(Arc::clone(&server), 4);

    let mut active_map = LocalClusterMap::open_frontend_topology_only_with_epoch(
        node_id,
        node_ids,
        &[pg_id.get()],
        ec_shape,
        active_epoch,
    )
    .unwrap();
    active_map
        .install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        )])
        .unwrap();
    let active_cluster = StorageCluster::from_static_local_map(Arc::new(active_map)).unwrap();
    let bucket = BucketName::new("peering-read-bucket").unwrap();
    let key = ObjectKey::new("object").unwrap();
    let payload = b"certified Peering metadata read";
    let committed = write_committed_direct_segment_for(&active_cluster, &bucket, &key, payload);
    let multipart_key = ObjectKey::new("multipart-object").unwrap();
    let upload_id = upload_id_from_label("peeringread");
    let create_upload = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: multipart_key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    active_cluster
        .create_multipart_upload(
            &bucket,
            &multipart_key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create_upload.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = active_cluster
        .load_in_progress_multipart_upload(&bucket, &multipart_key, &upload_id)
        .unwrap();
    let heartbeat = server.control_plane_heartbeat(1, 1_000).unwrap();
    let proof = heartbeat
        .pg_observations
        .iter()
        .find(|observation| observation.pg_id == pg_id)
        .unwrap()
        .metadata_proof;

    let peering_epoch = ClusterEpoch::new(active_epoch.get() + 1).unwrap();
    let read_certificate = crate::control_plane::PgMetadataReadRoute::new(node_id, proof);
    let mut peering_config = active_config;
    peering_config.cluster_epoch = peering_epoch;
    peering_config.route_map_validity = RouteMapValidity::until_ms(valid_until_ms).unwrap();
    peering_config.pg_routes = vec![StorageNodePgRoute {
        pg_id: pg_id.get(),
        cluster_epoch: peering_epoch,
        state: PgState::Peering,
        primary_node_id: node_id,
        metadata_transfer_destination_epoch: None,
        metadata_read_route: Some(read_certificate),
        acting_set: node_ids.to_vec(),
    }];
    peering_config.historical_pg_routes = vec![active_route];
    server
        .install_control_plane_runtime_config(peering_config)
        .unwrap();

    let peering_route = LocalPgRoute {
        cluster_epoch: peering_epoch,
        pg_id,
        primary_node_id: node_id,
        acting_set: Arc::from(node_ids),
        state: PgState::Peering,
        metadata_read_route: Some(read_certificate),
    };
    let mut peering_map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        node_id,
        node_ids,
        &[pg_id.get()],
        ec_shape,
        peering_epoch,
        [peering_route],
    )
    .unwrap();
    peering_map.test_install_historical_pg_routes([PgRouteSnapshot::reconstructed(
        active_epoch,
        pg_id,
        node_id,
        node_ids.to_vec(),
        PgState::Active,
    )]);
    peering_map
        .install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path,
        )])
        .unwrap();
    let peering_cluster =
        Arc::new(StorageCluster::from_static_local_map(Arc::new(peering_map)).unwrap());

    assert!(peering_cluster
        .load_existing_live_object(&bucket, &key)
        .unwrap()
        .is_some());
    let owned_buckets = peering_cluster
        .list_buckets_for_owner(crate::CanonicalUserId::from_principal("owner").as_str())
        .unwrap();
    assert_eq!(owned_buckets.len(), 1);
    assert_eq!(owned_buckets[0].name, bucket);
    let listed = peering_cluster
        .list_objects_for_bucket(&bucket, None, None, None, 100)
        .unwrap();
    assert_eq!(listed.objects.len(), 1);
    assert_eq!(listed.objects[0].key(), &key);

    let handle =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&peering_cluster));
    let admission = handle.admit_current_route().unwrap();
    let bucket_subject = admission
        .active_bucket_route(&bucket)
        .unwrap()
        .load_bucket_snapshot(crate::BucketSnapshotRequest::default())
        .unwrap()
        .bucket_incarnation_read_subject();
    let tagging_route = admission
        .active_object_tagging_read_route(&bucket, &key, None, &bucket_subject)
        .unwrap();
    let tagged_object = tagging_route
        .load_object_if(|stored| Ok::<_, ()>(stored.clone()))
        .unwrap()
        .unwrap();
    assert!(matches!(tagged_object, crate::StoredObject::Live(_)));
    let missing_version_route = admission
        .active_object_tagging_read_route(
            &bucket,
            &key,
            Some(crate::VersionId::from_u64(9_000_000)),
            &bucket_subject,
        )
        .unwrap();
    let missing_version = missing_version_route
        .load_object_if(|stored| Ok::<_, ()>(stored.clone()))
        .unwrap_err();
    assert_eq!(
        missing_version.kind(),
        crate::ObjectReadFailureKind::ObjectNotFound
    );
    let multipart_route = admission
        .active_multipart_object_route(&bucket, &multipart_key)
        .unwrap();
    let authorized_list_parts = match multipart_route
        .lookup_multipart_upload_for_list_parts(&upload_id)
        .unwrap()
    {
        crate::MultipartUploadListPartsLookup::InProgress(candidate) => {
            candidate.into_authorized_list_parts()
        }
        other => panic!("expected in-progress multipart upload during Peering, got {other:?}"),
    };
    let parts = multipart_route
        .list_parts_for_authorized_upload(&authorized_list_parts, None, 100)
        .unwrap();
    assert!(parts.parts().is_empty());
    assert_eq!(upload.upload_id, upload_id);

    let outcome = peering_cluster
        .load_leased_object_read_snapshot_if(
            &bucket,
            &key,
            Some(committed.version_id),
            crate::ObjectReadSnapshotMode::FullPayloadLayout,
            |_| Ok::<_, ()>(()),
        )
        .unwrap()
        .unwrap();
    let segment = outcome.snapshot().object_segments[0].clone();
    let (_, _, leased_snapshot) = outcome.into_parts();
    let retained = peering_cluster
        .retain_object_payload_read(leased_snapshot)
        .unwrap()
        .unwrap();
    let mut bytes = Vec::new();
    retained
        .read_segment_payload_stored_bytes_into(&segment, &mut bytes)
        .unwrap();
    assert_eq!(bytes, committed.encrypted.storage_bytes);

    let reservation_id = crate::tests::stream_session_id("peering-write");
    assert!(matches!(
        peering_cluster.reserve_put_object_generation(&bucket, &key, &reservation_id),
        Err(crate::ObjectPgActionError::Store(StoreError::PgNotActive {
            state: PgState::Peering,
            ..
        }))
    ));
}

#[test]
fn unix_broad_payload_lease_survives_frontend_runtime_map_refresh() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(0);
    let node_ids = [node_id];
    let pg_id = PgId::new(0);
    let ec_shape = EcShape { k: 1, m: 0 };
    let epoch = ClusterEpoch::INITIAL;
    let socket_path = tmp.path().join("sockets").join("lease-refresh.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let route = StorageNodePgRoute {
        pg_id: pg_id.get(),
        cluster_epoch: epoch,
        state: PgState::Active,
        primary_node_id: node_id,
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: node_ids.to_vec(),
    };
    let _server = spawn_storage_node_server(
        StorageNodeServer::bind(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join("lease-refresh-node"),
            default_ec_shape: ec_shape,
            pg_ids: vec![pg_id.get()],
            socket_path: socket_path.clone(),
            pg_routes: vec![route],
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        })
        .unwrap(),
    );

    let open_frontend_map = || {
        let mut map = LocalClusterMap::open_frontend_topology_only_with_epoch(
            node_id,
            node_ids,
            &[pg_id.get()],
            ec_shape,
            epoch,
        )
        .unwrap();
        map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        )])
        .unwrap();
        map
    };
    let map_a = Arc::new(open_frontend_map());
    let cluster_a = StorageCluster::from_static_local_map(Arc::clone(&map_a)).unwrap();
    let bucket = BucketName::new("lease-refresh-bucket").unwrap();
    let key = ObjectKey::new("source").unwrap();
    let original = write_committed_direct_segment_for(&cluster_a, &bucket, &key, b"original");
    let broad_lease = cluster_a
        .acquire_object_payload_lease(&bucket, &key, original.generation_id)
        .unwrap();
    write_committed_direct_segment_for(&cluster_a, &bucket, &key, b"replacement");
    assert!(cluster_a
        .payload_reclaim_exists(&bucket, &key, original.generation_id)
        .unwrap());

    let mut map_b = open_frontend_map();
    map_b.inherit_process_local_state_from(&map_a);
    let cluster_b = StorageCluster::from_static_local_map(Arc::new(map_b)).unwrap();
    assert_eq!(
        cluster_b
            .reclaim_object_payload_if_unleased_with_outcome(&bucket, &key, original.generation_id,)
            .unwrap(),
        crate::cluster::ObjectPayloadReclaimAttempt::Deferred,
        "refreshed frontend must observe the lease held through the original Unix client map"
    );

    drop(broad_lease);
    assert_eq!(
        cluster_b
            .reclaim_object_payload_if_unleased_with_outcome(&bucket, &key, original.generation_id,)
            .unwrap(),
        crate::cluster::ObjectPayloadReclaimAttempt::Completed,
        "reclaim should proceed through the refreshed map after lease release"
    );
}

#[test]
fn unix_retained_range_falls_back_for_historical_shard_failures() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = trace_node_ids();
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = SharedStorageNode::DEFAULT_EC_SHAPE;
    let source_epoch = ClusterEpoch::INITIAL;
    let current_epoch = ClusterEpoch::new(source_epoch.get() + 1).unwrap();
    let unavailable_node = node_ids[0];
    let certified_node = node_ids[1];
    let topology_map = LocalClusterMap::open_frontend_topology_only_with_epoch(
        certified_node,
        node_ids,
        &pg_ids,
        ec_shape,
        source_epoch,
    )
    .unwrap();
    let (bucket, key, _object_pg, data_pg) = bucket_key_with_distinct_object_and_data_pg(
        topology_map
            .node(certified_node)
            .unwrap()
            .storage_node()
            .pg_topology(),
    );
    drop(topology_map);

    let source_routes = pg_ids
        .iter()
        .map(|pg_id| StorageNodePgRoute {
            pg_id: *pg_id,
            cluster_epoch: source_epoch,
            state: PgState::Active,
            primary_node_id: if *pg_id == data_pg {
                unavailable_node
            } else {
                certified_node
            },
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: node_ids.to_vec(),
        })
        .collect::<Vec<_>>();
    let source_local_routes = source_routes.iter().map(|route| LocalPgRoute {
        cluster_epoch: route.cluster_epoch,
        pg_id: PgId::new(route.pg_id),
        primary_node_id: route.primary_node_id,
        acting_set: Arc::from(route.acting_set.as_slice()),
        state: route.state,
        metadata_read_route: None,
    });
    let source_history = source_routes
        .iter()
        .map(|route| {
            PgRouteSnapshot::reconstructed(
                route.cluster_epoch,
                PgId::new(route.pg_id),
                route.primary_node_id,
                route.acting_set.clone(),
                route.state,
            )
        })
        .collect::<Vec<_>>();

    let socket_dir = tmp.path().join("retained-read-sockets");
    private_socket_dir(&socket_dir);
    let mut servers = Vec::new();
    let mut server_guards = Vec::new();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    let mut socket_paths = BTreeMap::new();
    for node_id in node_ids {
        let socket_path = socket_dir.join(format!("node-{}.sock", node_id.as_u32()));
        let config = StorageNodeProcessConfig {
            node_id,
            cluster_epoch: source_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("retained-read-node-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: source_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        };
        let server = Arc::new(StorageNodeServer::bind(config.clone()).unwrap());
        server_guards.push(spawn_shared_storage_node_server_pool(
            Arc::clone(&server),
            4,
        ));
        servers.push(server);
        server_configs.push(config);
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        ));
        socket_paths.insert(node_id, socket_path);
    }

    let mut source_map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        certified_node,
        node_ids,
        &pg_ids,
        ec_shape,
        source_epoch,
        source_local_routes,
    )
    .unwrap();
    source_map
        .install_unix_storage_node_clients(client_configs.clone())
        .unwrap();
    let source_cluster = StorageCluster::from_static_local_map(Arc::new(source_map)).unwrap();
    let payload = b"retained Unix EC read survives its historical primary being unavailable";
    let committed = write_committed_direct_segment_for(&source_cluster, &bucket, &key, payload);
    assert_eq!(committed.written.data_pg_id, data_pg);
    assert!(
        committed
            .locations
            .iter()
            .any(|location| location.node_id() == unavailable_node),
        "the unavailable historical primary must own a payload shard"
    );
    let unavailable_shard_index = committed
        .locations
        .iter()
        .position(|location| location.node_id() == unavailable_node)
        .unwrap();
    let corrupt_shard_index = committed
        .locations
        .iter()
        .take(usize::from(ec_shape.k))
        .position(|location| location.node_id() != unavailable_node)
        .expect("a surviving data shard must be available for corruption");
    let corrupt_location = committed.locations[corrupt_shard_index];
    let corrupt_owner_index = node_ids
        .iter()
        .position(|&node_id| node_id == corrupt_location.node_id())
        .unwrap();
    let corrupt_key = &committed.written.written_shards[corrupt_shard_index].key;
    let corrupt_path = server_configs[corrupt_owner_index]
        .data_dir
        .join(format!("pg-{data_pg:04}"))
        .join("shards")
        .join(corrupt_key.hex_prefix())
        .join(corrupt_key.hex());
    drop(source_cluster);

    let certified_heartbeat = servers[1].control_plane_heartbeat(1, 1_000).unwrap();
    let proofs = certified_heartbeat
        .pg_observations
        .iter()
        .map(|observation| (observation.pg_id, observation.metadata_proof))
        .collect::<BTreeMap<_, _>>();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let read_route = crate::control_plane::PgMetadataReadRoute::new(
                certified_node,
                proofs[&PgId::new(*pg_id)],
            );
            StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Peering,
                primary_node_id: certified_node,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: Some(read_route),
                acting_set: node_ids[1..].to_vec(),
            }
        })
        .collect::<Vec<_>>();
    for (server, source_config) in servers.iter().zip(&server_configs) {
        let mut current_config = source_config.clone();
        current_config.cluster_epoch = current_epoch;
        current_config.route_map_validity =
            RouteMapValidity::until_ms(crate::clock::current_time_millis().saturating_add(60_000))
                .unwrap();
        current_config.pg_routes = current_routes.clone();
        current_config.historical_pg_routes = source_routes.clone();
        server
            .install_control_plane_runtime_config(current_config)
            .unwrap();
    }

    let current_local_routes = current_routes.iter().map(|route| LocalPgRoute {
        cluster_epoch: route.cluster_epoch,
        pg_id: PgId::new(route.pg_id),
        primary_node_id: route.primary_node_id,
        acting_set: Arc::from(route.acting_set.as_slice()),
        state: route.state,
        metadata_read_route: route.metadata_read_route,
    });
    let mut current_map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        certified_node,
        node_ids,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_local_routes,
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_history);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let cluster = StorageCluster::from_static_local_map(Arc::new(current_map)).unwrap();

    drop(server_guards.remove(0));
    drop(servers.remove(0));
    assert!(
        std::os::unix::net::UnixStream::connect(&socket_paths[&unavailable_node]).is_err(),
        "the historical primary must be stopped before the retained read"
    );
    let outcome = cluster
        .load_leased_object_read_snapshot_if(
            &bucket,
            &key,
            Some(committed.version_id),
            crate::ObjectReadSnapshotMode::FullPayloadLayout,
            |_| Ok::<_, ()>(()),
        )
        .unwrap()
        .unwrap();
    let segment = outcome.snapshot().object_segments[0].clone();
    let (_, _, leased_snapshot) = outcome.into_parts();
    for (location, written) in committed
        .locations
        .iter()
        .zip(&committed.written.written_shards)
    {
        if location.node_id() == unavailable_node {
            continue;
        }
        let (shard, ack) = cluster
            .read_payload_shard_for_historical_inspection_self_validating(*location, &written.key)
            .unwrap_or_else(|error| {
                panic!(
                    "surviving historical shard {:?} self-validating read failed: {error:?}",
                    location
                )
            });
        assert_eq!(shard.len() as u64, ack.stored_size);
    }
    let retained = cluster
        .retain_object_payload_read(leased_snapshot)
        .unwrap()
        .unwrap();

    let intact_shard = std::fs::read(&corrupt_path).unwrap();
    let shard_size = committed
        .encrypted
        .storage_bytes
        .len()
        .div_ceil(usize::from(ec_shape.k));
    assert_eq!(intact_shard.len(), shard_size);
    let range_start = corrupt_shard_index * shard_size;
    let range_end = (range_start + 8).min(committed.encrypted.storage_bytes.len());
    assert!(range_start < range_end);

    let mut selected = Vec::new();
    let outcome = retained
        .read_segment_payload_stored_range_into(
            &segment,
            u64::try_from(range_start).unwrap()..u64::try_from(range_end).unwrap(),
            &mut selected,
        )
        .unwrap();
    assert_eq!(
        outcome,
        crate::ObjectPayloadRangeReadOutcome::UnauthenticatedCiphertext
    );
    assert_eq!(
        selected,
        committed.encrypted.storage_bytes[range_start..range_end]
    );

    std::fs::remove_file(&corrupt_path).unwrap();
    selected.extend_from_slice(b"discard missing-shard output");
    let outcome = retained
        .read_segment_payload_stored_range_into(
            &segment,
            u64::try_from(range_start).unwrap()..u64::try_from(range_end).unwrap(),
            &mut selected,
        )
        .unwrap();
    assert_eq!(
        outcome,
        crate::ObjectPayloadRangeReadOutcome::FullSegmentFallbackRequired,
        "a historical range NotFound response must request full EC fallback"
    );
    assert!(selected.is_empty());
    let mut bytes = Vec::new();
    retained
        .read_segment_payload_stored_bytes_into(&segment, &mut bytes)
        .unwrap();
    assert_eq!(bytes, committed.encrypted.storage_bytes);

    std::fs::write(&corrupt_path, &intact_shard).unwrap();
    let mut short_shard = intact_shard.clone();
    short_shard.pop().unwrap();
    std::fs::write(&corrupt_path, short_shard).unwrap();
    selected.extend_from_slice(b"discard length-invalid output");
    let outcome = retained
        .read_segment_payload_stored_range_into(
            &segment,
            u64::try_from(range_start).unwrap()..u64::try_from(range_end).unwrap(),
            &mut selected,
        )
        .unwrap();
    assert_eq!(
        outcome,
        crate::ObjectPayloadRangeReadOutcome::FullSegmentFallbackRequired,
        "a historical range ShardIntegrity response must request full EC fallback"
    );
    assert!(selected.is_empty());
    let mut bytes = Vec::new();
    retained
        .read_segment_payload_stored_bytes_into(&segment, &mut bytes)
        .unwrap();
    assert_eq!(bytes, committed.encrypted.storage_bytes);

    let mut corrupt_bytes = intact_shard;
    corrupt_bytes[0] ^= 0xFF;
    std::fs::write(&corrupt_path, corrupt_bytes).unwrap();
    let mut bytes = Vec::new();
    retained
        .read_segment_payload_stored_bytes_into(&segment, &mut bytes)
        .unwrap();
    assert_eq!(bytes, committed.encrypted.storage_bytes);

    drop(retained);
    drop(cluster);
    drop(server_guards);
    drop(servers);
    for config in server_configs
        .iter()
        .filter(|config| config.node_id != unavailable_node)
    {
        let surviving_store = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let repairs = surviving_store
            .get_pg(data_pg)
            .unwrap()
            .list_placed_segment_shard_repairs()
            .unwrap();
        assert!(
            repairs.iter().all(|repair| {
                usize::from(repair.work_item.shard_index.get()) != unavailable_shard_index
            }),
            "transport unavailability is not evidence that a shard requires repair"
        );
    }
}

#[test]
fn unix_broad_payload_lease_saturation_preserves_read_handle_handoff_capacity() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(0);
    let pg_id = PgId::new(0);
    let epoch = ClusterEpoch::INITIAL;
    let ec_shape = EcShape { k: 1, m: 0 };
    let socket_path = tmp.path().join("sockets").join("lease-admission.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let _server = spawn_storage_node_server(
        StorageNodeServer::bind(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join("lease-admission-node"),
            default_ec_shape: ec_shape,
            pg_ids: vec![pg_id.get()],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: pg_id.get(),
                cluster_epoch: epoch,
                state: PgState::Active,
                primary_node_id: node_id,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: vec![node_id],
            }],
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        })
        .unwrap(),
    );
    let admission_limit = LocalUnixStorageNodeClientConfig::MIN_RPC_ADMISSION_LIMIT;
    let reserved_rpc_capacity = (admission_limit / 4).clamp(1, 4);
    let shared_non_control_limit = admission_limit - reserved_rpc_capacity;
    let lease_limit = shared_non_control_limit.saturating_sub(1).max(1);
    let broad_lease_limit = lease_limit.saturating_sub(1).max(1);
    let client = UnixStorageNodeClient::with_rpc_admission_settings(
        node_id,
        epoch,
        socket_path,
        LocalUnixStorageNodeClientAdmissionSettings {
            rpc_admission_limit: admission_limit,
            rpc_admission_wait_timeout: Duration::from_millis(20),
            rpc_control_admission_wait_timeout: Duration::from_millis(20),
        },
    );
    let bucket = BucketName::new("lease-admission-bucket").unwrap();
    let object_key = ObjectKey::new("source").unwrap();
    let generation_id = GenerationId::new(1).unwrap();
    let mut broad_leases = Vec::new();
    for _ in 0..broad_lease_limit {
        broad_leases.push(
            object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
                .acquire_object_payload_lease(ObjectPayloadLeaseKind::BroadSnapshot)
                .unwrap()
                .expect("broad lease admission should reach its reserved child limit"),
        );
        assert!(
            client.active_admitted_session_count_for_test() <= admission_limit,
            "broad leases must remain within the aggregate RPC admission limit"
        );
    }
    assert!(matches!(
        object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
            .acquire_object_payload_lease(ObjectPayloadLeaseKind::BroadSnapshot),
        Err(StoreError::StorageRpcResourceExhausted {
            operation: "broad object payload lease acquire",
            ..
        })
    ));

    let data_pg_id = DataPgId::new_for_test(pg_id);
    let shard_key = ShardKey::new(&[0x5A; 16], generation_id.get(), 0);
    let location = ShardLocation::new(epoch, data_pg_id, shard_key.shard_index(), node_id);
    let mut narrow_leases = Vec::new();
    while let Some(broad_lease) = broad_leases.pop() {
        let narrow_lease =
            object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
                .acquire_object_payload_lease(ObjectPayloadLeaseKind::ShardLocations)
                .unwrap()
                .expect("a saturated broad lease must retain one shard-lease handoff slot");
        assert!(
            client.active_admitted_session_count_for_test() <= admission_limit,
            "broad-to-narrow overlap must remain within the aggregate admission limit"
        );
        drop(broad_lease);
        narrow_leases.push(narrow_lease);
        assert!(matches!(
            object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
                .acquire_object_payload_lease(ObjectPayloadLeaseKind::BroadSnapshot),
            Err(StoreError::StorageRpcResourceExhausted {
                operation: "broad object payload lease acquire",
                ..
            })
        ));
        assert!(
            client.active_admitted_session_count_for_test() <= admission_limit,
            "new broad leases must not consume the slot reserved for the next handoff"
        );
    }

    narrow_leases.push(
        object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
            .acquire_object_payload_lease(ObjectPayloadLeaseKind::ShardLocations)
            .unwrap()
            .expect("lease pool should admit a final direct narrow lease"),
    );
    assert!(matches!(
        object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
            .acquire_object_payload_lease(ObjectPayloadLeaseKind::ShardLocations),
        Err(StoreError::StorageRpcResourceExhausted {
            operation: "shard object payload lease acquire",
            ..
        })
    ));

    let read_handle = client
        .open_shard_read_handle_route(
            epoch,
            "narrow-to-read-handle-handoff",
            vec![(location, shard_key.clone())],
        )
        .and_then(|route| route.acquire())
        .expect("narrow-lease saturation must retain one read-handle handoff slot");
    assert!(
        client.active_admitted_session_count_for_test() <= admission_limit,
        "narrow-to-read-handle overlap must remain within the aggregate admission limit"
    );
    assert_eq!(
        object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
            .object_payload_lease_count()
            .expect("short lease-control RPC must retain reserved admission"),
        lease_limit
    );
    assert!(client.active_admitted_session_count_for_test() <= admission_limit);
    assert!(
        !object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
            .try_begin_object_payload_reclaim(&ObjectPayloadReclaimClaimProof {
                bucket_incarnation_generation: 1,
                reclaim_kind: ObjectPayloadReclaimKind::ObjectSegments,
                claim_id: "lease-admission-claim".to_string(),
                owner_token: "lease-admission-owner".to_string(),
                cluster_epoch: epoch,
            },)
            .expect("reclaim control must retain reserved admission"),
        "storage node must still observe every narrow lease"
    );
    assert!(client.active_admitted_session_count_for_test() <= admission_limit);

    drop(read_handle);
    drop(narrow_leases);
    assert_eq!(client.active_admitted_session_count_for_test(), 0);
    assert_eq!(
        object_payload_lease_route(&client, epoch, &bucket, &object_key, generation_id)
            .object_payload_lease_count()
            .unwrap(),
        0
    );
}

#[test]
fn unix_systematic_range_disconnect_after_acquisition_preserves_full_fallback() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1)];
    let pg_id = PgId::new(0);
    let data_pg_id = DataPgId::new_for_test(pg_id);
    let epoch = ClusterEpoch::INITIAL;
    let ec_shape = EcShape { k: 1, m: 1 };
    let bucket = BucketName::new("unix-range-disconnect-bucket").unwrap();
    let key = ObjectKey::new("object").unwrap();
    let segment_okh = [41; 16];
    let socket_path = tmp.path().join("sockets").join("range-disconnect.sock");
    private_socket_dir(socket_path.parent().unwrap());

    let map = Arc::new(
        LocalClusterMap::open(
            &tmp.path().join("frontend"),
            &node_ids,
            &[pg_id.get()],
            ec_shape,
        )
        .unwrap(),
    );
    let cluster = current_cluster(&map);
    let committed = write_committed_direct_segment_for(
        &cluster,
        &bucket,
        &key,
        b"range read disconnect must retain complete reconstruction fallback",
    );
    let generation_id = committed.generation_id;
    let systematic_location = committed.locations[0];
    drop(cluster);
    let mut map = match Arc::try_unwrap(map) {
        Ok(map) => map,
        Err(_) => panic!("committed test cluster retained its local map"),
    };
    map.replace_shard_read_handle_client_for_tests(
        systematic_location.node_id(),
        Arc::new(UnixStorageNodeClient::new(
            systematic_location.node_id(),
            epoch,
            socket_path.clone(),
        )),
    );
    let map = Arc::new(map);
    let cluster = current_cluster(&map);

    let snapshot = cluster
        .load_object_read_snapshot_if(
            &bucket,
            &key,
            None,
            crate::ObjectReadSnapshotMode::FullPayloadLayout,
            |_| Ok::<_, ()>(()),
        )
        .unwrap()
        .unwrap()
        .snapshot;
    let live = snapshot.stored.as_live().unwrap();
    let segment = snapshot.object_segments[0].clone();
    let active = cluster
        .acquire_object_payload_read(&bucket, &key, live.generation_id, [&segment])
        .unwrap();

    let server = Arc::new(
        StorageNodeServer::bind(StorageNodeProcessConfig {
            node_id: systematic_location.node_id(),
            cluster_epoch: epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join("disconnecting-storage-node"),
            default_ec_shape: ec_shape,
            pg_ids: vec![pg_id.get()],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: pg_id.get(),
                cluster_epoch: epoch,
                state: PgState::Active,
                primary_node_id: node_ids[0],
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            }],
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        })
        .unwrap(),
    );
    let shard_key = ShardKey::new(&segment_okh, generation_id.get(), 0);
    let server_ack = server
        .test_storage_node()
        .write_shard_file(
            data_pg_id.get(),
            &shard_key,
            &committed.encrypted.storage_bytes,
        )
        .unwrap();
    assert_eq!(
        server_ack,
        segment.shard_integrity().unwrap().expected_ack(0).unwrap()
    );
    server.set_response_frame_test_hook(Arc::new(|kind, _response| {
        if kind == crate::storage_rpc::StorageRpcMessageKind::ShardReadRange {
            panic!("disconnect after read-handle acquisition");
        }
    }));
    let serving = Arc::clone(&server);
    let join = thread::spawn(move || serving.accept_one());

    let mut selected = b"must be cleared".to_vec();
    let outcome = active
        .read_segment_payload_stored_range_into(&segment, 0..8, &mut selected)
        .unwrap();
    assert_eq!(
        outcome,
        crate::ObjectPayloadRangeReadOutcome::FullSegmentFallbackRequired
    );
    assert!(selected.is_empty());
    assert!(
        join.join().is_err(),
        "the storage node must disconnect after acquiring the exact read handle"
    );
    drop(server);

    let mut recovered = Vec::new();
    active
        .read_segment_payload_stored_bytes_into(&segment, &mut recovered)
        .unwrap();
    assert_eq!(recovered, committed.encrypted.storage_bytes);
}

#[test]
fn unix_object_payload_lease_release_reuses_the_session_connection() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(0);
    let pg_id = PgId::new(0);
    let epoch = ClusterEpoch::INITIAL;
    let socket_path = tmp.path().join("sockets").join("lease-reuse.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let _server = spawn_storage_node_server(
        StorageNodeServer::bind(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join("lease-reuse-node"),
            default_ec_shape: EcShape { k: 1, m: 0 },
            pg_ids: vec![pg_id.get()],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: pg_id.get(),
                cluster_epoch: epoch,
                state: PgState::Active,
                primary_node_id: node_id,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: vec![node_id],
            }],
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        })
        .unwrap(),
    );
    let client = UnixStorageNodeClient::with_endpoint_rpc_admission_settings_and_auth(
        node_id,
        epoch,
        crate::storage_rpc_transport::StorageRpcClientEndpoint::unix(socket_path),
        LocalUnixStorageNodeClientAdmissionSettings::DEFAULT,
        None,
    );
    let bucket = BucketName::new("lease-reuse-bucket").unwrap();
    let generation_id = GenerationId::new(1).unwrap();

    for attempt in 0..2 {
        let key = ObjectKey::new(format!("lease-reuse-key-{attempt}")).unwrap();
        let mut lease = object_payload_lease_route(&client, epoch, &bucket, &key, generation_id)
            .acquire_object_payload_lease(ObjectPayloadLeaseKind::BroadSnapshot)
            .unwrap()
            .expect("lease should be acquired");
        assert_eq!(client.idle_session_connection_count_for_test(), 0);
        assert_eq!(lease.release().unwrap(), 0);
        drop(lease);
        assert_eq!(
            client.idle_session_connection_count_for_test(),
            1,
            "released session should return its connection to the bounded idle pool"
        );
    }
}

#[test]
fn unix_object_payload_reclaim_fence_rejects_crossed_claim_authority() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(0);
    let pg_id = PgId::new(0);
    let epoch = ClusterEpoch::INITIAL;
    let ec_shape = EcShape { k: 1, m: 0 };
    let socket_path = tmp.path().join("sockets").join("reclaim-authority.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let _server = spawn_storage_node_server(
        StorageNodeServer::bind(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join("reclaim-authority-node"),
            default_ec_shape: ec_shape,
            pg_ids: vec![pg_id.get()],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: pg_id.get(),
                cluster_epoch: epoch,
                state: PgState::Active,
                primary_node_id: node_id,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: vec![node_id],
            }],
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        })
        .unwrap(),
    );
    let client = UnixStorageNodeClient::new(node_id, epoch, socket_path);
    let bucket = BucketName::new("reclaim-authority-bucket").unwrap();
    let key = ObjectKey::new("source").unwrap();
    let generation_id = GenerationId::new(1).unwrap();
    let first = ObjectPayloadReclaimClaimProof {
        bucket_incarnation_generation: 1,
        reclaim_kind: ObjectPayloadReclaimKind::ObjectSegments,
        claim_id: "claim-a".to_string(),
        owner_token: "owner-a".to_string(),
        cluster_epoch: epoch,
    };
    let second = ObjectPayloadReclaimClaimProof {
        claim_id: "claim-b".to_string(),
        owner_token: "owner-b".to_string(),
        ..first.clone()
    };

    assert!(
        object_payload_lease_route(&client, epoch, &bucket, &key, generation_id)
            .try_begin_object_payload_reclaim(&first)
            .unwrap()
    );
    let error = client
        .open_retained_object_payload_reclaim_route(epoch, &bucket, &key, generation_id, &second)
        .unwrap()
        .finish_object_payload_reclaim(false)
        .unwrap_err();
    assert!(matches!(
        error,
        StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        }
    ));
    assert!(
        object_payload_lease_route(&client, epoch, &bucket, &key, generation_id)
            .acquire_object_payload_lease(ObjectPayloadLeaseKind::ShardLocations)
            .unwrap()
            .is_none()
    );

    client
        .open_retained_object_payload_reclaim_route(epoch, &bucket, &key, generation_id, &first)
        .unwrap()
        .finish_object_payload_reclaim(true)
        .unwrap();
    assert!(
        object_payload_lease_route(&client, epoch, &bucket, &key, generation_id)
            .try_begin_object_payload_reclaim(&second)
            .unwrap()
    );
    let error = client
        .open_retained_object_payload_reclaim_route(epoch, &bucket, &key, generation_id, &first)
        .unwrap()
        .clear_object_payload_reclaim_fence()
        .unwrap_err();
    assert!(matches!(
        error,
        StoreError::StorageRpc {
            failure: StorageRpcErrorCode::PayloadDecode,
            ..
        }
    ));
    client
        .open_retained_object_payload_reclaim_route(epoch, &bucket, &key, generation_id, &second)
        .unwrap()
        .finish_object_payload_reclaim(false)
        .unwrap();
    let mut lease = object_payload_lease_route(&client, epoch, &bucket, &key, generation_id)
        .acquire_object_payload_lease(ObjectPayloadLeaseKind::ShardLocations)
        .unwrap()
        .expect("matching reclaim finish must remove the fence");
    assert_eq!(lease.release().unwrap(), 0);
}

fn assert_historical_pending_command_recovery_over_unix(
    pre_applied_node_count: usize,
    current_epoch_delta: u64,
    bucket_pg_command: bool,
    abandon_on_primary: bool,
) {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1)];
    let pg_id = PgId::new(0);
    let ec_shape = EcShape { k: 1, m: 0 };
    let command_epoch = ClusterEpoch::INITIAL;
    assert!(pre_applied_node_count <= node_ids.len());
    let current_epoch = ClusterEpoch::new(command_epoch.get() + current_epoch_delta).unwrap();
    let bucket = BucketName::new(format!(
        "unix-pending-recovery-{pre_applied_node_count}-{current_epoch_delta}"
    ))
    .unwrap();
    let precursor_bucket = BucketName::new(format!(
        "unix-pending-recovery-precursor-{pre_applied_node_count}-{current_epoch_delta}"
    ))
    .unwrap();
    let key = ObjectKey::new("key").unwrap();
    let precursor =
        create_bucket_metadata_command_with_epoch(pg_id, 1, precursor_bucket, command_epoch);
    let command = if bucket_pg_command {
        create_bucket_metadata_command_with_epoch(pg_id, 2, bucket.clone(), command_epoch)
    } else {
        MetadataCommandEnvelope::new(
            MetadataCommandId::new(
                command_epoch,
                pg_id,
                MetadataCommandLogIndex::new(2).unwrap(),
            ),
            MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
                bucket.clone(),
                key.clone(),
                crate::VersionId::from_u64(1),
            )),
        )
    };
    let pending = crate::control_plane::PendingMetadataCommandObservation::new(
        command_epoch,
        std::num::NonZeroU64::new(2).unwrap(),
        command.checksum_crc64(),
    );
    let recovery =
        crate::control_plane::PendingMetadataCommandRecovery::new(NodeId::new(0), pending);
    let historical_route = StorageNodePgRoute {
        pg_id: pg_id.get(),
        cluster_epoch: command_epoch,
        state: PgState::Active,
        primary_node_id: NodeId::new(0),
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: node_ids.to_vec(),
    };
    let current_route = StorageNodePgRoute {
        pg_id: pg_id.get(),
        cluster_epoch: current_epoch,
        state: PgState::Peering,
        primary_node_id: NodeId::new(0),
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: node_ids.to_vec(),
    };

    let mut client_configs = Vec::new();
    let mut server_configs = Vec::new();
    for node_id in node_ids {
        let data_dir = tmp
            .path()
            .join(format!("historical-recovery-node-{}", node_id.as_u32()));
        let socket_path = tmp.path().join("sockets").join(format!(
            "historical-recovery-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        {
            let node =
                SharedStorageNode::open_with_default_ec_shape(&data_dir, &[pg_id.get()], ec_shape)
                    .unwrap();
            let pg = node.get_pg(pg_id.get()).unwrap();
            pg.apply_metadata_command_and_record(NodeId::new(0).as_u32(), &precursor)
                .unwrap();
            if node_id == NodeId::new(0) {
                pg.try_insert_pending_metadata_command_slot(
                    NodeId::new(0).as_u32(),
                    &command,
                    Some(&bucket),
                )
                .unwrap();
                if abandon_on_primary {
                    pg.record_metadata_command_abandoned(NodeId::new(0).as_u32(), &command)
                        .unwrap();
                }
            }
            if !abandon_on_primary && (node_id.as_u32() as usize) < pre_applied_node_count {
                pg.apply_metadata_command_and_record(NodeId::new(0).as_u32(), &command)
                    .unwrap();
            }
        }
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        ));
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::until_ms_saturating(
                crate::clock::current_time_millis().saturating_add(60_000),
            ),
            data_dir,
            default_ec_shape: ec_shape,
            pg_ids: vec![pg_id.get()],
            socket_path,
            pg_routes: vec![current_route.clone()],
            historical_pg_routes: vec![historical_route.clone()],
            pending_metadata_command_recoveries: vec![(pg_id, recovery)],
        });
    }

    let mut server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        server_guards.push(spawn_storage_node_server(
            StorageNodeServer::bind(config).unwrap(),
        ));
    }
    let mut historical_map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        NodeId::new(0),
        node_ids,
        &[pg_id.get()],
        ec_shape,
        command_epoch,
        [LocalPgRoute::from(&PgRouteSnapshot::reconstructed(
            command_epoch,
            pg_id,
            NodeId::new(0),
            node_ids.to_vec(),
            PgState::Active,
        ))],
    )
    .unwrap();
    historical_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let cluster = StorageCluster::from_static_local_map(Arc::new(historical_map)).unwrap();

    let outcome = cluster
        .drain_pending_metadata_command_with_authorized_recovery_route(pg_id, &command, &cluster)
        .unwrap();
    assert_eq!(
        outcome,
        if abandon_on_primary {
            PendingMetadataCommandOutcome::Abandoned
        } else {
            PendingMetadataCommandOutcome::Applied
        }
    );
    drop(cluster);
    drop(server_guards);

    let mut expected_replica_state = None;
    for config in server_configs {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &[pg_id.get()],
            ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(pg_id.get()).unwrap();
        let replica_state = pg.metadata_command_replica_state().unwrap();
        assert_eq!(
            replica_state.applied_log_index,
            2,
            "node {} did not converge the historical command",
            config.node_id.as_u32()
        );
        if let Some(expected) = expected_replica_state {
            assert_eq!(
                replica_state,
                expected,
                "node {} converged to a different metadata command replica state",
                config.node_id.as_u32()
            );
        } else {
            expected_replica_state = Some(replica_state);
        }
        assert_eq!(
            pg.metadata_command_abandoned(config.node_id.as_u32(), &command)
                .unwrap(),
            abandon_on_primary,
            "node {} retained the wrong abandonment state",
            config.node_id.as_u32()
        );
        if bucket_pg_command && !abandon_on_primary {
            let bucket_info = crate::PgMetadataStore::head_bucket(&*pg, &bucket).unwrap();
            assert_eq!(bucket_info.name, bucket);
        } else if !bucket_pg_command {
            assert_eq!(
                crate::PgMetadataStore::next_version_id(&*pg, &bucket, &key).unwrap(),
                crate::VersionId::from_u64(if abandon_on_primary { 1 } else { 2 }),
                "node {} did not apply the object-version reservation",
                config.node_id.as_u32()
            );
        } else {
            assert!(crate::PgMetadataStore::head_bucket(&*pg, &bucket).is_err());
        }
        if config.node_id == NodeId::new(0) {
            assert!(
                pg.pending_metadata_command_envelope(NodeId::new(0).as_u32(), command_epoch)
                    .unwrap()
                    .is_none(),
                "historical primary retained the terminal pending slot"
            );
        }
    }
}

fn assert_current_pending_command_abandonment_fans_out_over_unix() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1)];
    let pg_id = PgId::new(0);
    let ec_shape = EcShape { k: 1, m: 0 };
    let cluster_epoch = ClusterEpoch::INITIAL;
    let bucket = BucketName::new("unix-current-abandonment").unwrap();
    let precursor = create_bucket_metadata_command_with_epoch(
        pg_id,
        1,
        BucketName::new("unix-current-abandonment-precursor").unwrap(),
        cluster_epoch,
    );
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            cluster_epoch,
            pg_id,
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        MetadataCommandPayload::ReserveObjectVersion(ReserveObjectVersionCommand::new(
            bucket.clone(),
            ObjectKey::new("key").unwrap(),
            crate::VersionId::from_u64(1),
        )),
    );
    let route = StorageNodePgRoute {
        pg_id: pg_id.get(),
        cluster_epoch,
        state: PgState::Active,
        primary_node_id: NodeId::new(0),
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: node_ids.to_vec(),
    };

    let mut client_configs = Vec::new();
    let mut server_configs = Vec::new();
    for node_id in node_ids {
        let data_dir = tmp
            .path()
            .join(format!("current-abandonment-node-{}", node_id.as_u32()));
        let socket_path = tmp.path().join("sockets").join(format!(
            "current-abandonment-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        {
            let node =
                SharedStorageNode::open_with_default_ec_shape(&data_dir, &[pg_id.get()], ec_shape)
                    .unwrap();
            let pg = node.get_pg(pg_id.get()).unwrap();
            pg.apply_metadata_command_and_record(NodeId::new(0).as_u32(), &precursor)
                .unwrap();
            if node_id == NodeId::new(0) {
                pg.try_insert_pending_metadata_command_slot(
                    node_id.as_u32(),
                    &command,
                    Some(&bucket),
                )
                .unwrap();
                pg.record_metadata_command_abandoned(node_id.as_u32(), &command)
                    .unwrap();
            }
        }
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        ));
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch,
            route_map_validity: RouteMapValidity::until_ms_saturating(
                crate::clock::current_time_millis().saturating_add(60_000),
            ),
            data_dir,
            default_ec_shape: ec_shape,
            pg_ids: vec![pg_id.get()],
            socket_path,
            pg_routes: vec![route.clone()],
            historical_pg_routes: Vec::new(),
            pending_metadata_command_recoveries: Vec::new(),
        });
    }

    let server_guards = server_configs
        .iter()
        .cloned()
        .map(|config| spawn_storage_node_server(StorageNodeServer::bind(config).unwrap()))
        .collect::<Vec<_>>();
    let mut map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        NodeId::new(0),
        node_ids,
        &[pg_id.get()],
        ec_shape,
        cluster_epoch,
        [LocalPgRoute::from(&PgRouteSnapshot::reconstructed(
            cluster_epoch,
            pg_id,
            NodeId::new(0),
            node_ids.to_vec(),
            PgState::Active,
        ))],
    )
    .unwrap();
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();

    assert_eq!(
        cluster
            .drain_pending_metadata_command_with_recovery_gate(pg_id, &command)
            .unwrap(),
        PendingMetadataCommandOutcome::Abandoned
    );
    drop(cluster);
    drop(server_guards);

    for config in server_configs {
        let node = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &[pg_id.get()],
            ec_shape,
        )
        .unwrap();
        let pg = node.get_pg(pg_id.get()).unwrap();
        assert!(
            pg.metadata_command_abandoned(config.node_id.as_u32(), &command)
                .unwrap(),
            "node {} did not retain the current-route tombstone",
            config.node_id.as_u32()
        );
        if config.node_id == NodeId::new(0) {
            assert!(
                pg.pending_metadata_command_envelope(config.node_id.as_u32(), cluster_epoch)
                    .unwrap()
                    .is_none(),
                "current primary retained the terminal pending slot"
            );
        }
    }
}

#[test]
fn unix_historical_recovery_clears_fully_applied_pending_command() {
    assert_historical_pending_command_recovery_over_unix(2, 1, true, false);
}

#[test]
fn unix_historical_recovery_converges_partial_pending_command() {
    assert_historical_pending_command_recovery_over_unix(1, 1, false, false);
}

#[test]
fn unix_historical_recovery_fans_out_primary_abandonment_to_replica() {
    assert_historical_pending_command_recovery_over_unix(0, 1, false, true);
}

#[test]
fn unix_current_route_fans_out_primary_abandonment_to_replica() {
    assert_current_pending_command_abandonment_fans_out_over_unix();
}

#[test]
fn unix_historical_recovery_reissues_then_cleans_stale_direct_put_generation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(0);
    let node_ids = [node_id];
    let pg_ids = [0, 1];
    let ec_shape = EcShape { k: 1, m: 0 };
    let command_epoch = ClusterEpoch::INITIAL;
    let current_epoch = ClusterEpoch::new(command_epoch.get() + 1).unwrap();
    let placement_map = LocalClusterMap::open_frontend_topology_only_with_epoch(
        node_id,
        node_ids,
        &pg_ids,
        ec_shape,
        command_epoch,
    )
    .unwrap();
    let (bucket, key, pg_id, bucket_pg_id) = (0..1_000)
        .find_map(|index| {
            let bucket = BucketName::new(format!("unix-reissued-stream-cleanup-{index}")).unwrap();
            let key = ObjectKey::new("object").unwrap();
            let bucket_pg_id = PgId::new(placement_map.bucket_pg_for(&bucket));
            let pg_id = PgId::new(placement_map.object_pg_for(&bucket, &key));
            (bucket_pg_id != pg_id).then_some((bucket, key, pg_id, bucket_pg_id))
        })
        .expect("two-PG topology must place one test object separately from its bucket metadata");
    drop(placement_map);
    let session_id =
        crate::SessionId::try_from("78787878787878787878787878787878".to_string()).unwrap();
    let now_ms = crate::clock::current_time_millis();
    let source = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            command_epoch,
            pg_id,
            MetadataCommandLogIndex::new(1).unwrap(),
        ),
        crate::tests::direct_put_recovery_source_payload(
            pg_id,
            session_id.clone(),
            crate::BucketWriteReservationProof {
                bucket: bucket.clone(),
                reservation_id: "missing-recovery-reservation".to_string(),
                owner_token: "recovery-owner".to_string(),
                cluster_epoch: command_epoch,
                bucket_execution_generation: 1,
                bucket_incarnation_generation: 1,
                operation_kind:
                    crate::metadata_command::PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND
                        .to_string(),
                created_at: now_ms,
                lease_deadline: now_ms.saturating_add(60_000),
                target_context: Some(key.as_str().to_string()),
            },
            key.clone(),
            now_ms,
        ),
    );
    let reissued = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            command_epoch,
            pg_id,
            MetadataCommandLogIndex::new(2).unwrap(),
        ),
        source.payload().clone(),
    );
    let cleanup = MetadataCommandEnvelope::new(
        MetadataCommandId::new(
            command_epoch,
            pg_id,
            MetadataCommandLogIndex::new(3).unwrap(),
        ),
        source
            .payload()
            .abandoned_recovery_follow_up()
            .expect("valid terminal operation")
            .expect("Direct PUT requires generation cleanup"),
    );
    let pending = crate::control_plane::PendingMetadataCommandObservation::new(
        command_epoch,
        std::num::NonZeroU64::MIN,
        source.checksum_crc64(),
    );
    let recovery = crate::control_plane::PendingMetadataCommandRecovery::new(node_id, pending);
    let historical_routes = pg_ids.map(|raw_pg_id| StorageNodePgRoute {
        pg_id: raw_pg_id,
        cluster_epoch: command_epoch,
        state: PgState::Active,
        primary_node_id: node_id,
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: node_ids.to_vec(),
    });
    let current_routes = pg_ids.map(|raw_pg_id| StorageNodePgRoute {
        pg_id: raw_pg_id,
        cluster_epoch: current_epoch,
        state: if raw_pg_id == pg_id.get() {
            PgState::Peering
        } else {
            PgState::Active
        },
        primary_node_id: node_id,
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: node_ids.to_vec(),
    });
    let data_dir = tmp.path().join("reissued-stream-cleanup-node");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("reissued-stream-cleanup.sock");
    private_socket_dir(socket_path.parent().unwrap());
    {
        let node =
            SharedStorageNode::open_with_default_ec_shape(&data_dir, &pg_ids, ec_shape).unwrap();
        let owner = crate::OwnerIdentity::from_principal("owner");
        let acl_grants = crate::AclGrants::default();
        let create_bucket = crate::CreateBucketConfig {
            name: bucket.as_str(),
            owner_principal: &owner.principal,
            owner_canonical_id: &owner.canonical_id,
            acl_grants: &acl_grants,
            public_read: false,
            public_write: false,
            versioning: crate::BucketVersioningState::Disabled,
            object_lock: crate::BucketObjectLockConfig::default(),
            ownership_controls: crate::BucketOwnershipControls {
                object_ownership: crate::BucketObjectOwnership::ObjectWriter,
            },
        };
        for raw_pg_id in pg_ids {
            let pg = node.get_pg(raw_pg_id).unwrap();
            pg.create_bucket_with_config(&create_bucket).unwrap();
            pg.refresh_metadata_command_state_digest().unwrap();
        }
        let pg = node.get_pg(pg_id.get()).unwrap();
        crate::PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &session_id)
            .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.try_insert_pending_metadata_command_slot(node_id.as_u32(), &source, Some(&bucket))
            .unwrap();
    }
    let route_map_validity = RouteMapValidity::until_ms_saturating(now_ms.saturating_add(60_000));
    let initial_server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: command_epoch,
        route_map_validity,
        data_dir: data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: pg_ids.to_vec(),
        socket_path: socket_path.clone(),
        pg_routes: historical_routes.to_vec(),
        historical_pg_routes: Vec::new(),
        pending_metadata_command_recoveries: Vec::new(),
    };
    let server = Arc::new(StorageNodeServer::bind(initial_server_config).unwrap());
    let server_guard = spawn_shared_storage_node_server(Arc::clone(&server));
    let client_config = LocalUnixStorageNodeClientConfig::new(node_id, socket_path);

    let historical_snapshots: Vec<_> = pg_ids
        .map(|raw_pg_id| {
            PgRouteSnapshot::reconstructed(
                command_epoch,
                PgId::new(raw_pg_id),
                node_id,
                node_ids.to_vec(),
                PgState::Active,
            )
        })
        .into();
    let mut historical_map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        node_id,
        node_ids,
        &pg_ids,
        ec_shape,
        command_epoch,
        historical_snapshots.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    historical_map
        .install_unix_storage_node_clients([client_config.clone()])
        .unwrap();
    let historical_cluster =
        StorageCluster::from_static_local_map(Arc::new(historical_map)).unwrap();
    let conflict = MetadataCommandEnvelope::new(
        source.id(),
        MetadataCommandPayload::ReserveObjectGeneration(ReserveObjectGenerationCommand::new(
            bucket.clone(),
            ObjectKey::new("conflicting-object").unwrap(),
            crate::SessionId::try_from("79797979797979797979797979797979".to_string()).unwrap(),
            GenerationId::MIN,
            now_ms,
        )),
    );
    historical_cluster
        .test_apply_metadata_command_to_acting_set_from_origin(node_id, &conflict)
        .unwrap();

    server
        .install_control_plane_runtime_config(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity,
            data_dir: data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: server_guard.socket_path.clone(),
            pg_routes: current_routes.to_vec(),
            historical_pg_routes: historical_routes.to_vec(),
            pending_metadata_command_recoveries: vec![(pg_id, recovery)],
        })
        .unwrap();

    let current_snapshots: Vec<_> = pg_ids
        .map(|raw_pg_id| {
            PgRouteSnapshot::reconstructed(
                current_epoch,
                PgId::new(raw_pg_id),
                node_id,
                node_ids.to_vec(),
                if raw_pg_id == pg_id.get() {
                    PgState::Peering
                } else {
                    PgState::Active
                },
            )
        })
        .into();
    let mut current_map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        node_id,
        node_ids,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_snapshots.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(historical_snapshots);
    current_map
        .install_unix_storage_node_clients([client_config])
        .unwrap();
    let current_cluster = StorageCluster::from_static_local_map(Arc::new(current_map)).unwrap();

    let recovery_outcome = historical_cluster
        .drain_pending_metadata_command_with_authorized_recovery_route(
            pg_id,
            &source,
            &current_cluster,
        )
        .unwrap();
    assert_eq!(recovery_outcome, PendingMetadataCommandOutcome::Abandoned);
    drop(historical_cluster);
    drop(current_cluster);
    drop(server_guard);

    let node = SharedStorageNode::open_with_default_ec_shape(&data_dir, &pg_ids, ec_shape).unwrap();
    let pg = node.get_pg(pg_id.get()).unwrap();
    assert!(pg
        .metadata_command_abandoned(node_id.as_u32(), &reissued)
        .unwrap());
    assert_eq!(
        pg.metadata_command_replica_state()
            .unwrap()
            .applied_log_index,
        cleanup.id().log_index().get()
    );
    assert_eq!(
        pg.pending_metadata_command_envelope(node_id.as_u32(), command_epoch)
            .unwrap(),
        None
    );
    assert!(matches!(
        crate::PgMetadataStore::get_object_generation_reservation(&*pg, &bucket, &key, &session_id,),
        Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
    assert_ne!(pg_id, bucket_pg_id);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]

    #[test]
    fn prop_unix_historical_recovery_converges_every_applied_prefix_across_epoch_gaps(
        pre_applied_node_count in 0_usize..=2,
        current_epoch_delta in 1_u64..32,
        bucket_pg_command in any::<bool>(),
    ) {
        assert_historical_pending_command_recovery_over_unix(
            pre_applied_node_count,
            current_epoch_delta,
            bucket_pg_command,
            false,
        );
    }
}

#[test]
fn payload_shard_writes_route_through_pluggable_shard_client() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0], ec_shape).unwrap();
    let recording_client = Arc::new(RecordingPlacedShardClient::new(NodeId::new(1)));
    let recording_client_for_assert = Arc::clone(&recording_client);
    map.replace_shard_client_for_tests(NodeId::new(1), recording_client);

    let data_pg_id = DataPgId::new_for_test(PgId::new(0));
    let key = ShardKey::new(&[0x41; 16], 77, 0);
    let location = ShardLocation::new(
        ClusterEpoch::INITIAL,
        data_pg_id,
        key.shard_index(),
        NodeId::new(1),
    );
    let payload = b"remote-shard-client-plumbing";
    let ack = map
        .write_payload_shard(ClusterEpoch::INITIAL, location, &key, payload)
        .unwrap();

    assert_eq!(ack.stored_size, payload.len() as u64);
    assert_eq!(ack.crc64, checksum::crc64::checksum(payload));
    let writes = recording_client_for_assert
        .writes
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0], (data_pg_id, key, payload.to_vec()));
}

struct RecordingShardAckClient {
    records: Mutex<Vec<(DataPgId, ShardKey, WriteAck)>>,
    validates: Mutex<Vec<(DataPgId, ShardKey, WriteAck)>>,
}

struct RecordingRetainedShardAckRoute;

struct RecordingShardAckRoute<'a> {
    client: &'a RecordingShardAckClient,
    data_pg_id: DataPgId,
}

impl RecordingShardAckClient {
    fn new() -> Self {
        Self {
            records: Mutex::new(Vec::new()),
            validates: Mutex::new(Vec::new()),
        }
    }
}

impl ShardAckNodeClient for RecordingShardAckClient {
    fn open_shard_ack_route(
        &self,
        _route_cluster_epoch: ClusterEpoch,
        data_pg_id: DataPgId,
    ) -> Result<Box<dyn ShardAckRoute + '_>, StoreError> {
        Ok(Box::new(RecordingShardAckRoute {
            client: self,
            data_pg_id,
        }))
    }
}

impl ShardAckRoute for RecordingShardAckRoute<'_> {
    fn register_shard_acks_with_effect_fence(
        &self,
        shard_batch: &[(&ShardKey, WriteAck)],
        effect_fence: AdmittedRouteEffectFence,
    ) -> Result<(), StoreError> {
        effect_fence.require_valid_for(effect_fence.cluster_epoch())?;
        self.register_shard_acks(shard_batch)
    }

    fn register_shard_acks(&self, shard_batch: &[(&ShardKey, WriteAck)]) -> Result<(), StoreError> {
        let mut records = self
            .client
            .records
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for (key, ack) in shard_batch {
            records.push((self.data_pg_id, (*key).clone(), *ack));
        }
        Ok(())
    }

    fn validate_shard_ack(&self, key: &ShardKey, ack: WriteAck) -> Result<(), StoreError> {
        self.client
            .validates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((self.data_pg_id, key.clone(), ack));
        Ok(())
    }

    fn load_shard_ack(&self, _key: &ShardKey) -> Result<WriteAck, StoreError> {
        Err(StoreError::NotFound)
    }

    fn delete_shard_ack(&self, _key: &ShardKey) -> Result<(), StoreError> {
        Err(StoreError::NotFound)
    }

    fn record_placed_segment_shard_repair(
        &self,
        _work_item: &PlacedSegmentShardRepairWorkItem,
        _last_error: Option<&str>,
    ) -> Result<(), StoreError> {
        Ok(())
    }

    fn list_placed_segment_shard_repairs(
        &self,
    ) -> Result<Vec<PlacedSegmentShardRepairRecord>, StoreError> {
        Ok(Vec::new())
    }

    fn acquire_placed_segment_shard_repair_claim(
        &self,
        _request: &PlacedSegmentShardRepairClaimAcquire,
    ) -> Result<Option<PlacedSegmentShardRepairClaimRecord>, StoreError> {
        Ok(None)
    }

    fn complete_placed_segment_shard_repair_claim(
        &self,
        _claim: &PlacedSegmentShardRepairClaimRecord,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }

    fn record_placed_segment_shard_repair_claim_error(
        &self,
        _claim: &PlacedSegmentShardRepairClaimRecord,
        _last_error: &str,
        _next_attempt_after: u64,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }

    fn resolve_placed_segment_shard_repair(
        &self,
        _work_item: &PlacedSegmentShardRepairWorkItem,
    ) -> Result<(), StoreError> {
        Ok(())
    }

    fn record_placed_segment_shard_backfill(
        &self,
        _work_item: &PlacedSegmentShardBackfillWorkItem,
        _remaining_tolerance: u8,
        _last_error: Option<&str>,
    ) -> Result<(), StoreError> {
        Ok(())
    }

    fn list_placed_segment_shard_backfills(
        &self,
    ) -> Result<Vec<PlacedSegmentShardBackfillRecord>, StoreError> {
        Ok(Vec::new())
    }

    fn count_placed_segment_shard_backfills(&self) -> Result<usize, StoreError> {
        Ok(0)
    }

    fn placed_segment_shard_backfill_exists(
        &self,
        _work_item: &PlacedSegmentShardBackfillWorkItem,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }

    fn acquire_placed_segment_shard_backfill_claim(
        &self,
        _request: &PlacedSegmentShardBackfillClaimAcquire,
    ) -> Result<Option<PlacedSegmentShardBackfillClaimRecord>, StoreError> {
        Ok(None)
    }

    fn complete_placed_segment_shard_backfill_claim(
        &self,
        _claim: &PlacedSegmentShardBackfillClaimRecord,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }

    fn record_placed_segment_shard_backfill_claim_error(
        &self,
        _claim: &PlacedSegmentShardBackfillClaimRecord,
        _last_error: &str,
        _next_attempt_after: u64,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }

    fn resolve_placed_segment_shard_backfill(
        &self,
        _work_item: &PlacedSegmentShardBackfillWorkItem,
    ) -> Result<(), StoreError> {
        Ok(())
    }
}

impl RetainedShardAckNodeClient for RecordingShardAckClient {
    fn open_retained_shard_ack_route(
        &self,
        _route_cluster_epoch: ClusterEpoch,
        _data_pg_id: DataPgId,
        _key: &ShardKey,
    ) -> Result<Box<dyn RetainedShardAckRoute + '_>, StoreError> {
        Ok(Box::new(RecordingRetainedShardAckRoute))
    }
}

impl RetainedShardAckRoute for RecordingRetainedShardAckRoute {
    fn load_written_shard_ack_for_historical_inspection(&self) -> Result<WriteAck, StoreError> {
        Err(StoreError::NotFound)
    }

    fn delete_retained_shard_ack(&self, _revocation_cutoff: Option<u64>) -> Result<(), StoreError> {
        Err(StoreError::NotFound)
    }
}

#[test]
fn metadata_pg_primary_exposes_pluggable_shard_ack_client() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0, 1], ec_shape).unwrap();
    let recording_client = Arc::new(RecordingShardAckClient::new());
    let recording_client_for_assert = Arc::clone(&recording_client);
    map.replace_shard_ack_client_for_tests(NodeId::new(2), recording_client);
    set_route_primary(&mut map, 1, NodeId::new(2));

    let pg_id = PgId::new(1);
    let data_pg_id = DataPgId::new_for_test(pg_id);
    let key = ShardKey::new(&[0x51; 16], 88, 0);
    let ack = WriteAck {
        crc64: 1234,
        stored_size: 5678,
    };
    let node = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, pg_id)
        .unwrap();
    let route = node
        .shard_ack_client()
        .open_shard_ack_route(ClusterEpoch::INITIAL, data_pg_id)
        .unwrap();
    route.register_shard_acks(&[(&key, ack)]).unwrap();
    route.validate_shard_ack(&key, ack).unwrap();

    assert_eq!(
        *recording_client_for_assert
            .records
            .lock()
            .unwrap_or_else(|e| e.into_inner()),
        vec![(data_pg_id, key.clone(), ack)]
    );
    assert_eq!(
        *recording_client_for_assert
            .validates
            .lock()
            .unwrap_or_else(|e| e.into_inner()),
        vec![(data_pg_id, key, ack)]
    );
}

#[derive(Default)]
struct ReadHandleEvents {
    acquires: Mutex<Vec<Vec<ShardLocation>>>,
    releases: Mutex<Vec<Vec<ShardLocation>>>,
}

struct RecordingReadHandleClient {
    fail_acquire: bool,
    events: Arc<ReadHandleEvents>,
}

impl RecordingReadHandleClient {
    fn new(fail_acquire: bool) -> Self {
        Self {
            fail_acquire,
            events: Arc::new(ReadHandleEvents::default()),
        }
    }
}

struct RecordingReadHandleLease {
    locations: Vec<ShardLocation>,
    events: Arc<ReadHandleEvents>,
    released: bool,
}

struct RecordingReadHandleRoute {
    fail_acquire: bool,
    locations: Vec<ShardLocation>,
    events: Arc<ReadHandleEvents>,
}

impl ShardReadHandleNodeClient for RecordingReadHandleClient {
    fn open_shard_read_handle_route(
        &self,
        _route_cluster_epoch: ClusterEpoch,
        _read_operation_id: &str,
        entries: Vec<(ShardLocation, ShardKey)>,
    ) -> Result<Box<dyn crate::node_client::ShardReadHandleRoute + '_>, StoreError> {
        let locations: Vec<ShardLocation> = entries.iter().map(|(location, _)| *location).collect();
        Ok(Box::new(RecordingReadHandleRoute {
            fail_acquire: self.fail_acquire,
            locations,
            events: Arc::clone(&self.events),
        }))
    }
}

impl crate::node_client::ShardReadHandleRoute for RecordingReadHandleRoute {
    fn acquire(
        self: Box<Self>,
    ) -> Result<Box<dyn crate::node_client::ShardReadHandleLease>, StoreError> {
        self.events
            .acquires
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(self.locations.clone());
        if self.fail_acquire {
            return Err(StoreError::Io {
                context: "recording read handle acquire",
                source: std::io::Error::from(std::io::ErrorKind::WouldBlock),
            });
        }
        Ok(Box::new(RecordingReadHandleLease {
            locations: self.locations,
            events: Arc::clone(&self.events),
            released: false,
        }))
    }
}

impl crate::node_client::ShardReadHandleLease for RecordingReadHandleLease {
    fn read_placed_shard_range_into(
        &mut self,
        _location: ShardLocation,
        _key: &ShardKey,
        _expected_ack: WriteAck,
        _offset: u64,
        _dst: &mut [u8],
    ) -> Result<(), StoreError> {
        Err(StoreError::RouteCapabilitySubjectMismatch {
            operation: "recording read-handle lease does not provide shard data",
        })
    }

    fn release(&mut self) -> Result<(), StoreError> {
        if !self.released {
            self.events
                .releases
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(self.locations.clone());
            self.released = true;
        }
        Ok(())
    }
}

#[test]
fn partial_multi_node_read_handle_acquire_failure_releases_prior_handles() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0], ec_shape).unwrap();
    let ok_client = Arc::new(RecordingReadHandleClient::new(false));
    let ok_events = Arc::clone(&ok_client.events);
    let failing_client = Arc::new(RecordingReadHandleClient::new(true));
    let failing_events = Arc::clone(&failing_client.events);
    map.replace_shard_read_handle_client_for_tests(NodeId::new(1), ok_client);
    map.replace_shard_read_handle_client_for_tests(NodeId::new(2), failing_client);

    let data_pg_id = DataPgId::new_for_test(PgId::new(0));
    let key_0 = ShardKey::new(&[0x57; 16], 91, 0);
    let key_1 = ShardKey::new(&[0x58; 16], 91, 1);
    let location_0 = ShardLocation::new(
        ClusterEpoch::INITIAL,
        data_pg_id,
        key_0.shard_index(),
        NodeId::new(1),
    );
    let location_1 = ShardLocation::new(
        ClusterEpoch::INITIAL,
        data_pg_id,
        key_1.shard_index(),
        NodeId::new(2),
    );

    let err = match map.acquire_payload_shard_read_handles(
        ClusterEpoch::INITIAL,
        &[(location_0, key_0), (location_1, key_1)],
    ) {
        Ok(_) => panic!("expected later-node read handle acquire to fail"),
        Err(error) => error,
    };

    assert!(matches!(
        err,
        ShardIoError::Store {
            node_id: 2,
            pg_id: 0,
            ..
        }
    ));
    assert_eq!(
        *ok_events.acquires.lock().unwrap_or_else(|e| e.into_inner()),
        vec![vec![location_0]]
    );
    assert_eq!(
        *ok_events.releases.lock().unwrap_or_else(|e| e.into_inner()),
        vec![vec![location_0]]
    );
    assert_eq!(
        *failing_events
            .acquires
            .lock()
            .unwrap_or_else(|e| e.into_inner()),
        vec![vec![location_1]]
    );
    assert!(failing_events
        .releases
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .is_empty());
}

fn private_socket_dir(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn unix_shard_clients_route_payload_io_and_ack_rows_to_storage_node() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let frontend_dir = tmp.path().join("frontend");
    let mut map = LocalClusterMap::open(&frontend_dir, &node_ids, &[0], ec_shape).unwrap();
    set_route_primary(&mut map, 0, NodeId::new(1));

    let socket_path = tmp.path().join("sockets").join("node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id: NodeId::new(1),
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: tmp.path().join("remote-node-1"),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: NodeId::new(1),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: node_ids.to_vec(),
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = Arc::new(StorageNodeServer::bind(server_config.clone()).unwrap());
    let server_guard = spawn_shared_storage_node_server(Arc::clone(&server));
    map.install_unix_shard_clients([LocalUnixShardNodeClientConfig::new(
        NodeId::new(1),
        socket_path,
    )])
    .unwrap();

    let data_pg_id = DataPgId::new_for_test(PgId::new(0));
    let key = ShardKey::new(&[0x61; 16], 99, 0);
    let location = ShardLocation::new(
        ClusterEpoch::INITIAL,
        data_pg_id,
        key.shard_index(),
        NodeId::new(1),
    );
    let payload = b"payload routed over unix socket";
    let ack = map
        .write_payload_shard(ClusterEpoch::INITIAL, location, &key, payload)
        .unwrap();
    let primary = map
        .metadata_pg_primary_node(ClusterEpoch::INITIAL, PgId::new(0))
        .unwrap();
    let route = primary
        .shard_ack_client()
        .open_shard_ack_route(ClusterEpoch::INITIAL, data_pg_id)
        .unwrap();
    route.register_shard_acks(&[(&key, ack)]).unwrap();
    route.validate_shard_ack(&key, ack).unwrap();
    assert_eq!(
        map.read_payload_shard(ClusterEpoch::INITIAL, location, &key, ack)
            .unwrap(),
        payload
    );
    assert_eq!(server.read_handle_count(location), 0);
    let mut read_into = vec![0; payload.len()];
    map.read_payload_shard_into(ClusterEpoch::INITIAL, location, &key, ack, &mut read_into)
        .unwrap();
    assert_eq!(read_into, payload);
    assert_eq!(server.read_handle_count(location), 0);
    let scan = map
        .node(NodeId::new(1))
        .unwrap()
        .shard_scavenger_client()
        .open_shard_scavenger_data_route(ClusterEpoch::INITIAL, data_pg_id)
        .and_then(|route| route.list_scavenger_shard_files())
        .unwrap();
    assert_eq!(scan.files.len(), 1);
    assert_eq!(scan.files[0].key, key);
    assert_eq!(scan.files[0].size, payload.len() as u64);
    assert!(scan.errors.is_empty());
    assert!(map
        .node(NodeId::new(1))
        .unwrap()
        .storage_node()
        .list_scavenger_shard_files(0)
        .unwrap()
        .files
        .is_empty());
    let remote_rows = map
        .node(NodeId::new(1))
        .unwrap()
        .shard_scavenger_client()
        .open_shard_scavenger_data_route(ClusterEpoch::INITIAL, data_pg_id)
        .and_then(|route| route.list_scavenger_shard_rows())
        .unwrap();
    assert_eq!(remote_rows.len(), 1);
    assert_eq!(remote_rows[0].key, key);
    assert_eq!(remote_rows[0].ack, ack);
    assert!(map
        .node(NodeId::new(1))
        .unwrap()
        .storage_node()
        .get_pg(0)
        .unwrap()
        .list_scavenger_shard_rows()
        .unwrap()
        .is_empty());
    let observation_key = crate::ShardScavengerObservationKey {
        node_id: 1,
        data_pg_id: 0,
        shard_index: key.shard_index(),
        shard_key: key.clone(),
    };
    let observation_route = map
        .node(NodeId::new(1))
        .unwrap()
        .shard_scavenger_observation_client()
        .open_shard_scavenger_observation_route(data_pg_id)
        .unwrap();
    observation_route
        .record_shard_scavenger_observation(&crate::ShardScavengerObservationRecord {
            key: observation_key.clone(),
            data_size: Some(payload.len() as u64),
            crc64: Some(ack.crc64),
            file_exists: true,
            shard_row_exists: true,
            reason: crate::ShardScavengerObservationReason::UnreferencedShardRowAndFile,
            last_error: None,
        })
        .unwrap();
    let observations = observation_route
        .list_shard_scavenger_observations()
        .unwrap();
    assert_eq!(observations.len(), 1);
    assert_eq!(observations[0].key, observation_key);
    assert!(map
        .node(NodeId::new(1))
        .unwrap()
        .storage_node()
        .get_pg(0)
        .unwrap()
        .list_shard_scavenger_observations()
        .unwrap()
        .is_empty());
    observation_route
        .resolve_shard_scavenger_observation(&observation_key)
        .unwrap();
    let missing_key = ShardKey::new(&[0x62; 16], 100, 0);
    let err = map
        .read_payload_shard(ClusterEpoch::INITIAL, location, &missing_key, ack)
        .unwrap_err();
    assert!(matches!(
        err,
        ShardIoError::Store {
            source: StoreError::NotFound,
            ..
        }
    ));
    assert_eq!(server.read_handle_count(location), 0);
    map.delete_payload_shard(ClusterEpoch::INITIAL, location, &key)
        .unwrap();
    drop(server_guard);
    drop(server);

    let remote = SharedStorageNode::open_with_default_ec_shape(
        &server_config.data_dir,
        &server_config.pg_ids,
        server_config.default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote.get_pg(0).unwrap();
    remote_pg.validate_written_shard_ack(&key, ack).unwrap();
    assert!(matches!(
        map.node(NodeId::new(1))
            .unwrap()
            .storage_node()
            .read_shard_file(0, &key),
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        remote.read_shard_file(0, &key),
        Err(StoreError::NotFound)
    ));
}

#[test]
fn frontend_unix_shard_mode_uses_storage_node_owned_data_dir() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let remote_data_dir = tmp.path().join("remote-node-1-owned");
    let socket_path = tmp.path().join("sockets").join("owned-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id: NodeId::new(1),
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: NodeId::new(1),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: node_ids.to_vec(),
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config.clone()).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let server_thread = thread::spawn(move || server.accept_one().unwrap());

    let frontend_dir = tmp.path().join("frontend-only-shard-routing");
    let mut map = LocalClusterMap::open(&frontend_dir, &node_ids, &[0], ec_shape).unwrap();
    map.install_unix_shard_clients([LocalUnixShardNodeClientConfig::new(
        NodeId::new(1),
        socket_path,
    )])
    .unwrap();

    let data_pg_id = DataPgId::new_for_test(PgId::new(0));
    let key = ShardKey::new(&[0x64; 16], 102, 0);
    let location = ShardLocation::new(
        ClusterEpoch::INITIAL,
        data_pg_id,
        key.shard_index(),
        NodeId::new(1),
    );
    let payload = b"frontend writes to storage-node-owned shard dir";
    let ack = map
        .write_payload_shard(ClusterEpoch::INITIAL, location, &key, payload)
        .unwrap();
    server_thread.join().unwrap();

    assert!(matches!(
        map.node(NodeId::new(1))
            .unwrap()
            .storage_node()
            .read_shard_file(0, &key),
        Err(StoreError::NotFound)
    ));
    let remote = SharedStorageNode::open_with_default_ec_shape(
        &server_config.data_dir,
        &server_config.pg_ids,
        server_config.default_ec_shape,
    )
    .unwrap();
    assert_eq!(remote.read_shard_file(0, &key).unwrap(), payload);
    assert_eq!(ack.stored_size, payload.len() as u64);
}

#[test]
fn frontend_unix_metadata_command_mode_uses_storage_node_owned_data_dir() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-metadata-node-1-owned");
    let socket_path = tmp.path().join("sockets").join("metadata-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = Arc::new(StorageNodeServer::bind(server_config.clone()).unwrap());
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let server_thread = {
        let server = Arc::clone(&server);
        // Acceptance, inspection, and apply share one held primary section.
        thread::spawn(move || server.accept_one().unwrap())
    };

    let frontend_data_dir = tmp.path().join("frontend-only-metadata-routing");
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            frontend_data_dir.join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    map.install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("remote-metadata-command-bucket");
    let command = create_bucket_metadata_command(PgId::new(0), 1, bucket.clone());

    cluster
        .test_apply_metadata_command_to_acting_set_from_origin(node_id, &command)
        .unwrap();
    server_thread.join().unwrap();

    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(crate::PgMetadataStore::head_bucket_raw(&*frontend_pg, &bucket).is_err());
    let remote = SharedStorageNode::open_with_default_ec_shape(
        &server_config.data_dir,
        &server_config.pg_ids,
        server_config.default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote.get_pg(0).unwrap();
    crate::PgMetadataStore::head_bucket_raw(&*remote_pg, &bucket).unwrap();
}

#[test]
fn peering_replay_catches_up_replicas_through_unix_storage_clients() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let frontend_dir = tmp.path().join("frontend-peering-replay");
    let mut map = LocalClusterMap::open(&frontend_dir, &node_ids, &[1], ec_shape).unwrap();
    set_route_primary(&mut map, 1, NodeId::new(0));
    set_route_state(&mut map, 1, PgState::Peering);
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let first_bucket = bucket_for_pg(topology, 1, "unix-peering-replay-first-");
    let second_bucket = bucket_for_pg(topology, 1, "unix-peering-replay-second-");
    let pg_id = PgId::new(1);
    let first = create_bucket_metadata_command(pg_id, 1, first_bucket);
    let second = create_bucket_metadata_command(pg_id, 2, second_bucket);

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp
            .path()
            .join("sockets")
            .join(format!("peering-node-{}.sock", node_id.as_u32()));
        private_socket_dir(socket_path.parent().unwrap());
        let data_dir = tmp
            .path()
            .join(format!("remote-peering-node-{}", node_id.as_u32()));
        let remote =
            SharedStorageNode::open_with_default_ec_shape(&data_dir, &[1], ec_shape).unwrap();
        let pg = remote.get_pg(1).unwrap();
        pg.apply_metadata_command_and_record(node_id.as_u32(), &first)
            .unwrap();
        if node_id == NodeId::new(0) {
            pg.apply_metadata_command_and_record(node_id.as_u32(), &second)
                .unwrap();
        }
        drop(pg);
        drop(remote);

        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: ClusterEpoch::INITIAL,
            route_map_validity: RouteMapValidity::Forever,
            data_dir,
            default_ec_shape: ec_shape,
            pg_ids: vec![1],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: 1,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Peering,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            }],

            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }

    let mut _server_guards = Vec::new();
    for config in server_configs {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();

    let decision = cluster
        .replay_pg_peering_catchup_from_retained_metadata_log(pg_id, NodeId::new(0))
        .unwrap();

    let primary_state = map
        .node(NodeId::new(0))
        .unwrap()
        .metadata_command_client()
        .metadata_command_replica_state(pg_id)
        .unwrap();
    let proof = crate::control_plane::PgMetadataProof::current(
        primary_state.applied_log_index,
        primary_state.applied_log_hash,
        primary_state.state_digest,
    );
    assert_eq!(
        decision,
        crate::peering::PgPeeringReconstructionDecision::AlreadyConverged { proof }
    );
    for node_id in node_ids {
        let state = map
            .node(node_id)
            .unwrap()
            .metadata_command_client()
            .metadata_command_replica_state(pg_id)
            .unwrap();
        assert_eq!(state, primary_state);
    }
}

#[test]
fn frontend_unix_bucket_metadata_mode_creates_bucket_on_storage_node() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-bucket-metadata-node-1-owned");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("bucket-metadata-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config.clone()).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let _server_guard = spawn_storage_node_server(server);

    let frontend_data_dir = tmp.path().join("frontend-only-bucket-metadata-routing");
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            frontend_data_dir.join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    map.install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
        node_id,
        socket_path.clone(),
    )])
    .unwrap();
    map.install_unix_bucket_metadata_clients([LocalUnixBucketMetadataNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("remote-bucket-metadata-create");
    let owner = crate::CanonicalUserId::from_principal("owner");
    let acl_grants = crate::AclGrants::default();
    let config = crate::CreateBucketConfig {
        name: bucket.as_str(),
        owner_principal: "owner",
        owner_canonical_id: &owner,
        acl_grants: &acl_grants,
        public_read: false,
        public_write: false,
        versioning: crate::BucketVersioningState::Disabled,
        object_lock: crate::BucketObjectLockConfig::default(),
        ownership_controls: crate::BucketOwnershipControls {
            object_ownership: crate::BucketObjectOwnership::ObjectWriter,
        },
    };

    let outcome = cluster
        .create_bucket_with_config_and_load_info_raw(&config)
        .unwrap();
    assert!(matches!(
        outcome,
        crate::BucketCreateAttemptOutcome::Created(_)
    ));
    let runtime_map =
        crate::StorageClusterRouteHandle::from_authorized_cluster(Arc::clone(&cluster));
    let admission = runtime_map.admit_current_route().unwrap();
    let active_bucket_route = admission.active_bucket_route(&bucket).unwrap();
    assert_eq!(active_bucket_route.head_bucket_info().unwrap().name, bucket);
    assert_eq!(
        active_bucket_route
            .get_bucket_subresource(crate::OpaqueBucketSubresourceKind::Cors)
            .unwrap(),
        None
    );
    assert_eq!(
        active_bucket_route
            .load_bucket_snapshot(crate::BucketSnapshotRequest::default())
            .unwrap()
            .bucket
            .name,
        bucket
    );
    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(crate::PgMetadataStore::head_bucket_raw(&*frontend_pg, &bucket).is_err());
    let remote = SharedStorageNode::open_with_default_ec_shape(
        &server_config.data_dir,
        &server_config.pg_ids,
        server_config.default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote.get_pg(0).unwrap();
    let remote_info = crate::PgMetadataStore::head_bucket_raw(&*remote_pg, &bucket).unwrap();
    assert_eq!(remote_info.name, bucket);
}

#[test]
fn frontend_unix_reclaim_and_bucket_finalize_resume_from_storage_node_owned_rows() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-reclaim-finalize-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("reclaim-finalize-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let _server_guard = spawn_storage_node_server(server);

    let open_frontend = |name: &str| {
        let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
            node_id,
            [LocalNodeStoreConfig::new(
                node_id,
                tmp.path().join(name).join("node-0001"),
            )],
            &[0],
            ec_shape,
            ClusterEpoch::INITIAL,
        )
        .unwrap();
        map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        )])
        .unwrap();
        let map = Arc::new(map);
        let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
        (map, cluster)
    };

    let (first_map, first_cluster) = open_frontend("frontend-reclaim-first");
    let bucket = crate::tests::bucket_name("remote-reclaim-finalize");
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    let committed =
        write_committed_direct_segment_for(&first_cluster, &bucket, &key, b"remote reclaim");
    first_cluster
        .delete_current_object_if(&bucket, &key, |stored| {
            assert!(matches!(stored, Some(crate::StoredObject::Live(_))));
            Ok::<(), ()>(())
        })
        .unwrap()
        .unwrap();
    assert!(first_cluster
        .payload_reclaim_exists(&bucket, &key, committed.generation_id)
        .unwrap());
    first_cluster
        .test_begin_bucket_delete_if_current(&bucket)
        .unwrap();
    drop(first_cluster);
    drop(first_map);

    let (reopened_map, reopened_cluster) = open_frontend("frontend-reclaim-reopened");
    let reclaim_scan =
        reopened_cluster.enqueue_durable_object_payload_reclaim_roots_excluding(&HashSet::new());
    assert_eq!(reclaim_scan.errors, 0);
    assert_eq!(reclaim_scan.queued, 1);
    assert!(matches!(
        reopened_cluster.try_take_reclaim_work(),
        Some(crate::ReclaimWorkItem::ObjectPayload((
            queued_bucket,
            queued_key,
            queued_generation_id,
        ))) if queued_bucket == bucket
            && queued_key == key
            && queued_generation_id == committed.generation_id
    ));
    assert!(reopened_cluster
        .reclaim_object_payload_if_unleased(&bucket, &key, committed.generation_id)
        .unwrap());
    assert!(!reopened_cluster
        .payload_reclaim_exists(&bucket, &key, committed.generation_id)
        .unwrap());
    let shard = committed
        .written
        .written_shards
        .first()
        .expect("single-shard test payload should write one shard");
    let location = committed.locations[usize::from(shard.key.shard_index().get())];
    let read_after_reclaim =
        reopened_map.read_payload_shard(ClusterEpoch::INITIAL, location, &shard.key, shard.ack);
    assert!(
        matches!(read_after_reclaim, Err(ShardIoError::Store { .. })),
        "remote shard read should fail after reclaim deletes the storage-node-owned file"
    );

    let finalize_scan = reopened_cluster.enqueue_durable_bucket_delete_finalize_roots();
    assert_eq!(finalize_scan.errors, 0);
    assert_eq!(finalize_scan.queued, 1);
    assert!(matches!(
        reopened_cluster.try_take_reclaim_work(),
        Some(crate::ReclaimWorkItem::BucketDelete(queued_root))
            if queued_root.bucket == bucket
    ));
    assert_eq!(
        reopened_cluster
            .try_finalize_bucket_delete(&bucket)
            .unwrap(),
        crate::BucketDeleteFinalizeOutcome::Finalized
    );
    let reopened_node = reopened_map.node(node_id).unwrap();
    let route = reopened_node
        .bucket_metadata_client()
        .open_bucket_metadata_route(
            ClusterEpoch::INITIAL,
            crate::BucketPgId::new_for_test(PgId::new(0)),
            &bucket,
        )
        .unwrap();
    assert!(matches!(
        route.head_bucket_raw(),
        Err(crate::BucketSnapshotLoadError::Metadata(
            crate::MetadataError::BucketNotFound { .. }
        ))
    ));
    assert!(crate::PgMetadataStore::head_bucket_raw(
        &*reopened_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(0)
            .unwrap(),
        &bucket,
    )
    .is_err());
}

#[test]
fn frontend_unix_durable_reclaim_scan_stops_after_first_stale_route() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 1, m: 0 };
    let frontend_epoch = ClusterEpoch::INITIAL;
    let storage_epoch = ClusterEpoch::new(2).unwrap();
    let socket_path = tmp.path().join("sockets").join("stale-reclaim.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let storage_routes = pg_ids
        .iter()
        .copied()
        .map(|pg_id| StorageNodePgRoute {
            pg_id,
            cluster_epoch: storage_epoch,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        })
        .collect();
    let server = StorageNodeServer::bind(StorageNodeProcessConfig {
        node_id,
        cluster_epoch: storage_epoch,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: tmp.path().join("stale-reclaim-node"),
        default_ec_shape: ec_shape,
        pg_ids: pg_ids.to_vec(),
        socket_path: socket_path.clone(),
        pg_routes: storage_routes,
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    })
    .unwrap();
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_frontend_topology_only_with_epoch(
        node_id,
        [node_id],
        &pg_ids,
        ec_shape,
        frontend_epoch,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();

    let scan = cluster.enqueue_durable_object_payload_reclaim_roots_excluding(&HashSet::new());
    assert_eq!(scan.errors, 1, "one stale response must end the PG scan");
    assert!(scan.route_refresh_required);
    let batch = cluster.enqueue_durable_reclaim_work_batch_excluding(
        None,
        1,
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
    );
    assert_eq!(
        batch.outcome,
        crate::DurableReclaimScanOutcome::RouteRefreshRequired,
        "the batch scan must skip subsequent bucket scans after the stale response"
    );
    assert_eq!(batch.next_pg_id, Some(pg_ids[0]));
    assert_eq!(batch.scanned_pgs, 0);
}

#[test]
fn frontend_unix_delete_bucket_reaps_expired_reservation_from_older_epoch() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let acquire_epoch = ClusterEpoch::INITIAL;
    let route_epoch = ClusterEpoch::new(acquire_epoch.get() + 1).unwrap();
    let remote_data_dir = tmp.path().join("remote-delete-expired-reservation-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("delete-expired-reservation-node-1.sock");
    let bucket = crate::tests::bucket_name("remote-delete-expired-reservation");
    let owner = crate::CanonicalUserId::from_principal("owner");
    {
        let node = SharedStorageNode::open_with_default_ec_shape(&remote_data_dir, &[0], ec_shape)
            .unwrap();
        let pg = node.get_pg(0).unwrap();
        crate::PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &owner,
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        crate::PgMetadataStore::acquire_durable_bucket_write_reservation(
            &*pg,
            crate::traits::DurableBucketWriteReservationAcquire {
                name: &bucket,
                reservation_id: "expired-reservation-before-route-change",
                owner_token: "expired-owner-before-route-change",
                cluster_epoch: acquire_epoch,
                operation_kind: "put-object",
                created_at: 1,
                lease_deadline: 2,
                target_context: Some("key=expired"),
            },
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }

    private_socket_dir(socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(StorageNodeProcessConfig {
        node_id,
        cluster_epoch: route_epoch,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir,
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: route_epoch,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    })
    .unwrap();
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path()
                .join("frontend-delete-expired-reservation-node-1"),
        )],
        &[0],
        ec_shape,
        route_epoch,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();

    cluster
        .test_begin_bucket_delete_if_current(&bucket)
        .expect("DeleteBucket should reap the old-epoch expired reservation over Unix RPC");
    assert!(map
        .node(node_id)
        .unwrap()
        .bucket_write_reservation_client()
        .open_bucket_write_reservation_route(
            route_epoch,
            crate::BucketPgId::new_for_test(PgId::new(0)),
            &bucket,
        )
        .unwrap()
        .durable_bucket_write_reservations()
        .unwrap()
        .is_empty());
    let node = map.node(node_id).unwrap();
    let route = node
        .bucket_metadata_client()
        .open_bucket_metadata_route(
            route_epoch,
            crate::BucketPgId::new_for_test(PgId::new(0)),
            &bucket,
        )
        .unwrap();
    assert_eq!(
        route.head_bucket_raw().unwrap().state,
        crate::BucketState::Deleting
    );
}

#[test]
fn frontend_unix_delete_bucket_adopts_live_drain_from_older_epoch() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let drain_epoch = ClusterEpoch::INITIAL;
    let route_epoch = ClusterEpoch::new(drain_epoch.get() + 1).unwrap();
    let remote_data_dir = tmp.path().join("remote-delete-live-old-drain-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("delete-live-old-drain-node-1.sock");
    let bucket = crate::tests::bucket_name("remote-delete-live-old-drain");
    let owner = crate::CanonicalUserId::from_principal("owner");
    let original_deadline = crate::clock::current_time_millis().saturating_add(30_000);
    {
        let node = SharedStorageNode::open_with_default_ec_shape(&remote_data_dir, &[0], ec_shape)
            .unwrap();
        let pg = node.get_pg(0).unwrap();
        crate::PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &owner,
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        crate::PgMetadataStore::begin_durable_bucket_write_drain(
            &*pg,
            &bucket,
            "live-drain-before-route-change",
            "delete-owner-before-route-change",
            drain_epoch,
            crate::clock::current_time_millis(),
            original_deadline,
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }

    private_socket_dir(socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(StorageNodeProcessConfig {
        node_id,
        cluster_epoch: route_epoch,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir,
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: route_epoch,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    })
    .unwrap();
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("frontend-delete-live-old-drain-node-1"),
        )],
        &[0],
        ec_shape,
        route_epoch,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();

    cluster
        .test_begin_bucket_delete_if_current(&bucket)
        .expect("DeleteBucket should adopt an old-epoch live drain over the current Unix route");
    let drain = map
        .node(node_id)
        .unwrap()
        .bucket_write_reservation_client()
        .open_bucket_write_reservation_route(
            route_epoch,
            crate::BucketPgId::new_for_test(PgId::new(0)),
            &bucket,
        )
        .unwrap()
        .durable_bucket_write_drain()
        .unwrap()
        .expect("successful delete begin should retain its terminal drain");
    assert_eq!(drain.cluster_epoch, drain_epoch);
    assert_eq!(drain.drain_id, "live-drain-before-route-change");
    assert!(drain.lease_deadline > crate::clock::current_time_millis());
    let node = map.node(node_id).unwrap();
    let route = node
        .bucket_metadata_client()
        .open_bucket_metadata_route(
            route_epoch,
            crate::BucketPgId::new_for_test(PgId::new(0)),
            &bucket,
        )
        .unwrap();
    assert_eq!(
        route.head_bucket_raw().unwrap().state,
        crate::BucketState::Deleting
    );
}

#[test]
fn frontend_unix_lifecycle_claims_resume_from_storage_node_owned_rows() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-lifecycle-node-1");
    let socket_path = tmp.path().join("sockets").join("lifecycle-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let _server_guard = spawn_storage_node_server(server);

    let open_frontend = |name: &str| {
        let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
            node_id,
            [LocalNodeStoreConfig::new(
                node_id,
                tmp.path().join(name).join("node-0001"),
            )],
            &[0],
            ec_shape,
            ClusterEpoch::INITIAL,
        )
        .unwrap();
        map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        )])
        .unwrap();
        let map = Arc::new(map);
        let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
        (map, cluster)
    };

    let (first_map, first_cluster) = open_frontend("frontend-lifecycle-first");
    let bucket = crate::tests::bucket_name("remote-lifecycle-claims");
    create_test_bucket(&first_cluster, &bucket);
    put_test_lifecycle(&first_cluster, &bucket);
    let bucket_incarnation_generation = first_cluster
        .head_bucket_info(&bucket)
        .unwrap()
        .bucket_incarnation_generation;
    assert!(crate::PgMetadataStore::head_bucket_raw(
        &*first_map
            .node(node_id)
            .unwrap()
            .storage_node()
            .get_pg(0)
            .unwrap(),
        &bucket,
    )
    .is_err());
    drop(first_cluster);
    drop(first_map);

    let (reopened_map, reopened_cluster) = open_frontend("frontend-lifecycle-reopened");
    let roots = reopened_cluster.list_lifecycle_sweep_roots(10).unwrap();
    assert!(roots.iter().any(|root| {
        root.bucket == bucket
            && root.bucket_incarnation_generation == bucket_incarnation_generation
            && root.source == crate::LifecycleSweepRootSource::LifecycleConfig
    }));

    let claim = reopened_cluster
        .acquire_lifecycle_sweep_claim(&bucket, bucket_incarnation_generation, 20)
        .unwrap()
        .expect("remote lifecycle claim should acquire");
    assert_eq!(claim.bucket, bucket);
    assert_eq!(
        claim.bucket_incarnation_generation,
        bucket_incarnation_generation
    );
    assert_eq!(claim.pg_id, 0);
    assert_eq!(claim.attempt_count, 1);

    let heartbeat = reopened_cluster
        .heartbeat_lifecycle_sweep_claim(&claim, 30)
        .unwrap();
    assert_eq!(heartbeat.heartbeat_at, 30);
    assert_eq!(heartbeat.lease_deadline, Some(60_030));
    reopened_cluster
        .release_lifecycle_sweep_claim(&heartbeat)
        .unwrap();

    let stale_claim = reopened_cluster
        .acquire_lifecycle_sweep_claim(&bucket, bucket_incarnation_generation, 100)
        .unwrap()
        .expect("remote lifecycle claim should reacquire after release");
    assert_eq!(stale_claim.attempt_count, 1);
    drop(reopened_cluster);
    drop(reopened_map);

    let (_final_map, final_cluster) = open_frontend("frontend-lifecycle-final");
    let expired_roots = final_cluster.list_lifecycle_sweep_roots(60_101).unwrap();
    assert!(
        expired_roots.iter().any(|root| {
            root.bucket == bucket
                && root.bucket_incarnation_generation == bucket_incarnation_generation
                && root.source == crate::LifecycleSweepRootSource::ExpiredClaim
        }),
        "expired durable lifecycle claim should be rediscovered through the Unix client"
    );
    let recovered = final_cluster
        .acquire_lifecycle_sweep_claim(&bucket, bucket_incarnation_generation, 60_101)
        .unwrap()
        .expect("expired remote lifecycle claim should be recoverable");
    assert_eq!(recovered.bucket, bucket);
    assert_eq!(recovered.attempt_count, 2);
    final_cluster
        .release_lifecycle_sweep_claim(&recovered)
        .unwrap();
}

#[test]
fn frontend_unix_stream_session_scavenger_lists_storage_node_owned_rows() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-stream-scavenge-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("stream-scavenge-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let bucket = crate::tests::bucket_name("remote-stream-scavenge");
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    let session_id = crate::SessionId::try_from("ab".repeat(16)).unwrap();
    {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &server_config.data_dir,
            &server_config.pg_ids,
            server_config.default_ec_shape,
        )
        .unwrap();
        let pg = remote.get_pg(0).unwrap();
        crate::PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &crate::CanonicalUserId::from_principal("owner"),
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        crate::PgMetadataStore::reserve_object_generation(&*pg, &bucket, &key, &session_id)
            .unwrap();
        pg.test_create_stream_upload_on_node(
            &crate::CreateStreamUploadReq {
                session_id: session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: crate::StreamUploadTarget::PutObject,
                encryption: crate::tests::metadata_only_test_encryption(),
            },
            node_id,
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    let server = StorageNodeServer::bind(server_config).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path()
                .join("frontend-stream-scavenge")
                .join("node-0001"),
        )],
        &[0],
        ec_shape,
        ClusterEpoch::INITIAL,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();

    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(
        crate::PgMetadataStore::list_all_stream_uploads(&*frontend_pg)
            .unwrap()
            .is_empty(),
        "frontend placeholder PG must not be the stream-session scan authority"
    );

    let sessions = cluster.list_stream_upload_sessions_best_effort();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session_id, session_id);
    assert_eq!(sessions[0].bucket, bucket);
    assert_eq!(sessions[0].key, key);

    cluster
        .abort_stream_upload_session(&bucket, &key, &session_id)
        .unwrap();
    assert!(cluster.list_stream_upload_sessions_best_effort().is_empty());
    assert!(
        crate::PgMetadataStore::list_all_stream_uploads(&*frontend_pg)
            .unwrap()
            .is_empty(),
        "remote abort must not create placeholder stream-session state"
    );
}

#[test]
fn frontend_unix_cluster_map_history_reference_summary_reads_storage_node_owned_rows() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-history-summary-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("history-summary-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &server_config.data_dir,
            &server_config.pg_ids,
            server_config.default_ec_shape,
        )
        .unwrap();
        let pg = remote.get_pg(0).unwrap();
        pg.test_insert_object_segment(&crate::ObjectSegmentRecord {
            shard_integrity: None,
            bucket: crate::BucketName::try_from("remote-history-summary-bucket").unwrap(),
            key: crate::ObjectKey::try_from("object").unwrap(),
            version_id: crate::VersionId::from_u64(1),
            segment_index: 0,
            size: 1024,
            segment_crc64: 0x1234,
            segment_okh: [0x11; 16],
            segment_vid: crate::GenerationId::new(10).unwrap(),
            data_pg_id: 0,
            placement_cluster_epoch: ClusterEpoch::new(8).unwrap(),
            ec_k: 1,
            ec_m: 0,
        })
        .unwrap();
        let backfill = crate::PlacedSegmentShardBackfillWorkItem {
            request: crate::SegmentStoredBytesRequest {
                data_pg_id: 0,
                segment_okh: [0x44; 16],
                segment_vid: GenerationId::new(12).unwrap(),
                stored_size: 4096,
                segment_crc64: 0x9abc,
                ec: ec_shape,
            },
            source_cluster_epoch: ClusterEpoch::new(4).unwrap(),
            desired_cluster_epoch: ClusterEpoch::new(11).unwrap(),
        };
        pg.record_placed_segment_shard_backfill(&backfill, backfill.request.ec.m, None)
            .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }
    let server = StorageNodeServer::bind(server_config).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let server_thread = thread::spawn(move || server.accept_one().unwrap());

    let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path()
                .join("frontend-history-summary")
                .join("node-0001"),
        )],
        &[0],
        ec_shape,
        ClusterEpoch::INITIAL,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();

    let frontend_summary = map
        .node(node_id)
        .unwrap()
        .storage_node()
        .cluster_map_history_reference_summary()
        .unwrap();
    assert_eq!(frontend_summary.oldest_required_epoch(), None);

    let summary = map.cluster_map_history_reference_summary().unwrap();
    assert_eq!(
        summary.oldest_live_placement_epoch,
        Some(ClusterEpoch::new(8).unwrap())
    );
    assert_eq!(
        summary.oldest_durable_backfill_epoch,
        Some(ClusterEpoch::new(4).unwrap())
    );
    assert_eq!(
        summary.oldest_required_epoch(),
        Some(ClusterEpoch::new(4).unwrap())
    );
    server_thread.join().unwrap();
}

#[test]
fn frontend_unix_stream_session_scavenger_rejects_wrong_pg_rows() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-stream-wrong-pg-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("stream-wrong-pg-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0, 1],
        socket_path: socket_path.clone(),
        pg_routes: vec![
            StorageNodePgRoute {
                pg_id: 0,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Active,
                primary_node_id: node_id,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: vec![node_id],
            },
            StorageNodePgRoute {
                pg_id: 1,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Active,
                primary_node_id: node_id,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: vec![node_id],
            },
        ],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let topology = crate::PgTopology::new(&server_config.pg_ids).unwrap();
    let bucket = crate::tests::bucket_name("remote-stream-wrong-pg");
    let key = key_for_object_pg(&topology, &bucket, 1, "key-");
    let session_id = crate::SessionId::try_from("cd".repeat(16)).unwrap();
    {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &server_config.data_dir,
            &server_config.pg_ids,
            server_config.default_ec_shape,
        )
        .unwrap();
        let wrong_pg = remote.get_pg(0).unwrap();
        crate::PgMetadataStore::create_stream_upload(
            &*wrong_pg,
            &crate::CreateStreamUploadReq {
                session_id: session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: crate::StreamUploadTarget::PutObject,
                encryption: crate::tests::metadata_only_test_encryption(),
            },
        )
        .unwrap();
        wrong_pg.refresh_metadata_command_state_digest().unwrap();
    }
    let server = StorageNodeServer::bind(server_config).unwrap();
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path()
                .join("frontend-stream-wrong-pg")
                .join("node-0001"),
        )],
        &[0, 1],
        ec_shape,
        ClusterEpoch::INITIAL,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();

    assert_eq!(cluster.object_metadata_pg_id(&bucket, &key), 1);
    assert!(
        cluster.list_stream_upload_sessions_best_effort().is_empty(),
        "PG-wide stream-session scan must reject rows that belong to another object PG"
    );
}

#[test]
fn frontend_unix_bucket_metadata_mode_reads_bucket_batches_from_storage_node() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-bucket-metadata-read-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("bucket-metadata-read-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let bucket = crate::tests::bucket_name("remote-bucket-metadata-read");
    let filtered_bucket = crate::tests::bucket_name("remote-bucket-metadata-other-owner");
    let owner = crate::CanonicalUserId::from_principal("owner");
    let other_owner = crate::CanonicalUserId::from_principal("other-owner");
    let (expected_generation, expected_identity) = {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &server_config.data_dir,
            &server_config.pg_ids,
            server_config.default_ec_shape,
        )
        .unwrap();
        let remote_pg = remote.get_pg(0).unwrap();
        crate::PgMetadataStore::create_bucket(
            &*remote_pg,
            &bucket,
            "owner",
            &owner,
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        crate::PgMetadataStore::create_bucket(
            &*remote_pg,
            &filtered_bucket,
            "other-owner",
            &other_owner,
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        let generation = remote_pg
            .load_bucket_execution_generations(std::slice::from_ref(&bucket))
            .unwrap()
            .remove(&bucket)
            .unwrap();
        let identity = remote_pg
            .load_bucket_fast_path_identities(std::slice::from_ref(&bucket))
            .unwrap()
            .remove(&bucket)
            .unwrap();
        remote_pg.refresh_metadata_command_state_digest().unwrap();
        (generation, identity)
    };
    let server = StorageNodeServer::bind(server_config).unwrap();
    let _server_guard = spawn_storage_node_server(server);

    let frontend_data_dir = tmp.path().join("frontend-bucket-metadata-read-routing");
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            frontend_data_dir.join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    map.install_unix_bucket_metadata_clients([LocalUnixBucketMetadataNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();

    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(crate::PgMetadataStore::head_bucket_raw(&*frontend_pg, &bucket).is_err());

    let buckets = cluster.list_buckets_for_owner(owner.as_str()).unwrap();
    assert_eq!(buckets.len(), 1);
    assert_eq!(buckets[0].name, bucket);

    let generation_batches =
        cluster.load_available_bucket_execution_generation_batches(std::slice::from_ref(&bucket));
    assert_eq!(generation_batches.len(), 1);
    assert_eq!(
        generation_batches[0].1.get(&bucket),
        Some(&expected_generation)
    );

    let identity = cluster.load_bucket_fast_path_identity(&bucket).unwrap();
    assert_eq!(identity, Some(expected_identity));
}

#[test]
fn bucket_list_page_validation_rejects_wrong_pg_bucket() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0, 1],
        ec_shape,
    )
    .unwrap();
    let correct_bucket = (0..100)
        .map(|index| crate::tests::bucket_name(format!("list-page-correct-pg-{index}")))
        .find(|bucket| map.bucket_pg_for(bucket) == 0)
        .expect("two-PG topology must place a test bucket on PG 0");
    let wrong_bucket = (0..100)
        .map(|index| crate::tests::bucket_name(format!("list-page-wrong-pg-{index}")))
        .find(|bucket| map.bucket_pg_for(bucket) == 1)
        .expect("two-PG topology must place a test bucket on PG 1");
    let cluster = crate::StorageCluster::from_static_local_map(Arc::new(map)).unwrap();
    let owner = crate::CanonicalUserId::from_principal("owner");
    let correct_info = test_bucket_list_info(correct_bucket, &owner);
    let wrong_info = test_bucket_list_info(wrong_bucket, &owner);

    cluster
        .validate_bucket_list_page_for_pg(PgId::new(0), node_id, &[correct_info])
        .unwrap();

    let error = cluster
        .validate_bucket_list_page_for_pg(PgId::new(0), node_id, &[wrong_info])
        .unwrap_err();
    assert!(matches!(
        error,
        crate::ObjectPgActionError::Store(StoreError::StorageRpc {
            operation: "validate bucket list response",
            ..
        })
    ));
}

fn test_bucket_list_info(
    bucket: BucketName,
    owner: &crate::CanonicalUserId,
) -> crate::types::BucketInfo {
    crate::types::BucketInfo {
        name: bucket,
        owner_principal: "owner".to_string(),
        owner_canonical_id: owner.clone(),
        created_at: 123,
        region: 0,
        state: crate::types::BucketState::Active,
        versioning: crate::BucketVersioningState::Disabled,
        object_lock: crate::BucketObjectLockConfig::default(),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        public_write: false,
        public_access_block: None,
        ownership_controls: None,
        bucket_policy_present: false,
        bucket_policy_public: false,
        bucket_policy_generation: 0,
        bucket_lifecycle_present: false,
        bucket_lifecycle_generation: 0,
        bucket_execution_generation: 1,
        bucket_incarnation_generation: 1,
        multipart_upload_id_key: crate::MultipartUploadIdKey::from_bytes([1; 32]),
        bucket_abac_enabled: false,
        encryption: crate::types::EffectiveBucketEncryptionConfig::default(),
    }
}

#[test]
fn frontend_unix_object_generation_mode_reserves_on_storage_node() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp
        .path()
        .join("remote-object-generation-metadata-node-1-owned");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("object-generation-metadata-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config.clone()).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let _server_guard = spawn_storage_node_server(server);

    let frontend_data_dir = tmp
        .path()
        .join("frontend-only-object-generation-metadata-routing");
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            frontend_data_dir.join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    map.install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
        node_id,
        socket_path.clone(),
    )])
    .unwrap();
    map.install_unix_object_generation_metadata_clients([
        LocalUnixObjectGenerationMetadataNodeClientConfig::new(node_id, socket_path),
    ])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("remote-object-generation-reserve");
    let key = crate::tests::object_key("key");
    let reservation_id = crate::tests::stream_session_id("remote-obj-gen");

    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();

    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*frontend_pg,
            &bucket,
            &key,
            &reservation_id
        ),
        Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
    let remote = SharedStorageNode::open_with_default_ec_shape(
        &server_config.data_dir,
        &server_config.pg_ids,
        server_config.default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote.get_pg(0).unwrap();
    assert_eq!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*remote_pg,
            &bucket,
            &key,
            &reservation_id
        )
        .unwrap(),
        generation_id
    );
}

#[test]
fn frontend_unix_object_version_mode_reserves_on_storage_node() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp
        .path()
        .join("remote-object-version-metadata-node-1-owned");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("object-version-metadata-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config.clone()).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let _server_guard = spawn_storage_node_server(server);

    let frontend_data_dir = tmp
        .path()
        .join("frontend-only-object-version-metadata-routing");
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            frontend_data_dir.join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    map.install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
        node_id,
        socket_path.clone(),
    )])
    .unwrap();
    map.install_unix_object_version_metadata_clients([
        LocalUnixObjectVersionMetadataNodeClientConfig::new(node_id, socket_path),
    ])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let bucket = crate::tests::bucket_name("remote-object-version-reserve");
    let key = crate::tests::object_key("key");

    let version_id = cluster
        .reserve_next_object_version(PgId::new(0), &bucket, &key)
        .unwrap();

    assert_eq!(version_id, crate::VersionId::from_u64(1));
    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert_eq!(
        crate::PgMetadataStore::next_version_id(&*frontend_pg, &bucket, &key).unwrap(),
        crate::VersionId::from_u64(1)
    );
    let remote = SharedStorageNode::open_with_default_ec_shape(
        &server_config.data_dir,
        &server_config.pg_ids,
        server_config.default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote.get_pg(0).unwrap();
    assert_eq!(
        crate::PgMetadataStore::next_version_id(&*remote_pg, &bucket, &key).unwrap(),
        crate::VersionId::from_u64(2)
    );
}

#[test]
fn frontend_unix_bucket_write_reservation_mode_uses_storage_node() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp
        .path()
        .join("remote-bucket-write-reservation-node-1-owned");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("bucket-write-reservation-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let bucket = crate::tests::bucket_name("remote-bucket-write-reservation");
    let owner = crate::CanonicalUserId::from_principal("owner");
    {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &server_config.data_dir,
            &server_config.pg_ids,
            server_config.default_ec_shape,
        )
        .unwrap();
        let remote_pg = remote.get_pg(0).unwrap();
        crate::PgMetadataStore::create_bucket(
            &*remote_pg,
            &bucket,
            "owner",
            &owner,
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        crate::PgMetadataStore::put_bucket_subresource(
            &*remote_pg,
            &bucket,
            crate::types::PutBucketSubresource {
                kind: crate::types::BucketSubresourceKind::Policy,
                body: "{\"Version\":\"2012-10-17\",\"Statement\":[]}",
                aux: crate::types::BucketSubresourceAux::policy(false),
            },
        )
        .unwrap();
        remote_pg.refresh_metadata_command_state_digest().unwrap();
    }
    let server = StorageNodeServer::bind(server_config.clone()).unwrap();
    assert!(remote_data_dir.join(".argmin-storage-node.lock").is_file());
    let _server_guard = spawn_storage_node_server(server);

    let frontend_data_dir = tmp
        .path()
        .join("frontend-only-bucket-write-reservation-routing");
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            frontend_data_dir.join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    map.install_unix_bucket_metadata_clients([LocalUnixBucketMetadataNodeClientConfig::new(
        node_id,
        socket_path.clone(),
    )])
    .unwrap();
    map.install_unix_bucket_write_reservation_clients([
        LocalUnixBucketWriteReservationNodeClientConfig::new(node_id, socket_path),
    ])
    .unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();

    let reservation = cluster
        .acquire_durable_bucket_write_reservation(&bucket, "bucket-write-snapshot", None)
        .unwrap();
    assert_eq!(reservation.record.bucket, bucket);
    assert_eq!(reservation.record.cluster_epoch, ClusterEpoch::INITIAL);
    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*frontend_pg, &bucket)
            .unwrap()
            .is_empty()
    );
    assert!(crate::PgMetadataStore::head_bucket_raw(&*frontend_pg, &bucket).is_err());
    let remote = SharedStorageNode::open_with_default_ec_shape(
        &server_config.data_dir,
        &server_config.pg_ids,
        server_config.default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote.get_pg(0).unwrap();
    assert_eq!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_pg, &bucket)
            .unwrap()
            .len(),
        1
    );

    cluster
        .release_durable_bucket_write_reservation(reservation)
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_pg, &bucket)
            .unwrap()
            .is_empty()
    );

    let drain = match cluster.begin_durable_bucket_delete_drain(&bucket).unwrap() {
        super::super::super::DurableBucketDeleteDrainBegin::Acquired(drain) => drain,
        super::super::super::DurableBucketDeleteDrainBegin::AlreadyDeleting => {
            panic!("active bucket should acquire a delete drain")
        }
    };
    let mut stale_drain = drain.record.clone();
    stale_drain.owner_token = "stale-delete-owner".to_string();
    let err = map
        .node(node_id)
        .unwrap()
        .bucket_write_reservation_client()
        .open_bucket_write_reservation_route(
            ClusterEpoch::INITIAL,
            crate::BucketPgId::new_for_test(PgId::new(drain.pg_id)),
            &bucket,
        )
        .unwrap()
        .heartbeat_durable_bucket_write_drain(&stale_drain, 200)
        .unwrap_err();
    assert!(
            matches!(
                err,
                crate::BucketSnapshotLoadError::Metadata(
                    crate::MetadataError::BucketWriteDrainConflict { .. }
                )
            ),
            "Unix heartbeat should preserve stale drain identity as typed metadata contention, got {err:?}"
        );
    cluster.clear_durable_bucket_delete_drain(&drain).unwrap();

    let snapshot_result: Result<(), MetadataError> = cluster
        .with_bucket_write_snapshot_for_command(
            &bucket,
            crate::BucketSnapshotRequest {
                policy: true,
                tags: crate::BucketSnapshotTagsRequest::NotRequested,
                lifecycle: false,
                cors: false,
            },
            |snapshot, proof| {
                assert_eq!(proof.bucket, bucket);
                assert_eq!(
                    snapshot.policy,
                    crate::types::LoadedBucketSubresource::Loaded(
                        "{\"Version\":\"2012-10-17\",\"Statement\":[]}".to_string()
                    )
                );
                Ok(crate::BucketWriteSnapshotAction::release(Ok(())))
            },
        )
        .unwrap();
    snapshot_result.unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_pg, &bucket)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn frontend_unix_stream_heartbeat_renews_old_epoch_proof_and_session_row() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let pg_ids = [0, 1];
    let ec_shape = EcShape { k: 1, m: 0 };
    let proof_epoch = ClusterEpoch::INITIAL;
    let route_epoch = ClusterEpoch::new(proof_epoch.get() + 1).unwrap();
    let remote_data_dir = tmp.path().join("remote-old-proof-stream-heartbeat");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("old-proof-stream-heartbeat.sock");
    let remote =
        SharedStorageNode::open_with_default_ec_shape(&remote_data_dir, &pg_ids, ec_shape).unwrap();
    let topology = remote.pg_topology();
    let bucket = bucket_for_pg(topology, 0, "old-proof-heartbeat-");
    let key = key_for_object_pg(topology, &bucket, 1, "key-");
    let session_id = crate::tests::stream_session_id("old-proof");
    let owner = crate::CanonicalUserId::from_principal("owner");
    let now = crate::clock::current_time_millis();
    let initial_lease_deadline = now.saturating_add(1_000);
    let initial_record = {
        let bucket_pg = remote.get_pg(0).unwrap();
        crate::PgMetadataStore::create_bucket(
            &*bucket_pg,
            &bucket,
            "owner",
            &owner,
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        let record = crate::PgMetadataStore::acquire_durable_bucket_write_reservation(
            &*bucket_pg,
            crate::traits::DurableBucketWriteReservationAcquire {
                name: &bucket,
                reservation_id: "old-proof-stream-heartbeat",
                owner_token: "old-proof-stream-heartbeat-owner",
                cluster_epoch: proof_epoch,
                operation_kind:
                    crate::metadata_command::PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
                created_at: now,
                lease_deadline: initial_lease_deadline,
                target_context: Some(key.as_str()),
            },
        )
        .unwrap();
        bucket_pg.refresh_metadata_command_state_digest().unwrap();
        record
    };
    let initial_proof = crate::metadata_command::BucketWriteReservationProof::from(&initial_record);
    {
        let object_pg = remote.get_pg(1).unwrap();
        assert_eq!(
            crate::PgMetadataStore::next_generation_id(&*object_pg, &bucket, &key,).unwrap(),
            GenerationId::MIN
        );
        let create = crate::CreateStreamUploadReq {
            session_id: session_id.clone(),
            bucket: bucket.clone(),
            key: key.clone(),
            target: crate::StreamUploadTarget::PutObject,
            encryption: crate::tests::metadata_only_test_encryption(),
        };
        let command = crate::metadata_command::MetadataCommandEnvelope::new(
            crate::metadata_command::MetadataCommandId::new(
                proof_epoch,
                PgId::new(1),
                crate::metadata_command::MetadataCommandLogIndex::new(1).unwrap(),
            ),
            crate::metadata_command::MetadataCommandPayload::CreateStreamUpload(Box::new(
                crate::metadata_command::CreateStreamUploadCommand::from_request_with_bucket_write_reservation_and_cleanup_deadline(
                    create,
                    crate::GenerationId::MIN,
                    now,
                    None,
                    initial_proof.clone(),
                ),
            )),
        );
        object_pg.apply_metadata_command(&command).unwrap();
        assert_eq!(
            crate::PgMetadataStore::get_object_generation_reservation(
                &*object_pg,
                &bucket,
                &key,
                &session_id,
            )
            .unwrap(),
            GenerationId::MIN,
        );
        object_pg.refresh_metadata_command_state_digest().unwrap();
    }
    drop(remote);

    private_socket_dir(socket_path.parent().unwrap());
    let server = StorageNodeServer::bind(StorageNodeProcessConfig {
        node_id,
        cluster_epoch: route_epoch,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: pg_ids.to_vec(),
        socket_path: socket_path.clone(),
        pg_routes: pg_ids
            .iter()
            .copied()
            .map(|pg_id| StorageNodePgRoute {
                pg_id,
                cluster_epoch: route_epoch,
                state: PgState::Active,
                primary_node_id: node_id,
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: vec![node_id],
            })
            .collect(),
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    })
    .unwrap();
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_frontend_placeholder_with_configs_and_epoch(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("frontend-old-proof-stream-heartbeat"),
        )],
        &pg_ids,
        ec_shape,
        route_epoch,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();

    cluster
        .heartbeat_put_object_stream_session(&bucket, &key, &session_id)
        .unwrap();

    let remote =
        SharedStorageNode::open_with_default_ec_shape(&remote_data_dir, &pg_ids, ec_shape).unwrap();
    let renewed_record = crate::PgMetadataStore::durable_bucket_write_reservation(
        &*remote.get_pg(0).unwrap(),
        &bucket,
        &initial_record.reservation_id,
    )
    .unwrap()
    .expect("heartbeat must preserve the durable reservation");
    let renewed_proof =
        crate::PgMetadataStore::get_stream_upload(&*remote.get_pg(1).unwrap(), &session_id)
            .unwrap()
            .bucket_write_reservation
            .expect("heartbeat must preserve the stream reservation proof");
    assert!(initial_proof.has_same_stable_identity(&renewed_proof));
    assert_eq!(renewed_proof.cluster_epoch, proof_epoch);
    assert!(renewed_record.lease_deadline > initial_lease_deadline);
    assert_eq!(renewed_proof.lease_deadline, renewed_record.lease_deadline);
}

#[test]
fn frontend_unix_object_mutation_stream_append_reads_route_to_storage_node() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-stream-append-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("remote-stream-append-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let bucket = crate::tests::bucket_name("remote-stream-append-rpc");
    let key = crate::tests::object_key("key");
    let session_id = crate::tests::stream_session_id("rsappend");
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir,
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config).unwrap();
    {
        let remote = server.test_storage_node();
        let remote_pg = remote.get_pg(0).unwrap();
        remote_pg
            .test_create_stream_upload_on_node(
                &crate::CreateStreamUploadReq {
                    session_id: session_id.clone(),
                    bucket: bucket.clone(),
                    key: key.clone(),
                    target: crate::StreamUploadTarget::PutObject,
                    encryption: crate::tests::metadata_only_test_encryption(),
                },
                node_id,
            )
            .unwrap();
        assert_eq!(
            crate::PgMetadataStore::reserve_object_generation(
                &*remote_pg,
                &bucket,
                &key,
                &session_id,
            )
            .unwrap(),
            GenerationId::new(1).unwrap()
        );
        remote_pg.refresh_metadata_command_state_digest().unwrap();
    }
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("frontend-stream-append").join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    map.install_unix_object_mutation_metadata_clients([
        LocalUnixObjectMutationMetadataNodeClientConfig::new(node_id, socket_path),
    ])
    .unwrap();
    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_stream_upload(&*frontend_pg, &session_id),
        Err(crate::MetadataError::StreamSessionNotFound { .. })
    ));
    let mutation_client = Arc::clone(map.node(node_id).unwrap().object_mutation_metadata_client());
    let stream_route = mutation_client
        .open_stream_upload_session_metadata_route(
            ClusterEpoch::INITIAL,
            ObjectMetadataPgId::new_for_test(PgId::new(0)),
            &bucket,
            &key,
            &session_id,
        )
        .unwrap();

    let loaded = stream_route.load_session().unwrap();
    assert_eq!(loaded.session_id, session_id);
    let segments = stream_route.load_segments().unwrap();
    assert!(segments.is_empty());
    let append = crate::PrepareStreamUploadSegmentAppendReq {
        session_id: loaded.session_id.clone(),
        segment_index: 0,
        size: 11,
        segment_crc64: 123,
        payload_crc64: 123,
    };
    let missing_authority = stream_route
        .prepare_segment_append_with_expected_append_state(
            &append,
            None,
            crate::tests::stream_preparation_fence(ClusterEpoch::INITIAL),
            PayloadPlacementInput::from_local_map(&map),
        )
        .unwrap_err();
    assert!(
        matches!(
            &missing_authority,
            crate::ObjectPgActionError::Store(crate::StoreError::StorageRpc {
                failure: StorageRpcErrorCode::PayloadDecode,
                ..
            })
        ),
        "unexpected missing-authority error: {missing_authority:?}"
    );
    let (target, segment) = stream_route
        .prepare_segment_append_with_expected_append_state(
            &append,
            Some(&crate::ExpectedStreamAppendState::PutObject {
                session: loaded.clone(),
                generation_id: GenerationId::new(1).unwrap(),
            }),
            crate::tests::stream_preparation_fence(ClusterEpoch::INITIAL),
            PayloadPlacementInput::from_local_map(&map),
        )
        .unwrap();
    assert_eq!(target, crate::StreamUploadTarget::PutObject);
    assert_eq!(segment.session_id, loaded.session_id);
    assert_eq!(segment.segment_index, 0);
    assert_eq!(segment.size, 11);
    assert_eq!(segment.segment_crc64, 123);
    assert_eq!(
        segment.segment_okh,
        crate::stream_segment_key_hash(&loaded.session_id, 0)
    );
}

#[test]
fn frontend_unix_object_generation_loser_retries_stale_generation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp
        .path()
        .join("remote-object-generation-stale-loser-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("object-generation-stale-loser-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config.clone()).unwrap();
    let remote = server.test_storage_node();
    let _server_guard = spawn_storage_node_server(server);

    let build_frontend = |name: &str| {
        let mut map = LocalClusterMap::open_with_configs(
            node_id,
            [LocalNodeStoreConfig::new(
                node_id,
                tmp.path().join(name).join("node-0001"),
            )],
            &[0],
            ec_shape,
        )
        .unwrap();
        map.install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        )])
        .unwrap();
        map.install_unix_object_generation_metadata_clients([
            LocalUnixObjectGenerationMetadataNodeClientConfig::new(node_id, socket_path.clone()),
        ])
        .unwrap();
        let map = Arc::new(map);
        let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
        (map, cluster)
    };
    let (loser_map, loser) = build_frontend("frontend-loser");
    let (_winner_map, winner) = build_frontend("frontend-winner");
    let winner = Arc::new(winner);
    let bucket = crate::tests::bucket_name("remote-object-generation-stale-loser");
    let key = crate::tests::object_key("key");
    let winner_reservation = crate::tests::stream_session_id("winner-gen");
    let loser_reservation = crate::tests::stream_session_id("loser-gen");
    let hook_ran = Arc::new(AtomicBool::new(false));
    let _hook_guard = loser.test_install_before_object_generation_command_id_hook({
        let winner = Arc::clone(&winner);
        let bucket = bucket.clone();
        let key = key.clone();
        let winner_reservation = winner_reservation.clone();
        let hook_ran = Arc::clone(&hook_ran);
        Arc::new(move || {
            if !hook_ran.swap(true, Ordering::SeqCst) {
                let generation = winner
                    .reserve_put_object_generation(&bucket, &key, &winner_reservation)
                    .unwrap();
                assert_eq!(generation, GenerationId::new(1).unwrap());
            }
        })
    });

    let loser_generation = loser
        .reserve_put_object_generation(&bucket, &key, &loser_reservation)
        .unwrap();

    assert!(hook_ran.load(Ordering::SeqCst));
    assert_eq!(loser_generation, GenerationId::new(2).unwrap());
    let frontend_pg = loser_map
        .node(node_id)
        .unwrap()
        .storage_node()
        .get_pg(0)
        .unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*frontend_pg,
            &bucket,
            &key,
            &loser_reservation
        ),
        Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
    let remote_pg = remote.get_pg(0).unwrap();
    assert_eq!(
        remote_pg
            .max_metadata_command_log_index(ClusterEpoch::INITIAL)
            .unwrap(),
        2,
        "frontend reinspection must avoid publishing the stale candidate"
    );
    assert_eq!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*remote_pg,
            &bucket,
            &key,
            &winner_reservation
        )
        .unwrap(),
        GenerationId::new(1).unwrap()
    );
    assert_eq!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*remote_pg,
            &bucket,
            &key,
            &loser_reservation
        )
        .unwrap(),
        GenerationId::new(2).unwrap()
    );
}

#[test]
fn frontend_unix_object_generation_loser_retries_rpc_reservation_conflict() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp
        .path()
        .join("remote-object-generation-conflict-loser-node-1");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("object-generation-conflict-loser-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![0],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: 0,
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],

        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = StorageNodeServer::bind(server_config.clone()).unwrap();
    let remote = server.test_storage_node();
    let _server_guard = spawn_storage_node_server(server);

    let build_frontend = |name: &str| {
        let mut map = LocalClusterMap::open_with_configs(
            node_id,
            [LocalNodeStoreConfig::new(
                node_id,
                tmp.path().join(name).join("node-0001"),
            )],
            &[0],
            ec_shape,
        )
        .unwrap();
        map.install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
            node_id,
            socket_path.clone(),
        )])
        .unwrap();
        map.install_unix_object_generation_metadata_clients([
            LocalUnixObjectGenerationMetadataNodeClientConfig::new(node_id, socket_path.clone()),
        ])
        .unwrap();
        let map = Arc::new(map);
        let cluster = StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
        (map, cluster)
    };
    let (map, loser) = build_frontend("frontend-loser");
    let (_winner_map, winner) = build_frontend("frontend-winner");
    let winner = Arc::new(winner);
    let bucket = crate::tests::bucket_name("remote-object-generation-rpc-conflict");
    let key = crate::tests::object_key("key");
    let winner_reservation = crate::tests::stream_session_id("winner-gen");
    let loser_reservation = crate::tests::stream_session_id("loser-gen");
    let hook_ran = Arc::new(AtomicBool::new(false));
    let _hook_guard = loser.test_install_before_metadata_command_pending_install_hook({
        let winner = Arc::clone(&winner);
        let bucket = bucket.clone();
        let key = key.clone();
        let winner_reservation = winner_reservation.clone();
        let hook_ran = Arc::clone(&hook_ran);
        Arc::new(move || {
            if hook_ran.swap(true, Ordering::SeqCst) {
                return;
            }
            let generation = winner
                .reserve_put_object_generation(&bucket, &key, &winner_reservation)
                .unwrap();
            assert_eq!(generation, GenerationId::new(1).unwrap());
        })
    });

    let loser_generation = loser
        .reserve_put_object_generation(&bucket, &key, &loser_reservation)
        .unwrap();

    assert!(hook_ran.load(Ordering::SeqCst));
    assert_eq!(loser_generation, GenerationId::new(2).unwrap());
    let frontend_pg = map.node(node_id).unwrap().storage_node().get_pg(0).unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*frontend_pg,
            &bucket,
            &key,
            &loser_reservation
        ),
        Err(crate::MetadataError::ObjectGenerationReservationNotFound { .. })
    ));
    let remote_pg = remote.get_pg(0).unwrap();
    assert_eq!(remote_pg.max_metadata_command_log_index(ClusterEpoch::INITIAL).unwrap(), 2,
        "primary revalidation must reject the stale candidate before installing/abandoning an extra command");
    assert_eq!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*remote_pg,
            &bucket,
            &key,
            &winner_reservation
        )
        .unwrap(),
        GenerationId::new(1).unwrap()
    );
    assert_eq!(
        crate::PgMetadataStore::get_object_generation_reservation(
            &*remote_pg,
            &bucket,
            &key,
            &loser_reservation
        )
        .unwrap(),
        GenerationId::new(2).unwrap()
    );
}

#[test]
fn unix_metadata_command_client_install_rejects_relative_socket_path() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();

    let err = map
        .install_unix_metadata_command_clients([LocalUnixMetadataCommandNodeClientConfig::new(
            node_id,
            PathBuf::from("relative-metadata-node-1.sock"),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteMetadataCommandClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-metadata-node-1.sock")
    ));
}

#[test]
fn unix_bucket_metadata_client_install_rejects_relative_socket_path() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();

    let err = map
        .install_unix_bucket_metadata_clients([LocalUnixBucketMetadataNodeClientConfig::new(
            node_id,
            PathBuf::from("relative-bucket-metadata-node-1.sock"),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteBucketMetadataClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-bucket-metadata-node-1.sock")
    ));
}

#[test]
fn unix_bucket_write_reservation_client_install_rejects_relative_socket_path() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();

    let err = map
        .install_unix_bucket_write_reservation_clients([
            LocalUnixBucketWriteReservationNodeClientConfig::new(
                node_id,
                PathBuf::from("relative-bucket-write-node-1.sock"),
            ),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteBucketWriteReservationClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-bucket-write-node-1.sock")
    ));
}

#[test]
fn unix_bucket_write_reservation_client_install_requires_matching_bucket_metadata_client() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();
    let bucket_write_socket_path = tmp.path().join("bucket-write-node-1.sock");

    let err = map
        .install_unix_bucket_write_reservation_clients([
            LocalUnixBucketWriteReservationNodeClientConfig::new(
                node_id,
                bucket_write_socket_path.clone(),
            ),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteBucketWriteReservationClientMissingBucketMetadataClient { id }
            if id == node_id.as_u32()
    ));

    let bucket_metadata_socket_path = tmp.path().join("bucket-metadata-node-1.sock");
    map.install_unix_bucket_metadata_clients([LocalUnixBucketMetadataNodeClientConfig::new(
        node_id,
        bucket_metadata_socket_path.clone(),
    )])
    .unwrap();
    let err = map
        .install_unix_bucket_write_reservation_clients([
            LocalUnixBucketWriteReservationNodeClientConfig::new(
                node_id,
                bucket_write_socket_path.clone(),
            ),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteBucketWriteReservationClientMismatchedBucketMetadataClient {
            id,
            bucket_metadata_socket_path: actual_bucket_metadata_socket_path,
            bucket_write_reservation_socket_path: actual_bucket_write_socket_path,
        } if id == node_id.as_u32()
            && actual_bucket_metadata_socket_path == bucket_metadata_socket_path
            && actual_bucket_write_socket_path == bucket_write_socket_path
    ));

    map.install_unix_bucket_write_reservation_clients([
        LocalUnixBucketWriteReservationNodeClientConfig::new(
            node_id,
            bucket_metadata_socket_path.clone(),
        ),
    ])
    .unwrap();

    let replacement_bucket_metadata_socket_path =
        tmp.path().join("replacement-bucket-metadata-node-1.sock");
    let err = map
        .install_unix_bucket_metadata_clients([LocalUnixBucketMetadataNodeClientConfig::new(
            node_id,
            replacement_bucket_metadata_socket_path.clone(),
        )])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteBucketMetadataClientMismatchedBucketWriteReservationClient {
            id,
            bucket_metadata_socket_path: actual_bucket_metadata_socket_path,
            bucket_write_reservation_socket_path: actual_bucket_write_socket_path,
        } if id == node_id.as_u32()
            && actual_bucket_metadata_socket_path == replacement_bucket_metadata_socket_path
            && actual_bucket_write_socket_path == bucket_metadata_socket_path
    ));

    map.install_unix_bucket_metadata_clients([LocalUnixBucketMetadataNodeClientConfig::new(
        node_id,
        bucket_metadata_socket_path,
    )])
    .unwrap();
}

#[test]
fn unix_object_generation_metadata_client_install_rejects_relative_socket_path() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();

    let err = map
        .install_unix_object_generation_metadata_clients([
            LocalUnixObjectGenerationMetadataNodeClientConfig::new(
                node_id,
                PathBuf::from("relative-object-generation-node-1.sock"),
            ),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteObjectGenerationMetadataClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-object-generation-node-1.sock")
    ));
}

#[test]
fn unix_object_version_metadata_client_install_rejects_relative_socket_path() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();

    let err = map
        .install_unix_object_version_metadata_clients([
            LocalUnixObjectVersionMetadataNodeClientConfig::new(
                node_id,
                PathBuf::from("relative-object-version-node-1.sock"),
            ),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteObjectVersionMetadataClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-object-version-node-1.sock")
    ));
}

#[test]
fn unix_direct_put_metadata_client_install_rejects_relative_socket_path() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();

    let err = map
        .install_unix_direct_put_metadata_clients([
            LocalUnixDirectPutMetadataNodeClientConfig::new(
                node_id,
                PathBuf::from("relative-direct-put-node-1.sock"),
            ),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteDirectPutMetadataClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-direct-put-node-1.sock")
    ));
}

#[test]
fn unix_object_mutation_metadata_client_install_rejects_relative_socket_path() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(1);
    let ec_shape = EcShape { k: 1, m: 0 };
    let mut map = LocalClusterMap::open_with_configs(
        node_id,
        [LocalNodeStoreConfig::new(
            node_id,
            tmp.path().join("node-0001"),
        )],
        &[0],
        ec_shape,
    )
    .unwrap();

    let err = map
        .install_unix_object_mutation_metadata_clients([
            LocalUnixObjectMutationMetadataNodeClientConfig::new(
                node_id,
                PathBuf::from("relative-object-mutation-node-1.sock"),
            ),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteObjectMutationMetadataClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-object-mutation-node-1.sock")
    ));
}

#[test]
fn unix_object_mutation_client_repeats_suspended_null_delete_marker() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_id = NodeId::new(0);
    let pg_id = PgId::new(0);
    let ec_shape = EcShape { k: 1, m: 0 };
    let remote_data_dir = tmp.path().join("remote-repeat-suspended-delete");
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("repeat-suspended-delete.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let bucket = crate::tests::bucket_name("unix-repeat-suspended-delete");
    let key = crate::tests::object_key("key");
    let owner = crate::OwnerIdentity::from_principal("owner");

    {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &remote_data_dir,
            &[pg_id.get()],
            ec_shape,
        )
        .unwrap();
        let pg = remote.get_pg(pg_id.get()).unwrap();
        crate::PgMetadataStore::create_bucket(
            &*pg,
            &bucket,
            "owner",
            &owner.canonical_id,
            &crate::AclGrants::default(),
            false,
            false,
        )
        .unwrap();
        crate::PgMetadataStore::put_bucket_versioning(
            &*pg,
            &bucket,
            crate::BucketVersioningState::Suspended,
        )
        .unwrap();
        crate::PgMetadataStore::put_object_meta(
            &*pg,
            &crate::PutObjectReq::DeleteMarker(crate::PutDeleteMarkerReq {
                bucket: bucket.clone(),
                key: key.clone(),
                version_id: crate::VersionId::Null,
                owner: owner.clone(),
            }),
        )
        .unwrap();
        pg.refresh_metadata_command_state_digest().unwrap();
    }

    let server = StorageNodeServer::bind(StorageNodeProcessConfig {
        node_id,
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: remote_data_dir.clone(),
        default_ec_shape: ec_shape,
        pg_ids: vec![pg_id.get()],
        socket_path: socket_path.clone(),
        pg_routes: vec![StorageNodePgRoute {
            pg_id: pg_id.get(),
            cluster_epoch: ClusterEpoch::INITIAL,
            state: PgState::Active,
            primary_node_id: node_id,
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: vec![node_id],
        }],
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    })
    .unwrap();
    let _server_guard = spawn_storage_node_server(server);

    let mut map = LocalClusterMap::open_frontend_topology_only_with_epoch(
        node_id,
        [node_id],
        &[pg_id.get()],
        ec_shape,
        ClusterEpoch::INITIAL,
    )
    .unwrap();
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        node_id,
        socket_path,
    )])
    .unwrap();
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();

    let repeated = cluster
        .insert_current_delete_marker_if(
            &bucket,
            &key,
            crate::BucketVersioningState::Suspended,
            owner,
            |stored| {
                assert!(matches!(stored, Some(crate::StoredObject::DeleteMarker(_))));
                Ok::<_, ()>(())
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(repeated.version_id, crate::VersionId::Null);
    let remote =
        SharedStorageNode::open_with_default_ec_shape(&remote_data_dir, &[pg_id.get()], ec_shape)
            .unwrap();
    let remote_pg = remote.get_pg(pg_id.get()).unwrap();
    assert!(matches!(
        crate::PgMetadataStore::get_object_meta(&*remote_pg, &bucket, &key).unwrap(),
        crate::StoredObject::DeleteMarker(marker) if marker.version_id == crate::VersionId::Null
    ));
}

#[test]
fn unix_shard_client_install_rejects_relative_socket_paths_before_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0], ec_shape).unwrap();
    let err = map
        .install_unix_shard_clients([
            LocalUnixShardNodeClientConfig::new(
                NodeId::new(0),
                tmp.path().join("sockets").join("node-0.sock"),
            ),
            LocalUnixShardNodeClientConfig::new(NodeId::new(1), "relative-node-1.sock"),
        ])
        .unwrap_err();
    assert!(matches!(
        err,
        ClusterBuildError::RemoteShardClientSocketPathNotAbsolute { path }
            if path == Path::new("relative-node-1.sock")
    ));

    let data_pg_id = DataPgId::new_for_test(PgId::new(0));
    let key = ShardKey::new(&[0x62; 16], 100, 0);
    let location = ShardLocation::new(
        ClusterEpoch::INITIAL,
        data_pg_id,
        key.shard_index(),
        NodeId::new(0),
    );
    let payload = b"still-local-after-failed-install";
    let ack = map
        .write_payload_shard(ClusterEpoch::INITIAL, location, &key, payload)
        .unwrap();
    assert_eq!(ack.stored_size, payload.len() as u64);
    assert_eq!(
        map.node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .read_shard_file(0, &key)
            .unwrap(),
        payload
    );
}

#[test]
fn unix_shard_client_fails_closed_when_storage_node_is_unavailable() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map = LocalClusterMap::open(tmp.path(), &node_ids, &[0], ec_shape).unwrap();
    let socket_path = tmp.path().join("sockets").join("dead-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    map.install_unix_shard_clients([LocalUnixShardNodeClientConfig::new(
        NodeId::new(1),
        socket_path,
    )])
    .unwrap();

    let data_pg_id = DataPgId::new_for_test(PgId::new(0));
    let key = ShardKey::new(&[0x63; 16], 101, 0);
    let location = ShardLocation::new(
        ClusterEpoch::INITIAL,
        data_pg_id,
        key.shard_index(),
        NodeId::new(1),
    );
    let write_err = map
        .write_payload_shard(ClusterEpoch::INITIAL, location, &key, b"dead owner")
        .unwrap_err();
    assert!(matches!(
        write_err,
        ShardIoError::Store {
            source: StoreError::StorageRpc {
                operation: "connect storage-node RPC endpoint",
                failure: crate::storage_rpc::StorageRpcErrorCode::TransportClosed,
                ..
            },
            ..
        }
    ));

    let read_err = map
        .read_payload_shard(
            ClusterEpoch::INITIAL,
            location,
            &key,
            WriteAck {
                stored_size: 10,
                crc64: 0x1234,
            },
        )
        .unwrap_err();
    assert!(matches!(
        read_err,
        ShardIoError::Store {
            source: StoreError::StorageRpc {
                operation: "connect storage-node read-handle RPC endpoint",
                failure: crate::storage_rpc::StorageRpcErrorCode::TransportClosed,
                ..
            },
            ..
        }
    ));
    assert!(matches!(
        map.node(NodeId::new(1))
            .unwrap()
            .storage_node()
            .read_shard_file(0, &key),
        Err(StoreError::NotFound)
    ));
}

#[test]
fn direct_put_publishes_after_remote_shard_io_and_ack_validation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let frontend_dir = tmp.path().join("frontend");
    let mut map = LocalClusterMap::open(&frontend_dir, &node_ids, &[0], ec_shape).unwrap();
    let mut server_configs = Vec::new();
    let mut shard_client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp
            .path()
            .join("sockets")
            .join(format!("node-{}.sock", node_id.as_u32()));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: ClusterEpoch::INITIAL,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join(format!("remote-node-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: vec![0],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: 0,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            }],

            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        shard_client_configs.push(LocalUnixShardNodeClientConfig::new(node_id, socket_path));
    }
    let mut server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_shard_clients(shard_client_configs)
        .unwrap();
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();

    let committed = write_committed_direct_segment(&cluster, b"direct put remote payload");

    assert_eq!(committed.payload, b"direct put remote payload");
    assert_eq!(committed.written.written_shards.len(), 3);
    drop(server_guards);
    for written in &committed.written.written_shards {
        let location = committed
            .locations
            .iter()
            .copied()
            .find(|location| location.shard_index() == written.key.shard_index())
            .unwrap();
        assert!(matches!(
            map.node(location.node_id())
                .unwrap()
                .storage_node()
                .read_shard_file(committed.written.data_pg_id, &written.key),
            Err(StoreError::NotFound)
        ));
        let remote_config = server_configs
            .iter()
            .find(|config| config.node_id == location.node_id())
            .unwrap();
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &remote_config.data_dir,
            &remote_config.pg_ids,
            remote_config.default_ec_shape,
        )
        .unwrap();
        assert_eq!(
            remote
                .read_shard_file(committed.written.data_pg_id, &written.key)
                .unwrap()
                .len() as u64,
            written.ack.stored_size
        );
    }
    let data_pg_primary = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &data_pg_primary.data_dir,
        &data_pg_primary.pg_ids,
        data_pg_primary.default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote_primary.get_pg(committed.written.data_pg_id).unwrap();
    for written in &committed.written.written_shards {
        remote_pg
            .validate_written_shard_ack(&written.key, written.ack)
            .unwrap();
    }
}

#[test]
fn authenticated_unix_direct_put_does_not_allocate_version_after_action_crosses_deadline() {
    const TOPOLOGY_DIGEST: &str =
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut map =
        LocalClusterMap::open(&tmp.path().join("frontend"), &node_ids, &pg_ids, ec_shape).unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(1));
    }
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "authenticated-direct-put-action-deadline-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");

    let credential = ControlPlaneScopedCredential::new(ControlPlaneScopedCredentialInput {
        cluster_id: "direct-put-deadline-test".to_owned(),
        credential_id: "frontend-1".to_owned(),
        credential_version: 1,
        principal: ControlPlaneAuthPrincipal::Frontend {
            instance_id: "frontend-1".to_owned(),
        },
        secret: b"direct-put-deadline-secret".to_vec(),
    })
    .unwrap();
    let server_auth = crate::StorageRpcServerAuthConfig::new(
        credential.cluster_id(),
        ControlPlaneScopedCredentialStore::new(vec![credential.clone()]).unwrap(),
        9,
        TOPOLOGY_DIGEST,
    )
    .unwrap();
    let client_auth =
        crate::FrontendStorageRpcClientCapability::new(credential, 9, TOPOLOGY_DIGEST).unwrap();
    let socket_path = tmp.path().join("sockets").join("node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let server_config = StorageNodeProcessConfig {
        node_id: NodeId::new(1),
        cluster_epoch: ClusterEpoch::INITIAL,
        route_map_validity: RouteMapValidity::Forever,
        data_dir: tmp.path().join("remote-node-1"),
        default_ec_shape: ec_shape,
        pg_ids: pg_ids.to_vec(),
        socket_path: socket_path.clone(),
        pg_routes: pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Active,
                primary_node_id: NodeId::new(1),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect(),
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = Arc::new(
        PreparedStorageNodeServer::new(server_config)
            .with_rpc_auth(server_auth)
            .bind()
            .unwrap(),
    );
    let _server_guard = spawn_shared_storage_node_server_pool(server, 4);
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        NodeId::new(1),
        socket_path,
    )
    .with_frontend_rpc_auth(client_auth.clone())])
        .unwrap();
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("69696969696969696969696969696969".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"authenticated direct put action deadline";
    let segment_okh = [0xd9; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let mut commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );
    commit_req.versioning = crate::BucketVersioningState::Enabled;

    let _action_hook = cluster.test_install_after_direct_put_action_hook(Arc::new(|| true));
    let allocator_calls = Arc::new(AtomicUsize::new(0));
    let allocator_calls_for_hook = Arc::clone(&allocator_calls);
    let _allocator_hook =
        cluster.test_install_before_object_version_command_id_hook(Arc::new(move || {
            allocator_calls_for_hook.fetch_add(1, Ordering::SeqCst);
        }));
    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_calls_for_closure = Arc::clone(&action_calls);
    let error = cluster
        .commit_direct_put_object_from_payload_shards(
            &commit_req,
            &written.written_shards,
            move |_| {
                action_calls_for_closure.fetch_add(1, Ordering::SeqCst);
                Ok::<(), ()>(())
            },
        )
        .unwrap_err();

    assert!(matches!(
        &error,
        crate::ObjectPgActionError::Store(StoreError::MetadataCommandRetryWorkExhausted {
            publication: crate::PutPublicationKnowledge::PublicationExcluded,
            ..
        })
    ));
    let failure = crate::DirectPutFailure::from_object_pg_action(error);
    assert_eq!(
        failure.execution_cause(),
        crate::StorageExecutionCause::Pressure(crate::StoragePressureCause::RetryWorkExhausted)
    );
    assert_eq!(
        failure.publication_knowledge(),
        crate::PutPublicationKnowledge::PublicationExcluded
    );
    assert_eq!(action_calls.load(Ordering::SeqCst), 1);
    assert_eq!(allocator_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn authenticated_unix_direct_put_recovers_across_delayed_route_transition_certificate() {
    const TOPOLOGY_DIGEST: &str =
        "1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let source_epoch = ClusterEpoch::INITIAL;
    let current_epoch = ClusterEpoch::new(source_epoch.get() + 3).unwrap();
    let mut map =
        LocalClusterMap::open(&tmp.path().join("frontend"), &node_ids, &pg_ids, ec_shape).unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(1));
    }
    let topology = map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology();
    let bucket = bucket_for_pg(topology, 1, "authenticated-route-transition-");
    let key = key_for_object_pg(topology, &bucket, 2, "object-");
    let object_pg = topology.object_pg_for(&bucket, &key);

    let credential = ControlPlaneScopedCredential::new(ControlPlaneScopedCredentialInput {
        cluster_id: "direct-put-route-transition-test".to_owned(),
        credential_id: "frontend-1".to_owned(),
        credential_version: 1,
        principal: ControlPlaneAuthPrincipal::Frontend {
            instance_id: "frontend-1".to_owned(),
        },
        secret: b"direct-put-route-transition-secret".to_vec(),
    })
    .unwrap();
    let server_auth = crate::StorageRpcServerAuthConfig::new(
        credential.cluster_id(),
        ControlPlaneScopedCredentialStore::new(vec![credential.clone()]).unwrap(),
        9,
        TOPOLOGY_DIGEST,
    )
    .unwrap();
    let client_auth =
        crate::FrontendStorageRpcClientCapability::new(credential, 9, TOPOLOGY_DIGEST).unwrap();
    let socket_path = tmp
        .path()
        .join("sockets")
        .join("route-transition-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| StorageNodePgRoute {
            pg_id: *pg_id,
            cluster_epoch: source_epoch,
            state: PgState::Active,
            primary_node_id: NodeId::new(1),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: node_ids.to_vec(),
        })
        .collect::<Vec<_>>();
    let server_config = StorageNodeProcessConfig {
        node_id: NodeId::new(1),
        cluster_epoch: source_epoch,
        route_map_validity: RouteMapValidity::until_ms_saturating(
            crate::clock::current_time_millis().saturating_add(60_000),
        ),
        data_dir: tmp.path().join("remote-route-transition-node-1"),
        default_ec_shape: ec_shape,
        pg_ids: pg_ids.to_vec(),
        socket_path: socket_path.clone(),
        pg_routes: source_routes.clone(),
        pending_metadata_command_recoveries: Vec::new(),
        historical_pg_routes: Vec::new(),
    };
    let server = Arc::new(
        PreparedStorageNodeServer::new(server_config.clone())
            .with_rpc_auth(server_auth)
            .bind()
            .unwrap(),
    );
    let _server_guard = spawn_shared_storage_node_server_pool(Arc::clone(&server), 4);
    map.install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
        NodeId::new(1),
        socket_path,
    )
    .with_frontend_rpc_auth(client_auth.clone())])
        .unwrap();
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                current_epoch,
                PgId::new(*pg_id),
                if *pg_id == object_pg {
                    NodeId::new(2)
                } else {
                    NodeId::new(1)
                },
                node_ids.to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let current_configs = node_ids.map(|node_id| {
        LocalNodeStoreConfig::new(
            node_id,
            tmp.path()
                .join("current-frontend")
                .join(format!("node-{}", node_id.as_u32())),
        )
    });
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        current_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map
        .install_unix_storage_node_clients([LocalUnixStorageNodeClientConfig::new(
            NodeId::new(1),
            server_config.socket_path.clone(),
        )
        .with_frontend_rpc_auth(client_auth)])
        .unwrap();
    let current_cluster =
        crate::StorageCluster::from_static_local_map(Arc::new(current_map)).unwrap();
    create_test_bucket(&cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("79797979797979797979797979797970".to_string()).unwrap();
    let generation_id = cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let payload = b"authenticated route transition direct put";
    let segment_okh = [0xda; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let commit_req = direct_put_commit_req(
        &cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );

    let (installed_tx, installed_rx) = std::sync::mpsc::sync_channel(1);
    let (transition_published_tx, transition_published_rx) = std::sync::mpsc::sync_channel(1);
    let transition_published_rx = Arc::new(Mutex::new(transition_published_rx));
    let transition_published_for_hook = Arc::clone(&transition_published_rx);
    let _installed_hook =
        cluster.test_install_direct_put_pending_installed_hook(Arc::new(move |command| {
            installed_tx.send(command.clone()).unwrap();
            transition_published_for_hook
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            false
        }));
    let inject_uncertainty_once = Arc::new(AtomicBool::new(true));
    let inject_uncertainty_once_for_hook = Arc::clone(&inject_uncertainty_once);
    let _uncertainty_hook = cluster.test_install_direct_put_metadata_apply_uncertainty_hook(
        Arc::new(move |_command| {
            if inject_uncertainty_once_for_hook.swap(false, Ordering::SeqCst) {
                request_ops::DirectPutMetadataApplyUncertaintyTestAction::Inject
            } else {
                request_ops::DirectPutMetadataApplyUncertaintyTestAction::None
            }
        }),
    );
    let server_for_transition = Arc::clone(&server);
    let cluster_for_recovery = Arc::clone(&cluster);
    let controller = thread::spawn(move || {
        let command = installed_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let mut transitioned = server_config.clone();
        transitioned.cluster_epoch = current_epoch;
        for route in &mut transitioned.pg_routes {
            route.cluster_epoch = current_epoch;
            if route.pg_id == object_pg {
                route.state = PgState::Peering;
                route.primary_node_id = NodeId::new(2);
            }
        }
        transitioned.historical_pg_routes = source_routes;
        server_for_transition
            .install_control_plane_runtime_config(transitioned.clone())
            .unwrap();
        transition_published_tx.send(()).unwrap();
        let wait_deadline = Instant::now() + Duration::from_secs(5);
        while !cluster_for_recovery
            .test_metadata_command_recovery_awaiting_authorized(PgId::new(object_pg), &command)
        {
            assert!(
                Instant::now() < wait_deadline,
                "direct PUT did not hand its flight to authorized recovery"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let delayed_certificate_error = cluster_for_recovery
            .drain_pending_metadata_command_with_authorized_recovery_route(
                PgId::new(object_pg),
                &command,
                &current_cluster,
            )
            .expect_err("storage node must reject recovery before receiving the certificate");
        assert!(
            request_ops::object_pg_action_error_is_retryable_command_observation(
                &delayed_certificate_error
            ),
            "unexpected delayed-certificate error: {delayed_certificate_error:?}"
        );
        assert!(cluster_for_recovery
            .test_metadata_command_recovery_awaiting_authorized(PgId::new(object_pg), &command,));
        transitioned.pending_metadata_command_recoveries.push((
            PgId::new(object_pg),
            PendingMetadataCommandRecovery::new(
                NodeId::new(1),
                PendingMetadataCommandObservation::new(
                    source_epoch,
                    std::num::NonZeroU64::new(command.id().log_index().get()).unwrap(),
                    command.checksum_crc64(),
                ),
            ),
        ));
        server_for_transition
            .install_control_plane_runtime_config(transitioned)
            .unwrap();
        let recovery_outcome = cluster_for_recovery
            .drain_pending_metadata_command_with_authorized_recovery_route(
                PgId::new(object_pg),
                &command,
                &current_cluster,
            )
            .unwrap();
        assert!(recovery_outcome.is_logically_applied());
        command
    });

    let action_calls = Arc::new(AtomicUsize::new(0));
    let action_calls_for_commit = Arc::clone(&action_calls);
    let outcome = match cluster.commit_direct_put_object_from_payload_shards(
        &commit_req,
        &written.written_shards,
        move |_| {
            action_calls_for_commit.fetch_add(1, Ordering::SeqCst);
            Ok::<(), ()>(())
        },
    ) {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(_)) => panic!("direct PUT action unexpectedly rejected the request"),
        Err(crate::ObjectPgActionError::Store(error)) => {
            panic!("authenticated route-transition recovery failed: {error:?}")
        }
        Err(error) => panic!("authenticated route-transition recovery failed: {error:?}"),
    };
    let command = controller.join().unwrap();

    assert!(!inject_uncertainty_once.load(Ordering::SeqCst));
    assert_eq!(action_calls.load(Ordering::SeqCst), 1);
    assert_eq!(outcome.version_id, crate::VersionId::Null);
    assert!(matches!(
        command.payload(),
        MetadataCommandPayload::CommitDirectPutObject(commit)
            if commit.object.bucket == bucket && commit.object.key == key
    ));
    assert!(pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none());
}

#[test]
fn non_current_epoch_unix_direct_put_commit_fails_closed_and_cleans_remote_state() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map =
        LocalClusterMap::open(&tmp.path().join("frontend"), &node_ids, &pg_ids, ec_shape).unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp
            .path()
            .join("sockets")
            .join(format!("stale-direct-put-node-{}.sock", node_id.as_u32()));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("remote-stale-direct-put-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("56565656565656565656565656565656".to_string()).unwrap();
    let generation_id = current_cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let payload = b"stale epoch remote direct put";
    let segment_okh = [0xc4; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &current_cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    let commit_req = direct_put_commit_req(
        &current_cluster,
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
    );
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    // The stale operation epoch is rejected by local route validation before
    // the direct-put command-build RPC. The remote assertions below prove that
    // cleanup still uses the proof/current placement epoch through Unix clients.
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix direct PUT commit should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix direct PUT commit must not append an object-PG command"
    );
    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        matches!(
            crate::PgMetadataStore::get_object_meta(&*remote_object_pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ),
        "stale Unix direct PUT must not publish object metadata"
    );
    let remote_bucket_pg = remote_primary
        .get_pg(current_cluster.test_bucket_pg_id_for(&bucket))
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "stale Unix direct PUT cleanup must release caller-owned bucket write proof"
    );

    for written_shard in &written.written_shards {
        for config in &server_configs {
            let remote = SharedStorageNode::open_with_default_ec_shape(
                &config.data_dir,
                &config.pg_ids,
                config.default_ec_shape,
            )
            .unwrap();
            assert!(
                matches!(
                    remote.read_shard_file(written.data_pg_id, &written_shard.key),
                    Err(StoreError::NotFound)
                ),
                "stale Unix direct PUT cleanup must delete shard {} from node {}",
                written_shard.key,
                config.node_id.as_u32()
            );
        }
    }
    let remote_data_pg = remote_primary.get_pg(written.data_pg_id).unwrap();
    for written_shard in &written.written_shards {
        assert!(
            matches!(
                remote_data_pg.validate_written_shard_ack(&written_shard.key, written_shard.ack),
                Err(StoreError::NotFound)
            ),
            "stale Unix direct PUT cleanup must delete remote ack for shard {}",
            written_shard.key
        );
    }
}

#[test]
fn control_plane_peering_unix_direct_put_old_primary_fails_closed_and_cleans_remote_state() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!("node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-direct-put")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();

    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);

    let reservation_id =
        crate::SessionId::try_from("68686868686868686868686868686868".to_string()).unwrap();
    let generation_id = source_cluster
        .reserve_put_object_generation(&bucket, &key, &reservation_id)
        .unwrap();
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let payload = b"control-plane peering stale unix direct put";
    let segment_okh = [0xc8; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &source_cluster,
        &bucket,
        &key,
        generation_id,
        0,
        &segment_okh,
        payload,
    )
    .unwrap();
    source_cluster
        .test_register_payload_shard_acks(written.data_pg_id, &written.written_shards)
        .unwrap();
    let source_data_pg_primary = source_routes
        .iter()
        .find(|route| route.pg_id() == PgId::new(written.data_pg_id))
        .unwrap()
        .primary_node_id();
    {
        let primary_config = source_storage_configs
            .iter()
            .find(|config| config.node_id == source_data_pg_primary)
            .unwrap();
        let remote_primary = SharedStorageNode::open_with_default_ec_shape(
            &primary_config.data_dir,
            &pg_ids,
            ec_shape,
        )
        .unwrap();
        let remote_data_pg = remote_primary.get_pg(written.data_pg_id).unwrap();
        for written_shard in &written.written_shards {
            remote_data_pg
                .validate_written_shard_ack(&written_shard.key, written_shard.ack)
                .unwrap();
        }
    }
    let bucket_write_reservation = source_cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            "control-plane-peering-stale-unix-direct-put",
            Some(key.as_str()),
        )
        .unwrap();
    let commit_req = direct_put_commit_req_with_bucket_write_proof(
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &key,
            reservation_id,
            generation_id,
            payload,
            segment_okh,
            written: &written,
        },
        crate::metadata_command::BucketWriteReservationProof::from(
            &bucket_write_reservation.record,
        ),
    );
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-direct-put-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-direct-put")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes.clone());
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );
    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();

    let err = old_primary_cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix direct PUT commit should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix direct PUT must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*object_pg_store, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "old-primary Unix direct PUT must not publish object metadata on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix direct PUT must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix direct PUT must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );
        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg_store, &bucket,)
                .unwrap()
                .is_empty(),
            "old-primary Unix direct PUT must release bucket write reservations on node {:?}",
            config.node_id
        );
        for written_shard in &written.written_shards {
            assert!(
                matches!(
                    remote.read_shard_file(written.data_pg_id, &written_shard.key),
                    Err(StoreError::NotFound)
                ),
                "old-primary Unix direct PUT must delete shard {} from node {:?}",
                written_shard.key,
                config.node_id
            );
        }
    }
    let source_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == source_data_pg_primary)
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &source_primary_config.data_dir,
        &source_primary_config.pg_ids,
        source_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_data_pg = remote_primary.get_pg(written.data_pg_id).unwrap();
    for written_shard in &written.written_shards {
        assert!(
            matches!(
                remote_data_pg.validate_written_shard_ack(&written_shard.key, written_shard.ack),
                Err(StoreError::NotFound)
            ),
            "old-primary Unix direct PUT must delete retained data-PG ack row for shard {}",
            written_shard.key
        );
    }
}

#[test]
fn control_plane_peering_unix_copy_object_destination_old_primary_cleans_remote_staging() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!("copy-node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-copy-object")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();

    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, dst_key, dst_object_pg, _dst_data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_key = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        let source_pg = pg_ids
            .iter()
            .copied()
            .find(|pg_id| *pg_id != dst_object_pg)
            .unwrap();
        key_for_object_pg(topology, &bucket, source_pg, "copy-source-")
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let source_payload = b"control-plane peering stale unix copy source payload";
    let source_segment = write_committed_direct_segment_for_with_okh(
        &source_cluster,
        &bucket,
        &source_key,
        [0xcb; 16],
        source_payload,
    );

    let reservation_id =
        crate::SessionId::try_from("70707070707070707070707070707070".to_string()).unwrap();
    let generation_id = source_cluster
        .reserve_put_object_generation(&bucket, &dst_key, &reservation_id)
        .unwrap();
    let before_dst_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &dst_key)
        .unwrap();
    let dst_segment_okh = [0xcc; 16];
    let written = write_encrypted_direct_put_segment_payload_shards(
        &source_cluster,
        &bucket,
        &dst_key,
        generation_id,
        0,
        &dst_segment_okh,
        &source_segment.payload,
    )
    .unwrap();
    source_cluster
        .test_register_payload_shard_acks(written.data_pg_id, &written.written_shards)
        .unwrap();
    let source_data_pg_primary = source_routes
        .iter()
        .find(|route| route.pg_id() == PgId::new(written.data_pg_id))
        .unwrap()
        .primary_node_id();
    let bucket_write_reservation = source_cluster
        .acquire_durable_bucket_write_reservation(
            &bucket,
            "control-plane-peering-stale-unix-copy-object",
            Some(dst_key.as_str()),
        )
        .unwrap();
    let commit_req = direct_put_commit_req_with_bucket_write_proof(
        DirectPutCommitReqFixture {
            bucket: &bucket,
            key: &dst_key,
            reservation_id,
            generation_id,
            payload: &source_segment.payload,
            segment_okh: dst_segment_okh,
            written: &written,
        },
        crate::metadata_command::BucketWriteReservationProof::from(
            &bucket_write_reservation.record,
        ),
    );
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(
            PgId::new(dst_object_pg),
            vec![NodeId::new(1), NodeId::new(2)],
        )
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == dst_object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-copy-object-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-copy-object")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes.clone());
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map
            .pg_route(PgId::new(dst_object_pg))
            .unwrap()
            .state(),
        PgState::Peering,
        "control-plane acting-set change should put the destination object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(dst_object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the destination acting set"
    );
    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();

    let err = old_primary_cluster
        .commit_direct_put_object_from_payload_shards(&commit_req, &written.written_shards, |_| {
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == dst_object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix CopyObject destination commit should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    let source_object_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .object_pg_for(&bucket, &source_key);
    for config in &server_configs {
        let remote_dst = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &[dst_object_pg],
            config.default_ec_shape,
        )
        .unwrap();
        let dst_pg = remote_dst.get_pg(dst_object_pg).unwrap();
        let state = dst_pg.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_dst_object_pg_proof,
            "old-primary Unix CopyObject destination must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*dst_pg, &bucket, &dst_key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "old-primary Unix CopyObject destination must not publish destination metadata on node {:?}",
            config.node_id
        );
        assert!(
            dst_pg
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix CopyObject destination must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            dst_pg
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix CopyObject destination must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );
        let remote_source = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &[source_object_pg],
            config.default_ec_shape,
        )
        .unwrap();
        let source_pg = remote_source.get_pg(source_object_pg).unwrap();
        let stored =
            crate::PgMetadataStore::get_object_meta(&*source_pg, &bucket, &source_key).unwrap();
        let live = stored.as_live().unwrap();
        assert_eq!(
            live.generation_id, source_segment.generation_id,
            "failed Unix CopyObject destination commit must preserve source object on node {:?}",
            config.node_id
        );
        let remote_bucket = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &[bucket_pg],
            config.default_ec_shape,
        )
        .unwrap();
        let bucket_pg_store = remote_bucket.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(
                &*bucket_pg_store,
                &bucket,
            )
            .unwrap()
            .is_empty(),
            "old-primary Unix CopyObject destination must release bucket write reservations on node {:?}",
            config.node_id
        );
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &[written.data_pg_id],
            config.default_ec_shape,
        )
        .unwrap();
        for written_shard in &written.written_shards {
            assert!(
                matches!(
                    remote.read_shard_file(written.data_pg_id, &written_shard.key),
                    Err(StoreError::NotFound)
                ),
                "old-primary Unix CopyObject destination must delete copied shard {} from node {:?}",
                written_shard.key,
                config.node_id
            );
        }
    }
    let source_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == source_data_pg_primary)
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &source_primary_config.data_dir,
        &[written.data_pg_id],
        source_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_data_pg = remote_primary.get_pg(written.data_pg_id).unwrap();
    for written_shard in &written.written_shards {
        assert!(
            matches!(
                remote_data_pg.validate_written_shard_ack(&written_shard.key, written_shard.ack),
                Err(StoreError::NotFound)
            ),
            "old-primary Unix CopyObject destination must delete retained data-PG ack row for shard {}",
            written_shard.key
        );
    }
}

#[test]
fn control_plane_peering_unix_object_delete_old_primary_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!("delete-node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-delete")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    let committed = write_committed_direct_segment_for(
        &source_cluster,
        &bucket,
        &key,
        b"control-plane peering stale unix delete",
    );
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-delete-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-delete")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let err = old_primary_cluster
        .delete_current_object_if(&bucket, &key, |_| Ok::<(), ()>(()))
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix object delete should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix object delete must not append an object-PG command on node {:?}",
            config.node_id
        );
        let stored = crate::PgMetadataStore::get_object_meta(&*object_pg_store, &bucket, &key)
            .unwrap()
            .into_live()
            .unwrap();
        assert_eq!(
            stored.generation_id, committed.generation_id,
            "old-primary Unix object delete must preserve the live object on node {:?}",
            config.node_id
        );
        assert!(
            !crate::PgMetadataStore::payload_reclaim_exists(
                &*object_pg_store,
                &bucket,
                &key,
                committed.generation_id
            )
            .unwrap(),
            "old-primary Unix object delete must not publish reclaim metadata on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix object delete must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix object delete must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );
        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg_store, &bucket,)
                .unwrap()
                .is_empty(),
            "old-primary Unix object delete must leave no bucket-write reservation on node {:?}",
            config.node_id
        );
    }
}

#[test]
fn control_plane_peering_unix_object_metadata_old_primary_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!("metadata-node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-metadata")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    let committed = write_committed_direct_segment_for(
        &source_cluster,
        &bucket,
        &key,
        b"control-plane peering stale unix metadata",
    );
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-metadata-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-metadata")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let tags =
        "<Tagging><TagSet><Tag><Key>stale</Key><Value>ignored</Value></Tag></TagSet></Tagging>";
    let err = old_primary_cluster
        .put_object_tags_if(&bucket, &key, None, tags, |stored| {
            Ok::<_, ()>(stored.version_id())
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::error::ObjectMetadataActionFailure::Source(crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            })) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix object metadata update should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix object metadata update must not append an object-PG command on node {:?}",
            config.node_id
        );
        let stored = crate::PgMetadataStore::get_object_meta(&*object_pg_store, &bucket, &key)
            .unwrap()
            .into_live()
            .unwrap();
        assert_eq!(
            stored.generation_id, committed.generation_id,
            "old-primary Unix object metadata update must preserve the live object on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::get_object_tags(
                &*object_pg_store,
                &bucket,
                &key,
                crate::VersionId::Null,
            )
            .unwrap(),
            None,
            "old-primary Unix object metadata update must not publish tags on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix object metadata update must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix object metadata update must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );
        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg_store, &bucket,)
                .unwrap()
                .is_empty(),
            "old-primary Unix object metadata update must leave no bucket-write reservation on node {:?}",
            config.node_id
        );
    }
}

#[test]
fn control_plane_peering_unix_multipart_completion_old_primary_fails_closed_without_remote_mutation(
) {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!("multipart-node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-multipart-completion")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let (req, _) =
        seed_streamed_multipart_completion(&source_cluster, &bucket, &key, "unixpeeringcomplete");
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-multipart-completion-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-multipart-completion")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let err = old_primary_cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix multipart completion should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix multipart completion must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*object_pg_store, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "old-primary Unix multipart completion must not publish object metadata on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_multipart_upload(&*object_pg_store, &req.upload_id).is_ok(),
            "old-primary Unix multipart completion must leave upload in progress on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part(
                &*object_pg_store,
                &req.upload_id,
                req.part_records[0].part_number,
            )
            .unwrap(),
            req.part_records[0],
            "old-primary Unix multipart completion must preserve selected part row on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                &*object_pg_store,
                &req.upload_id,
            )
            .unwrap(),
            req.selected_streaming_segments,
            "old-primary Unix multipart completion must preserve staged segment rows on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix multipart completion must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix multipart completion must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );

        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(
                &*bucket_pg_store,
                &bucket,
            )
            .unwrap()
            .is_empty(),
            "old-primary Unix multipart completion must leave no bucket-write reservation on node {:?}",
            config.node_id
        );
    }
}

#[test]
fn control_plane_peering_unix_multipart_abort_old_primary_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!("multipart-abort-node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-multipart-abort")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        let bucket = bucket_for_pg(topology, 1, "unix-multipart-abort-peering-");
        let object_pg = 2;
        let key = key_for_object_pg(topology, &bucket, object_pg, "object-");
        (bucket, key, object_pg)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let (req, _) =
        seed_streamed_multipart_completion(&source_cluster, &bucket, &key, "unixpeeringabort");
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-multipart-abort-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-multipart-abort")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let err = old_primary_cluster
        .abort_multipart_upload(&bucket, &key, &req.upload_id)
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix multipart abort should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix multipart abort must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_multipart_upload(&*object_pg_store, &req.upload_id).is_ok(),
            "old-primary Unix multipart abort must leave upload in progress on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::get_multipart_part(
                &*object_pg_store,
                &req.upload_id,
                req.part_records[0].part_number,
            )
            .unwrap(),
            req.part_records[0],
            "old-primary Unix multipart abort must preserve selected part row on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
                &*object_pg_store,
                &req.upload_id,
            )
            .unwrap(),
            req.selected_streaming_segments,
            "old-primary Unix multipart abort must preserve staged segment rows on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix multipart abort must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix multipart abort must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );

        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(&*bucket_pg_store, &bucket,)
                .unwrap()
                .is_empty(),
            "old-primary Unix multipart abort must leave no bucket-write reservation on node {:?}",
            config.node_id
        );
    }
}

#[test]
fn control_plane_peering_unix_upload_part_session_old_primary_fails_closed_without_remote_mutation()
{
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!("upload-part-node-{}.sock", node_id.as_u32()))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-upload-part-session")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let upload_id = upload_id_from_label("unixpeeringuppart");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    source_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = source_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-upload-part-session-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-upload-part-session")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let session_id = crate::tests::stream_session_id("unixpeeruppart");
    let err = old_primary_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix UploadPart session create should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix UploadPart session create must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_multipart_upload(&*object_pg_store, &upload_id).is_ok(),
            "old-primary Unix UploadPart session create must preserve the in-progress upload on node {:?}",
            config.node_id
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_stream_upload(&*object_pg_store, &session_id),
                Err(crate::MetadataError::StreamSessionNotFound { .. })
            ),
            "old-primary Unix UploadPart session create must not publish a stream session on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::list_stream_segments(&*object_pg_store, &session_id)
                .unwrap()
                .is_empty(),
            "old-primary Unix UploadPart session create must not publish segment rows on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix UploadPart session create must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix UploadPart session create must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );

        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(
                &*bucket_pg_store,
                &bucket,
            )
            .unwrap()
            .is_empty(),
            "old-primary Unix UploadPart session create must leave no bucket-write reservation on node {:?}",
            config.node_id
        );
    }
}

#[test]
fn control_plane_peering_unix_upload_part_finalize_old_primary_preserves_remote_staging() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!(
                                "upload-part-finalize-node-{}.sock",
                                node_id.as_u32()
                            ))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-upload-part-finalize")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let upload_id = upload_id_from_label("unixpeerfin");
    let payload = b"peering unix streamed upload part finalize";
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(payload, 1, 0);
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: encrypted.encryption.clone(),
    };
    source_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = source_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let session_id = crate::tests::stream_session_id("unixpeerfin");
    source_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap();
    let payload_crc64 = encrypted.payload_crc64;
    let (_target, segment) = source_cluster
        .prepare_stream_segment_append(
            &bucket,
            &key,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64,
            },
        )
        .unwrap();
    let written = source_cluster
        .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
        .unwrap();
    let segment =
        stream_segment_with_shard_integrity(segment, encrypted.storage_bytes.len(), &written);
    let placement_key = super::super::super::segment_payload_placement_key(
        &segment.segment_okh,
        segment.segment_vid,
    );
    let written_locations = source_cluster
        .place_payload_shards(
            DataPgId::new_for_test(PgId::new(segment.data_pg_id)),
            EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            },
            &placement_key,
        )
        .unwrap();
    let shard_batch = written
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    source_cluster
        .commit_stream_segment_append(
            &bucket,
            &key,
            &session_id,
            segment.segment_index,
            &segment,
            &shard_batch,
        )
        .unwrap();
    assert_encrypted_test_stream_segment_stored(&source_cluster, &segment, &encrypted);
    let source_data_pg_primary = source_routes
        .iter()
        .find(|route| route.pg_id() == PgId::new(segment.data_pg_id))
        .unwrap()
        .primary_node_id();
    {
        let primary_config = source_storage_configs
            .iter()
            .find(|config| config.node_id == source_data_pg_primary)
            .unwrap();
        let remote_primary = SharedStorageNode::open_with_default_ec_shape(
            &primary_config.data_dir,
            &pg_ids,
            ec_shape,
        )
        .unwrap();
        let remote_data_pg = remote_primary.get_pg(segment.data_pg_id).unwrap();
        for written_shard in &written {
            remote_data_pg
                .validate_written_shard_ack(&written_shard.key, written_shard.ack)
                .unwrap();
        }
    }
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-upload-part-finalize-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-upload-part-finalize")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes.clone());
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let err = old_primary_cluster
        .finalize_upload_part_stream(
            &bucket,
            &key,
            stream_part_finalize_input(
                &upload_id,
                &session_id,
                1,
                0,
                checksum::crc64::checksum(&[]),
            ),
            |_| -> Result<crate::PreparedStreamPartCommit<()>, ()> {
                panic!(
                    "old-primary UploadPart finalization should fail before preparing commit metadata"
                )
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix UploadPart finalization should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix UploadPart finalization must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_multipart_upload(&*object_pg_store, &upload_id).is_ok(),
            "old-primary Unix UploadPart finalization must preserve the in-progress upload on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_stream_upload(&*object_pg_store, &session_id).is_ok(),
            "old-primary Unix UploadPart finalization must preserve the active stream session on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::list_stream_segments(&*object_pg_store, &session_id)
                .unwrap()
                .len(),
            1,
            "old-primary Unix UploadPart finalization must preserve staged segment metadata on node {:?}",
            config.node_id
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_multipart_part(&*object_pg_store, &upload_id, 1),
                Err(crate::MetadataError::PartNotFound { .. })
            ),
            "old-primary Unix UploadPart finalization must not publish multipart part metadata on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix UploadPart finalization must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix UploadPart finalization must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );

        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(
                &*bucket_pg_store,
                &bucket,
            )
            .unwrap()
            .is_empty(),
            "old-primary Unix UploadPart finalization must leave no bucket-write reservation on node {:?}",
            config.node_id
        );
    }

    for (written_shard, location) in written.iter().zip(written_locations) {
        let config = server_configs
            .iter()
            .find(|config| config.node_id == location.node_id())
            .unwrap();
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        assert_eq!(
            remote
                .read_shard_file(segment.data_pg_id, &written_shard.key)
                .unwrap()
                .len() as u64,
            written_shard.ack.stored_size,
            "old-primary Unix UploadPart finalization must preserve staged shard file {} on node {}",
            written_shard.key,
            config.node_id.as_u32()
        );
    }
    let data_pg_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == source_data_pg_primary)
        .unwrap();
    let data_pg_primary = SharedStorageNode::open_with_default_ec_shape(
        &data_pg_primary_config.data_dir,
        &data_pg_primary_config.pg_ids,
        data_pg_primary_config.default_ec_shape,
    )
    .unwrap();
    let data_pg_store = data_pg_primary.get_pg(segment.data_pg_id).unwrap();
    for written_shard in &written {
        data_pg_store
            .validate_written_shard_ack(&written_shard.key, written_shard.ack)
            .unwrap();
    }
}

#[test]
fn control_plane_peering_unix_stream_put_finalize_old_primary_preserves_remote_staging() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!(
                                "stream-put-finalize-node-{}.sock",
                                node_id.as_u32()
                            ))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-stream-put-finalize")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let session_id = crate::tests::stream_session_id("unixpeerputfin");
    let payload = b"peering unix streamed put object finalize";
    let encrypted = crate::tests::sse_s3_segment_test_fixture(payload, 0);
    source_cluster
        .create_put_object_stream_session_record(
            &bucket,
            &key,
            &session_id,
            encrypted.encryption.clone(),
        )
        .unwrap();
    let payload_crc64 = encrypted.payload_crc64;
    let (_target, segment) = source_cluster
        .prepare_stream_segment_append(
            &bucket,
            &key,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64,
            },
        )
        .unwrap();
    let written = source_cluster
        .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
        .unwrap();
    let segment =
        stream_segment_with_shard_integrity(segment, encrypted.storage_bytes.len(), &written);
    let placement_key = super::super::super::segment_payload_placement_key(
        &segment.segment_okh,
        segment.segment_vid,
    );
    let written_locations = source_cluster
        .place_payload_shards(
            DataPgId::new_for_test(PgId::new(segment.data_pg_id)),
            EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            },
            &placement_key,
        )
        .unwrap();
    let shard_batch = written
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    source_cluster
        .commit_stream_segment_append(
            &bucket,
            &key,
            &session_id,
            segment.segment_index,
            &segment,
            &shard_batch,
        )
        .unwrap();
    assert_encrypted_test_stream_segment_stored(&source_cluster, &segment, &encrypted);
    let source_data_pg_primary = source_routes
        .iter()
        .find(|route| route.pg_id() == PgId::new(segment.data_pg_id))
        .unwrap()
        .primary_node_id();
    {
        let primary_config = source_storage_configs
            .iter()
            .find(|config| config.node_id == source_data_pg_primary)
            .unwrap();
        let remote_primary = SharedStorageNode::open_with_default_ec_shape(
            &primary_config.data_dir,
            &pg_ids,
            ec_shape,
        )
        .unwrap();
        let remote_data_pg = remote_primary.get_pg(segment.data_pg_id).unwrap();
        for written_shard in &written {
            remote_data_pg
                .validate_written_shard_ack(&written_shard.key, written_shard.ack)
                .unwrap();
        }
    }
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stream_reservation_id = source_cluster
        .load_stream_upload_session(&bucket, &key, &session_id)
        .unwrap()
        .bucket_write_reservation
        .unwrap()
        .reservation_id;
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-stream-put-finalize-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-stream-put-finalize")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let err = old_primary_cluster
        .finalize_put_object_stream(
            &bucket,
            &key,
            &session_id,
            payload.len() as u64,
            |_| -> Result<crate::PreparedStreamPutCommit<()>, ()> {
                panic!("old-primary stream PUT finalization should fail before preparing commit metadata")
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix stream PUT finalization should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    let bucket_primary_node_id = current_map
        .metadata_pg_primary_node(current_epoch, PgId::new(bucket_pg))
        .unwrap()
        .node_id();
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix stream PUT finalization must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_object_meta(&*object_pg_store, &bucket, &key),
                Err(crate::MetadataError::ObjectNotFound)
            ),
            "old-primary Unix stream PUT finalization must not publish object metadata on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_stream_upload(&*object_pg_store, &session_id).is_ok(),
            "old-primary Unix stream PUT finalization must preserve the active stream session on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::list_stream_segments(&*object_pg_store, &session_id)
                .unwrap(),
            vec![segment.clone()],
            "old-primary Unix stream PUT finalization must preserve staged segment metadata on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix stream PUT finalization must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix stream PUT finalization must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );

        if config.node_id == bucket_primary_node_id {
            let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
            assert!(
                crate::PgMetadataStore::durable_bucket_write_reservations(
                    &*bucket_pg_store,
                    &bucket,
                )
                .unwrap()
                .iter()
                .any(|reservation| reservation.reservation_id == stream_reservation_id),
                "old-primary Unix stream PUT finalization must preserve its stream bucket write reservation on the bucket primary"
            );
        }
    }

    for (written_shard, location) in written.iter().zip(written_locations) {
        let config = server_configs
            .iter()
            .find(|config| config.node_id == location.node_id())
            .unwrap();
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        assert_eq!(
            remote
                .read_shard_file(segment.data_pg_id, &written_shard.key)
                .unwrap()
                .len() as u64,
            written_shard.ack.stored_size,
            "old-primary Unix stream PUT finalization must preserve staged shard file {} on node {}",
            written_shard.key,
            config.node_id.as_u32()
        );
    }
    let data_pg_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == source_data_pg_primary)
        .unwrap();
    let data_pg_primary = SharedStorageNode::open_with_default_ec_shape(
        &data_pg_primary_config.data_dir,
        &data_pg_primary_config.pg_ids,
        data_pg_primary_config.default_ec_shape,
    )
    .unwrap();
    let data_pg_store = data_pg_primary.get_pg(segment.data_pg_id).unwrap();
    for written_shard in &written {
        data_pg_store
            .validate_written_shard_ack(&written_shard.key, written_shard.ack)
            .unwrap();
    }
}

#[test]
fn control_plane_peering_unix_upload_part_copy_finalize_old_primary_preserves_remote_staging() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let mut authority = crate::control_plane::SingleAuthorityControlPlane::open(
        crate::control_plane::FileControlPlaneStore::new(tmp.path().join("control-plane.state")),
    )
    .unwrap();
    authority
        .bootstrap_initial_cluster_map(
            node_ids
                .iter()
                .map(|node_id| {
                    (
                        *node_id,
                        tmp.path()
                            .join("control-plane-sockets")
                            .join(format!(
                                "upload-part-copy-finalize-node-{}.sock",
                                node_id.as_u32()
                            ))
                            .to_string_lossy()
                            .into_owned(),
                    )
                })
                .collect(),
            pg_ids.iter().copied().map(PgId::new).collect(),
        )
        .unwrap();
    let source_epoch = authority.snapshot().cluster_epoch();
    let source_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), source_epoch)
                .unwrap();
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                PgState::Active,
            )
        })
        .collect::<Vec<_>>();

    let source_storage_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("remote-peering-stale-upload-part-copy-finalize")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let source_map = Arc::new(
        LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            NodeId::new(0),
            source_storage_configs.clone(),
            &pg_ids,
            ec_shape,
            source_epoch,
            source_routes.iter().map(LocalPgRoute::from),
        )
        .unwrap(),
    );
    let (bucket, key, object_pg, _data_pg) = {
        let topology = source_map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };
    let source_cluster =
        crate::StorageCluster::from_static_local_map(Arc::clone(&source_map)).unwrap();
    create_test_bucket(&source_cluster, &bucket);
    let upload_id = upload_id_from_label("unixpeercopyfin");
    let payloads = [
        b"peering unix copied source segment one".as_slice(),
        b"peering unix copied source segment two".as_slice(),
    ];
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::sse_s3_multipart_segment_test_fixture(payloads[0], 2, 0)
            .encryption,
    };
    source_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = source_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let session_id = crate::tests::stream_session_id("unixpeercpyfin");
    source_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &session_id,
        )
        .unwrap();

    let mut staged = Vec::new();
    for (segment_index, payload) in payloads.into_iter().enumerate() {
        let encrypted =
            crate::tests::sse_s3_multipart_segment_test_fixture(payload, 2, segment_index as u32);
        let payload_crc64 = encrypted.payload_crc64;
        let (_target, segment) = source_cluster
            .prepare_stream_segment_append(
                &bucket,
                &key,
                &crate::PrepareStreamUploadSegmentAppendReq {
                    session_id: session_id.clone(),
                    segment_index: segment_index as u32,
                    size: encrypted.logical_size,
                    segment_crc64: encrypted.storage_crc64,
                    payload_crc64,
                },
            )
            .unwrap();
        let written = source_cluster
            .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
            .unwrap();
        let placement_key = super::super::super::segment_payload_placement_key(
            &segment.segment_okh,
            segment.segment_vid,
        );
        let written_locations = source_cluster
            .place_payload_shards(
                DataPgId::new_for_test(PgId::new(segment.data_pg_id)),
                EcShape {
                    k: segment.ec_k,
                    m: segment.ec_m,
                },
                &placement_key,
            )
            .unwrap();
        let shard_batch = written
            .iter()
            .map(|written| (&written.key, written.ack))
            .collect::<Vec<_>>();
        source_cluster
            .commit_stream_segment_append(
                &bucket,
                &key,
                &session_id,
                segment.segment_index,
                &segment,
                &shard_batch,
            )
            .unwrap();
        assert_encrypted_test_stream_segment_stored(&source_cluster, &segment, &encrypted);
        let source_data_pg_primary = source_routes
            .iter()
            .find(|route| route.pg_id() == PgId::new(segment.data_pg_id))
            .unwrap()
            .primary_node_id();
        {
            let primary_config = source_storage_configs
                .iter()
                .find(|config| config.node_id == source_data_pg_primary)
                .unwrap();
            let remote_primary = SharedStorageNode::open_with_default_ec_shape(
                &primary_config.data_dir,
                &pg_ids,
                ec_shape,
            )
            .unwrap();
            let remote_data_pg = remote_primary.get_pg(segment.data_pg_id).unwrap();
            for written_shard in &written {
                remote_data_pg
                    .validate_written_shard_ack(&written_shard.key, written_shard.ack)
                    .unwrap();
            }
        }
        staged.push((segment, written, written_locations, source_data_pg_primary));
    }
    let before_object_pg_proof = source_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    drop(source_cluster);
    drop(source_map);

    authority
        .set_pg_acting_set(PgId::new(object_pg), vec![NodeId::new(1), NodeId::new(2)])
        .unwrap();
    let current_epoch = authority.snapshot().cluster_epoch();
    let current_routes = pg_ids
        .iter()
        .map(|pg_id| {
            let route = authority
                .snapshot()
                .reconstructed_pg_route_at_epoch(PgId::new(*pg_id), current_epoch)
                .unwrap();
            let state = if *pg_id == object_pg {
                PgState::Peering
            } else {
                PgState::Active
            };
            crate::control_plane::PgRouteSnapshot::reconstructed(
                route.cluster_epoch(),
                route.pg_id(),
                route.primary_node_id(),
                route.acting_set().to_vec(),
                state,
            )
        })
        .collect::<Vec<_>>();
    let historical_pg_routes = source_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let current_pg_routes = current_routes
        .iter()
        .map(|route| StorageNodePgRoute {
            pg_id: route.pg_id().get(),
            cluster_epoch: route.cluster_epoch(),
            state: route.state(),
            primary_node_id: route.primary_node_id(),
            metadata_transfer_destination_epoch: None,
            metadata_read_route: None,
            acting_set: route.acting_set().to_vec(),
        })
        .collect::<Vec<_>>();
    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_config in &source_storage_configs {
        let socket_path = tmp.path().join("sockets").join(format!(
            "peering-stale-upload-part-copy-finalize-node-{}.sock",
            node_config.node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id: node_config.node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: node_config.data_dir.clone(),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: current_pg_routes.clone(),
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: historical_pg_routes.clone(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(
            node_config.node_id,
            socket_path,
        ));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }

    let frontend_configs = node_ids
        .iter()
        .map(|node_id| {
            LocalNodeStoreConfig::new(
                *node_id,
                tmp.path()
                    .join("frontend-peering-stale-upload-part-copy-finalize")
                    .join(format!("node-{:04}", node_id.as_u32())),
            )
        })
        .collect::<Vec<_>>();
    let mut current_map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
        NodeId::new(0),
        frontend_configs,
        &pg_ids,
        ec_shape,
        current_epoch,
        current_routes.iter().map(LocalPgRoute::from),
    )
    .unwrap();
    current_map.test_install_historical_pg_routes(source_routes);
    current_map
        .install_unix_storage_node_clients(client_configs)
        .unwrap();
    let current_map = Arc::new(current_map);
    assert_eq!(
        current_map.pg_route(PgId::new(object_pg)).unwrap().state(),
        PgState::Peering,
        "control-plane acting-set change should put the object PG into Peering"
    );
    assert!(
        !current_map
            .pg_route(PgId::new(object_pg))
            .unwrap()
            .acting_set()
            .contains(&NodeId::new(0)),
        "the old source primary should no longer be in the current acting set"
    );

    let old_primary_cluster = crate::StorageCluster::test_from_local_map_with_epoch(
        Arc::clone(&current_map),
        source_epoch,
    )
    .unwrap();
    let err = old_primary_cluster
        .finalize_upload_part_stream(
            &bucket,
            &key,
            stream_part_finalize_input(
                &upload_id,
                &session_id,
                2,
                0,
                checksum::crc64::checksum(&[]),
            ),
            |_| -> Result<crate::PreparedStreamPartCommit<()>, ()> {
                panic!(
                    "old-primary UploadPartCopy finalization should fail before preparing commit metadata"
                )
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == source_epoch
                && observed_current_epoch == current_epoch
        ),
        "old-primary Unix UploadPartCopy finalization should fail closed after control-plane Peering transition, got {err:?}"
    );

    let bucket_pg = current_map
        .node(NodeId::new(0))
        .unwrap()
        .storage_node()
        .pg_topology()
        .bucket_pg_for(&bucket);
    for config in &server_configs {
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let object_pg_store = remote.get_pg(object_pg).unwrap();
        let state = object_pg_store.metadata_command_replica_state().unwrap();
        let proof = crate::control_plane::PgMetadataProof::current(
            state.applied_log_index,
            state.applied_log_hash,
            state.state_digest,
        );
        assert_eq!(
            proof, before_object_pg_proof,
            "old-primary Unix UploadPartCopy finalization must not append an object-PG command on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_multipart_upload(&*object_pg_store, &upload_id).is_ok(),
            "old-primary Unix UploadPartCopy finalization must preserve the in-progress upload on node {:?}",
            config.node_id
        );
        assert!(
            crate::PgMetadataStore::get_stream_upload(&*object_pg_store, &session_id).is_ok(),
            "old-primary Unix UploadPartCopy finalization must preserve the active stream session on node {:?}",
            config.node_id
        );
        assert_eq!(
            crate::PgMetadataStore::list_stream_segments(&*object_pg_store, &session_id)
                .unwrap()
                .len(),
            staged.len(),
            "old-primary Unix UploadPartCopy finalization must preserve copied staged segment metadata on node {:?}",
            config.node_id
        );
        assert!(
            matches!(
                crate::PgMetadataStore::get_multipart_part(&*object_pg_store, &upload_id, 2),
                Err(crate::MetadataError::PartNotFound { .. })
            ),
            "old-primary Unix UploadPartCopy finalization must not publish multipart part metadata on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), source_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix UploadPartCopy finalization must not leave a source-epoch pending command on node {:?}",
            config.node_id
        );
        assert!(
            object_pg_store
                .pending_metadata_command_envelope(config.node_id.as_u32(), current_epoch)
                .unwrap()
                .is_none(),
            "old-primary Unix UploadPartCopy finalization must not leave a current-epoch pending command on node {:?}",
            config.node_id
        );

        let bucket_pg_store = remote.get_pg(bucket_pg).unwrap();
        assert!(
            crate::PgMetadataStore::durable_bucket_write_reservations(
                &*bucket_pg_store,
                &bucket,
            )
            .unwrap()
            .is_empty(),
            "old-primary Unix UploadPartCopy finalization must leave no bucket-write reservation on node {:?}",
            config.node_id
        );
    }

    for (segment, written, locations, source_data_pg_primary) in &staged {
        for (written_shard, location) in written.iter().zip(locations) {
            let config = server_configs
                .iter()
                .find(|config| config.node_id == location.node_id())
                .unwrap();
            let remote = SharedStorageNode::open_with_default_ec_shape(
                &config.data_dir,
                &config.pg_ids,
                config.default_ec_shape,
            )
            .unwrap();
            assert_eq!(
                remote
                    .read_shard_file(segment.data_pg_id, &written_shard.key)
                    .unwrap()
                    .len() as u64,
                written_shard.ack.stored_size,
                "old-primary Unix UploadPartCopy finalization must preserve copied shard file {} on node {}",
                written_shard.key,
                config.node_id.as_u32()
            );
        }
        let data_pg_primary_config = server_configs
            .iter()
            .find(|config| config.node_id == *source_data_pg_primary)
            .unwrap();
        let data_pg_primary = SharedStorageNode::open_with_default_ec_shape(
            &data_pg_primary_config.data_dir,
            &data_pg_primary_config.pg_ids,
            data_pg_primary_config.default_ec_shape,
        )
        .unwrap();
        let data_pg_store = data_pg_primary.get_pg(segment.data_pg_id).unwrap();
        for written_shard in written {
            data_pg_store
                .validate_written_shard_ack(&written_shard.key, written_shard.ack)
                .unwrap();
        }
    }
}

#[test]
fn non_current_epoch_unix_stream_append_commit_fails_closed_and_cleans_remote_state() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map = LocalClusterMap::open(
        &tmp.path().join("frontend-stream-append-stale"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp.path().join("sockets").join(format!(
            "stale-stream-append-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("remote-stale-stream-append-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);
    let session_id = crate::tests::stream_session_id("unixstaleappend");
    let payload = b"stale unix stream append";
    let encrypted = crate::tests::sse_s3_segment_test_fixture(payload, 0);
    current_cluster
        .create_put_object_stream_session_record(
            &bucket,
            &key,
            &session_id,
            encrypted.encryption.clone(),
        )
        .unwrap();
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let payload_crc64 = encrypted.payload_crc64;
    let (_target, segment) = current_cluster
        .prepare_stream_segment_append(
            &bucket,
            &key,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64,
            },
        )
        .unwrap();
    let written = current_cluster
        .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
        .unwrap();
    let placement_key = super::super::super::segment_payload_placement_key(
        &segment.segment_okh,
        segment.segment_vid,
    );
    let written_locations = current_cluster
        .place_payload_shards(
            DataPgId::new_for_test(PgId::new(segment.data_pg_id)),
            EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            },
            &placement_key,
        )
        .unwrap();
    for (written_shard, location) in written.iter().zip(written_locations) {
        let config = server_configs
            .iter()
            .find(|config| config.node_id == location.node_id())
            .unwrap();
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        let shard = remote
            .read_shard_file(segment.data_pg_id, &written_shard.key)
            .unwrap();
        assert_eq!(shard.len() as u64, written_shard.ack.stored_size);
        assert_eq!(checksum::crc64::checksum(&shard), written_shard.ack.crc64);
    }
    let shard_batch = written
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .commit_stream_segment_append(
            &bucket,
            &key,
            &session_id,
            segment.segment_index,
            &segment,
            &shard_batch,
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix stream append commit should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix stream append commit must not append an object-PG command"
    );

    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        remote_object_pg
            .pending_metadata_command_slot(NodeId::new(0).as_u32(), current_epoch)
            .unwrap()
            .is_none(),
        "stale Unix stream append commit must not leave a remote pending command"
    );
    assert!(
        crate::PgMetadataStore::get_stream_upload(&*remote_object_pg, &session_id).is_ok(),
        "stale Unix stream append commit must preserve the in-progress session"
    );
    assert!(
        crate::PgMetadataStore::list_stream_segments(&*remote_object_pg, &session_id)
            .unwrap()
            .is_empty(),
        "stale Unix stream append commit must not publish staged segment metadata"
    );

    for written_shard in &written {
        for config in &server_configs {
            let remote = SharedStorageNode::open_with_default_ec_shape(
                &config.data_dir,
                &config.pg_ids,
                config.default_ec_shape,
            )
            .unwrap();
            assert!(
                matches!(
                    remote.read_shard_file(segment.data_pg_id, &written_shard.key),
                    Err(StoreError::NotFound)
                ),
                "stale Unix stream append cleanup must delete shard {} from node {}",
                written_shard.key,
                config.node_id.as_u32()
            );
        }
    }
    let remote_data_pg = remote_primary.get_pg(segment.data_pg_id).unwrap();
    for written_shard in &written {
        assert!(
            matches!(
                remote_data_pg.validate_written_shard_ack(&written_shard.key, written_shard.ack),
                Err(StoreError::NotFound)
            ),
            "stale Unix stream append cleanup must delete remote ack for shard {}",
            written_shard.key
        );
    }
}

#[test]
fn non_current_epoch_unix_upload_part_stream_session_create_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map = LocalClusterMap::open(
        &tmp.path().join("frontend-upload-part-session-stale"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp.path().join("sockets").join(format!(
            "stale-upload-part-session-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join(format!(
                "remote-stale-upload-part-session-{}",
                node_id.as_u32()
            )),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);
    let upload_id = upload_id_from_label("unixstaleuppart");
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::metadata_only_test_encryption(),
    };
    current_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = current_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();
    let session_id = crate::tests::stream_session_id("unixstaleuppart");

    let err = stale_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix UploadPart session create should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix UploadPart session create must not append an object-PG command"
    );
    current_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();

    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        remote_object_pg
            .pending_metadata_command_slot(NodeId::new(0).as_u32(), current_epoch)
            .unwrap()
            .is_none(),
        "stale Unix UploadPart session create must not leave a remote pending command"
    );
    assert!(
        crate::PgMetadataStore::get_multipart_upload(&*remote_object_pg, &upload_id).is_ok(),
        "stale Unix UploadPart session create must preserve the in-progress upload"
    );
    assert!(
        matches!(
            crate::PgMetadataStore::get_stream_upload(&*remote_object_pg, &session_id),
            Err(crate::MetadataError::StreamSessionNotFound { .. })
        ),
        "stale Unix UploadPart session create must not publish a stream session"
    );
    assert!(
        crate::PgMetadataStore::list_stream_segments(&*remote_object_pg, &session_id)
            .unwrap()
            .is_empty(),
        "stale Unix UploadPart session create must not publish segment rows"
    );
    let remote_bucket_pg = remote_primary
        .get_pg(current_cluster.test_bucket_pg_id_for(&bucket))
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "stale Unix UploadPart session create must not leave bucket write reservations"
    );
}

#[test]
fn non_current_epoch_unix_upload_part_stream_finalize_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map = LocalClusterMap::open(
        &tmp.path().join("frontend-upload-part-finalize-stale"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp.path().join("sockets").join(format!(
            "stale-upload-part-finalize-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join(format!(
                "remote-stale-upload-part-finalize-{}",
                node_id.as_u32()
            )),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);
    let upload_id = upload_id_from_label("unixstalefinal");
    let payload = b"stale unix streamed upload part finalize";
    let encrypted = crate::tests::sse_s3_multipart_segment_test_fixture(payload, 1, 0);
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: encrypted.encryption.clone(),
    };
    current_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = current_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let session_id = crate::tests::stream_session_id("unixstalefinal");
    current_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            1,
            &session_id,
        )
        .unwrap();
    let payload_crc64 = encrypted.payload_crc64;
    let (_target, segment) = current_cluster
        .prepare_stream_segment_append(
            &bucket,
            &key,
            &crate::PrepareStreamUploadSegmentAppendReq {
                session_id: session_id.clone(),
                segment_index: 0,
                size: encrypted.logical_size,
                segment_crc64: encrypted.storage_crc64,
                payload_crc64,
            },
        )
        .unwrap();
    let written = current_cluster
        .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
        .unwrap();
    let shard_batch = written
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect::<Vec<_>>();
    current_cluster
        .commit_stream_segment_append(
            &bucket,
            &key,
            &session_id,
            segment.segment_index,
            &segment,
            &shard_batch,
        )
        .unwrap();
    assert_encrypted_test_stream_segment_stored(&current_cluster, &segment, &encrypted);
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .finalize_upload_part_stream(
            &bucket,
            &key,
            stream_part_finalize_input(
                &upload_id,
                &session_id,
                1,
                0,
                checksum::crc64::checksum(&[]),
            ),
            |_| -> Result<crate::PreparedStreamPartCommit<()>, ()> {
                panic!("stale UploadPart finalization should fail before preparing commit metadata")
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix UploadPart finalization should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix UploadPart finalization must not append an object-PG command"
    );
    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        remote_object_pg
            .pending_metadata_command_slot(NodeId::new(0).as_u32(), current_epoch)
            .unwrap()
            .is_none(),
        "stale Unix UploadPart finalization must not leave a remote pending command"
    );
    assert!(
        crate::PgMetadataStore::get_stream_upload(&*remote_object_pg, &session_id).is_ok(),
        "stale Unix UploadPart finalization must preserve the active stream session"
    );
    assert_eq!(
        crate::PgMetadataStore::list_stream_segments(&*remote_object_pg, &session_id)
            .unwrap()
            .len(),
        1,
        "stale Unix UploadPart finalization must preserve staged segment metadata"
    );
    assert!(
        matches!(
            crate::PgMetadataStore::get_multipart_part(&*remote_object_pg, &upload_id, 1),
            Err(crate::MetadataError::PartNotFound { .. })
        ),
        "stale Unix UploadPart finalization must not publish multipart part metadata"
    );
    let remote_bucket_pg = remote_primary
        .get_pg(current_cluster.test_bucket_pg_id_for(&bucket))
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "stale Unix UploadPart finalization must not leave bucket write reservations"
    );
    let placement_key = super::super::super::segment_payload_placement_key(
        &segment.segment_okh,
        segment.segment_vid,
    );
    let locations = current_cluster
        .place_payload_shards(
            DataPgId::new_for_test(PgId::new(segment.data_pg_id)),
            EcShape {
                k: segment.ec_k,
                m: segment.ec_m,
            },
            &placement_key,
        )
        .unwrap();
    for (written_shard, location) in written.iter().zip(locations) {
        let config = server_configs
            .iter()
            .find(|config| config.node_id == location.node_id())
            .unwrap();
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        assert_eq!(
            remote
                .read_shard_file(segment.data_pg_id, &written_shard.key)
                .unwrap()
                .len() as u64,
            written_shard.ack.stored_size,
            "stale Unix UploadPart finalization must preserve staged shard file {} on node {}",
            written_shard.key,
            config.node_id.as_u32()
        );
        remote_primary
            .get_pg(segment.data_pg_id)
            .unwrap()
            .validate_written_shard_ack(&written_shard.key, written_shard.ack)
            .unwrap();
    }
}

#[test]
fn non_current_epoch_unix_upload_part_copy_finalize_preserves_copied_staging() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map = LocalClusterMap::open(
        &tmp.path().join("frontend-upload-part-copy-finalize-stale"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp.path().join("sockets").join(format!(
            "stale-upload-part-copy-finalize-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join(format!(
                "remote-stale-upload-part-copy-finalize-{}",
                node_id.as_u32()
            )),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);
    let upload_id = upload_id_from_label("unixstalecopyfin");
    let payloads = [
        b"stale unix copied source segment one".as_slice(),
        b"stale unix copied source segment two".as_slice(),
    ];
    let create = crate::CreateMultipartUploadReq {
        upload_id: upload_id.clone(),
        bucket: bucket.clone(),
        key: key.clone(),
        tags: None,
        metadata_blob: crate::SerializedMetadataBlob::default(),
        system_metadata_blob: crate::SerializedSystemMetadataBlob::default(),
        initiator: crate::OwnerIdentity::from_principal("initiator"),
        owner: crate::OwnerIdentity::from_principal("owner"),
        acl_grants: crate::AclGrants::default(),
        public_read: false,
        object_lock: crate::ObjectLockState::default(),
        checksum: None,
        encryption: crate::tests::sse_s3_multipart_segment_test_fixture(payloads[0], 2, 0)
            .encryption,
    };
    current_cluster
        .create_multipart_upload(
            &bucket,
            &key,
            crate::BucketSnapshotRequest::default(),
            |_snapshot, existing_object| {
                assert!(existing_object.is_none());
                Ok::<_, ()>(((), create.clone()))
            },
        )
        .unwrap()
        .unwrap();
    let upload = current_cluster
        .load_in_progress_multipart_upload(&bucket, &key, &upload_id)
        .unwrap();
    let session_id = crate::tests::stream_session_id("unixstalecpyfin");
    current_cluster
        .create_upload_part_stream_session(
            &crate::AuthorizedMultipartUploadRecord::assume_authorized(upload),
            2,
            &session_id,
        )
        .unwrap();

    let mut staged = Vec::new();
    for (segment_index, payload) in payloads.into_iter().enumerate() {
        let encrypted =
            crate::tests::sse_s3_multipart_segment_test_fixture(payload, 2, segment_index as u32);
        let payload_crc64 = encrypted.payload_crc64;
        let (_target, segment) = current_cluster
            .prepare_stream_segment_append(
                &bucket,
                &key,
                &crate::PrepareStreamUploadSegmentAppendReq {
                    session_id: session_id.clone(),
                    segment_index: segment_index as u32,
                    size: encrypted.logical_size,
                    segment_crc64: encrypted.storage_crc64,
                    payload_crc64,
                },
            )
            .unwrap();
        let written = current_cluster
            .write_stream_segment_payload_shards(&segment, &encrypted.storage_bytes)
            .unwrap();
        let shard_batch = written
            .iter()
            .map(|written| (&written.key, written.ack))
            .collect::<Vec<_>>();
        current_cluster
            .commit_stream_segment_append(
                &bucket,
                &key,
                &session_id,
                segment.segment_index,
                &segment,
                &shard_batch,
            )
            .unwrap();
        assert_encrypted_test_stream_segment_stored(&current_cluster, &segment, &encrypted);
        staged.push((segment, written));
    }
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .finalize_upload_part_stream(
            &bucket,
            &key,
            stream_part_finalize_input(
                &upload_id,
                &session_id,
                2,
                0,
                checksum::crc64::checksum(&[]),
            ),
            |_| -> Result<crate::PreparedStreamPartCommit<()>, ()> {
                panic!("stale UploadPartCopy finalization should fail before preparing commit metadata")
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix UploadPartCopy finalization should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix UploadPartCopy finalization must not append an object-PG command"
    );
    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        remote_object_pg
            .pending_metadata_command_slot(NodeId::new(0).as_u32(), current_epoch)
            .unwrap()
            .is_none(),
        "stale Unix UploadPartCopy finalization must not leave a remote pending command"
    );
    assert!(
        crate::PgMetadataStore::get_stream_upload(&*remote_object_pg, &session_id).is_ok(),
        "stale Unix UploadPartCopy finalization must preserve the active stream session"
    );
    assert_eq!(
        crate::PgMetadataStore::list_stream_segments(&*remote_object_pg, &session_id)
            .unwrap()
            .len(),
        staged.len(),
        "stale Unix UploadPartCopy finalization must preserve all copied staged segment metadata"
    );
    assert!(
        matches!(
            crate::PgMetadataStore::get_multipart_part(&*remote_object_pg, &upload_id, 2),
            Err(crate::MetadataError::PartNotFound { .. })
        ),
        "stale Unix UploadPartCopy finalization must not publish multipart part metadata"
    );
    let remote_bucket_pg = remote_primary
        .get_pg(current_cluster.test_bucket_pg_id_for(&bucket))
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "stale Unix UploadPartCopy finalization must not leave bucket write reservations"
    );
    for (segment, written) in staged {
        let placement_key = super::super::super::segment_payload_placement_key(
            &segment.segment_okh,
            segment.segment_vid,
        );
        let locations = current_cluster
            .place_payload_shards(
                DataPgId::new_for_test(PgId::new(segment.data_pg_id)),
                EcShape {
                    k: segment.ec_k,
                    m: segment.ec_m,
                },
                &placement_key,
            )
            .unwrap();
        for (written_shard, location) in written.iter().zip(locations) {
            let config = server_configs
                .iter()
                .find(|config| config.node_id == location.node_id())
                .unwrap();
            let remote = SharedStorageNode::open_with_default_ec_shape(
                &config.data_dir,
                &config.pg_ids,
                config.default_ec_shape,
            )
            .unwrap();
            assert_eq!(
                remote
                    .read_shard_file(segment.data_pg_id, &written_shard.key)
                    .unwrap()
                    .len() as u64,
                written_shard.ack.stored_size,
                "stale Unix UploadPartCopy finalization must preserve copied shard file {} on node {}",
                written_shard.key,
                config.node_id.as_u32()
            );
            remote_primary
                .get_pg(segment.data_pg_id)
                .unwrap()
                .validate_written_shard_ack(&written_shard.key, written_shard.ack)
                .unwrap();
        }
    }
}

#[test]
fn non_current_epoch_unix_multipart_completion_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map = LocalClusterMap::open(
        &tmp.path().join("frontend-multipart-completion"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp.path().join("sockets").join(format!(
            "stale-multipart-completion-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join(format!(
                "remote-stale-multipart-completion-{}",
                node_id.as_u32()
            )),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    create_test_bucket(&current_cluster, &bucket);
    let (req, _) =
        seed_streamed_multipart_completion(&current_cluster, &bucket, &key, "unixstalecomplete");
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .complete_multipart_upload_commit_serialized(req.clone())
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix multipart completion should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix multipart completion must not append an object-PG command"
    );
    assert!(
        pending_metadata_command_for_test(&map, PgId::new(object_pg), &bucket).is_none(),
        "stale Unix multipart completion must not leave a pending command"
    );

    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        matches!(
            crate::PgMetadataStore::get_object_meta(&*remote_object_pg, &bucket, &key),
            Err(crate::MetadataError::ObjectNotFound)
        ),
        "stale Unix multipart completion must not publish object metadata"
    );
    assert!(
        crate::PgMetadataStore::get_multipart_upload(&*remote_object_pg, &req.upload_id).is_ok(),
        "stale Unix multipart completion must leave upload in progress"
    );
    assert_eq!(
        crate::PgMetadataStore::get_multipart_part(
            &*remote_object_pg,
            &req.upload_id,
            req.part_records[0].part_number
        )
        .unwrap(),
        req.part_records[0],
        "stale Unix multipart completion must preserve selected part row"
    );
    assert_eq!(
        crate::PgMetadataStore::get_all_multipart_part_segments_for_upload(
            &*remote_object_pg,
            &req.upload_id
        )
        .unwrap(),
        req.selected_streaming_segments,
        "stale Unix multipart completion must preserve staged segment rows"
    );
    let remote_bucket_pg = remote_primary
        .get_pg(current_cluster.test_bucket_pg_id_for(&bucket))
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "stale Unix multipart completion must not leave bucket write reservations"
    );
}

#[test]
fn non_current_epoch_unix_object_metadata_update_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map = LocalClusterMap::open(
        &tmp.path().join("frontend-object-metadata"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp.path().join("sockets").join(format!(
            "stale-object-metadata-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("remote-stale-object-metadata-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let committed = write_committed_direct_segment_for(
        &current_cluster,
        &bucket,
        &key,
        b"stale unix object metadata",
    );
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();
    let tags =
        "<Tagging><TagSet><Tag><Key>stale</Key><Value>ignored</Value></Tag></TagSet></Tagging>";

    let err = stale_cluster
        .put_object_tags_if(&bucket, &key, None, tags, |stored| {
            Ok::<_, ()>(stored.version_id())
        })
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::error::ObjectMetadataActionFailure::Source(crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            })) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix object metadata update should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix object metadata update must not append an object-PG command"
    );

    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        remote_object_pg
            .pending_metadata_command_slot(NodeId::new(0).as_u32(), current_epoch)
            .unwrap()
            .is_none(),
        "stale Unix object metadata update must not leave a remote pending command"
    );
    let stored = crate::PgMetadataStore::get_object_meta(&*remote_object_pg, &bucket, &key)
        .unwrap()
        .into_live()
        .unwrap();
    assert_eq!(stored.generation_id, committed.generation_id);
    assert_eq!(
        crate::PgMetadataStore::get_object_tags(
            &*remote_object_pg,
            &bucket,
            &key,
            crate::VersionId::Null,
        )
        .unwrap(),
        None,
        "stale Unix object metadata update must not publish tags"
    );
    let remote_bucket_pg = remote_primary
        .get_pg(current_cluster.test_bucket_pg_id_for(&bucket))
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "stale Unix object metadata update must not leave bucket write reservations"
    );
}

#[test]
fn non_current_epoch_unix_object_delete_fails_closed_without_remote_mutation() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let pg_ids = [0, 1, 2, 3];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let stale_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let mut map = LocalClusterMap::open(
        &tmp.path().join("frontend-object-delete"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    for pg_id in pg_ids {
        set_route_primary(&mut map, pg_id, NodeId::new(0));
    }
    let (bucket, key, object_pg, _data_pg) = {
        let topology = map
            .node(NodeId::new(0))
            .unwrap()
            .storage_node()
            .pg_topology();
        bucket_key_with_distinct_object_and_data_pg(topology)
    };

    let mut server_configs = Vec::new();
    let mut client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp.path().join("sockets").join(format!(
            "stale-object-delete-node-{}.sock",
            node_id.as_u32()
        ));
        private_socket_dir(socket_path.parent().unwrap());
        let pg_routes = pg_ids
            .iter()
            .map(|pg_id| StorageNodePgRoute {
                pg_id: *pg_id,
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            })
            .collect();
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("remote-stale-object-delete-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes,
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        client_configs.push(LocalUnixStorageNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    map.install_unix_storage_node_clients(client_configs)
        .unwrap();
    let map = Arc::new(map);
    let current_cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let committed = write_committed_direct_segment_for(
        &current_cluster,
        &bucket,
        &key,
        b"stale unix object delete",
    );
    let before_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    let stale_cluster =
        crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), stale_epoch)
            .unwrap();

    let err = stale_cluster
        .delete_current_object_if(&bucket, &key, |_| Ok::<(), ()>(()))
        .unwrap_err();
    assert!(
        matches!(
            err,
            crate::ObjectPgActionError::Store(StoreError::StaleMetadataOperation {
                pg_id,
                operation_epoch,
                current_epoch: observed_current_epoch,
            }) if pg_id == object_pg
                && operation_epoch == stale_epoch
                && observed_current_epoch == current_epoch
        ),
        "stale Unix object delete should fail closed before command build, got {err:?}"
    );

    let after_object_pg_proof = current_cluster
        .test_object_pg_metadata_proof(&bucket, &key)
        .unwrap();
    assert_eq!(
        after_object_pg_proof, before_object_pg_proof,
        "stale Unix object delete must not append an object-PG command"
    );

    let remote_primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &remote_primary_config.data_dir,
        &remote_primary_config.pg_ids,
        remote_primary_config.default_ec_shape,
    )
    .unwrap();
    let remote_object_pg = remote_primary.get_pg(object_pg).unwrap();
    assert!(
        remote_object_pg
            .pending_metadata_command_slot(NodeId::new(0).as_u32(), current_epoch)
            .unwrap()
            .is_none(),
        "stale Unix object delete must not leave a remote pending command"
    );
    let stored = crate::PgMetadataStore::get_object_meta(&*remote_object_pg, &bucket, &key)
        .unwrap()
        .into_live()
        .unwrap();
    assert_eq!(stored.generation_id, committed.generation_id);
    assert!(
        !crate::PgMetadataStore::payload_reclaim_exists(
            &*remote_object_pg,
            &bucket,
            &key,
            committed.generation_id
        )
        .unwrap(),
        "stale Unix object delete must not publish reclaim metadata"
    );
    let remote_bucket_pg = remote_primary
        .get_pg(current_cluster.test_bucket_pg_id_for(&bucket))
        .unwrap();
    assert!(
        crate::PgMetadataStore::durable_bucket_write_reservations(&*remote_bucket_pg, &bucket)
            .unwrap()
            .is_empty(),
        "stale Unix object delete must not leave bucket write reservations"
    );
}

#[test]
fn retained_payload_cleanup_binds_unix_files_and_historical_ack_primary() {
    let (_serial, tmp) = unix_client_tempdir();
    let nodes = [2, 0, 1].map(NodeId::new);
    let ec = EcShape { k: 1, m: 1 };
    let old_epoch = ClusterEpoch::new(7).unwrap();
    let epoch = ClusterEpoch::new(9).unwrap();
    let pg = DataPgId::new_for_test(PgId::new(0));
    let hash = [0x96; 16];
    let vid = GenerationId::new(3).unwrap();
    let locations = place_payload_shards_for_pg_route(
        old_epoch,
        pg,
        ec,
        &crate::cluster::segment_payload_placement_key(&hash, vid),
        &nodes,
    )
    .unwrap();
    let old_primary = nodes
        .into_iter()
        .find(|id| locations.iter().all(|l| l.node_id() != *id))
        .unwrap();
    let current_primary = locations[0].node_id();
    assert_ne!(old_primary, current_primary);
    let route = |epoch, primary| StorageNodePgRoute {
        pg_id: pg.get(),
        cluster_epoch: epoch,
        state: PgState::Active,
        primary_node_id: primary,
        metadata_transfer_destination_epoch: None,
        metadata_read_route: None,
        acting_set: nodes.to_vec(),
    };
    let mut map = LocalClusterMap::open_frontend_topology_only_with_epoch(
        current_primary,
        nodes,
        &[pg.get()],
        ec,
        epoch,
    )
    .unwrap();
    set_route_primary(&mut map, pg.get(), current_primary);
    map.test_install_historical_pg_routes([PgRouteSnapshot::reconstructed(
        old_epoch,
        pg.pg_id(),
        old_primary,
        nodes.to_vec(),
        PgState::Active,
    )]);
    private_socket_dir(&tmp.path().join("sockets"));
    let mut remotes = std::collections::BTreeMap::new();
    let mut servers = Vec::new();
    let mut clients = Vec::new();
    for node in nodes {
        let socket = tmp.path().join(format!("sockets/{}.sock", node.as_u32()));
        let server = StorageNodeServer::bind(StorageNodeProcessConfig {
            node_id: node,
            cluster_epoch: epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp.path().join(format!("remote-{}", node.as_u32())),
            default_ec_shape: ec,
            pg_ids: vec![pg.get()],
            socket_path: socket.clone(),
            pg_routes: vec![route(epoch, current_primary)],
            pending_metadata_command_recoveries: vec![],
            historical_pg_routes: vec![route(old_epoch, old_primary)],
        })
        .unwrap();
        remotes.insert(node, server.test_storage_node());
        servers.push(spawn_storage_node_server(server));
        clients.push(LocalUnixShardNodeClientConfig::new(node, socket));
    }
    map.install_unix_shard_clients(clients).unwrap();
    let map = Arc::new(map);
    let cluster = StorageCluster::from_static_local_map(map.clone()).unwrap();
    let keys: Vec<_> = locations
        .iter()
        .map(|l| ShardKey::new(&hash, vid.get(), l.shard_index().get()))
        .collect();
    let bytes = b"retained cleanup physical fixture";
    let mut acks = Vec::new();
    for (location, key) in locations.iter().zip(&keys) {
        acks.push(
            remotes[&location.node_id()]
                .write_shard_file(pg.get(), key, bytes)
                .unwrap(),
        );
    }
    // The retained session and the current route name the same file.
    let old = locations[0];
    let current = ShardLocation::new(epoch, pg, old.shard_index(), old.node_id());
    let mut lease = map.acquire_retained_shard_read(old, &keys[0]).unwrap();
    assert!(matches!(
        map.delete_payload_shard_for_current_route(epoch, current, &keys[0]),
        Err(ShardIoError::Store {
            source: StoreError::StorageRpcResourceExhausted { .. },
            ..
        })
    ));
    assert!(matches!(
        remotes[&old.node_id()].write_shard_file(pg.get(), &keys[0], b"repair"),
        Err(StoreError::ShardReadInProgress)
    ));
    assert_eq!(lease.read().unwrap(), (bytes.to_vec(), acks[0]));
    lease.release().unwrap();

    let old_node = &remotes[&old_primary];
    for (key, ack) in keys.iter().zip(&acks) {
        old_node
            .get_pg(pg.get())
            .unwrap()
            .register_written_shards_batch_exact(&[(key, *ack)])
            .unwrap();
    }
    // The current primary has a same-key canary: accidentally selecting it
    // instead of the exact retained primary must be observable.
    remotes[&current_primary]
        .get_pg(pg.get())
        .unwrap()
        .register_written_shards_batch_exact(&[(&keys[0], acks[0])])
        .unwrap();
    let crossed = ShardKey::new(&[0x97; 16], vid.get(), 0);
    old_node
        .get_pg(pg.get())
        .unwrap()
        .register_written_shards_batch_exact(&[(&crossed, acks[0])])
        .unwrap();
    cluster.delete_payload_shard_keys_best_effort_at_epoch(
        old_epoch,
        pg.get(),
        ec,
        &hash,
        vid,
        [keys[0].clone(), crossed.clone()],
    );
    for (location, (key, ack)) in locations.iter().zip(keys.iter().zip(&acks)) {
        assert_eq!(
            remotes[&location.node_id()]
                .read_shard_file(pg.get(), key)
                .unwrap(),
            bytes
        );
        old_node
            .get_pg(pg.get())
            .unwrap()
            .validate_written_shard_ack(key, *ack)
            .unwrap();
    }
    old_node
        .get_pg(pg.get())
        .unwrap()
        .validate_written_shard_ack(&crossed, acks[0])
        .unwrap();
    for _ in 0..2 {
        cluster.delete_payload_shard_keys_best_effort_at_epoch(
            old_epoch,
            pg.get(),
            ec,
            &hash,
            vid,
            [keys[0].clone()],
        );
        assert!(matches!(
            remotes[&locations[0].node_id()].read_shard_file(pg.get(), &keys[0]),
            Err(StoreError::NotFound)
        ));
        assert!(matches!(
            old_node
                .get_pg(pg.get())
                .unwrap()
                .validate_written_shard_ack(&keys[0], acks[0]),
            Err(StoreError::NotFound)
        ));
        assert_eq!(
            remotes[&locations[1].node_id()]
                .read_shard_file(pg.get(), &keys[1])
                .unwrap(),
            bytes
        );
        old_node
            .get_pg(pg.get())
            .unwrap()
            .validate_written_shard_ack(&keys[1], acks[1])
            .unwrap();
        old_node
            .get_pg(pg.get())
            .unwrap()
            .validate_written_shard_ack(&crossed, acks[0])
            .unwrap();
        remotes[&current_primary]
            .get_pg(pg.get())
            .unwrap()
            .validate_written_shard_ack(&keys[0], acks[0])
            .unwrap();
    }
}

#[test]
fn historical_payload_shard_inspection_can_route_to_unix_storage_node_client() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::new(8).unwrap();
    let mut map = LocalClusterMap::open_frontend_topology_only_with_epoch(
        NodeId::new(0),
        node_ids,
        &[0],
        ec_shape,
        current_epoch,
    )
    .unwrap();
    let socket_path = tmp.path().join("sockets").join("historical-node-1.sock");
    private_socket_dir(socket_path.parent().unwrap());
    let remote_data_dir = tmp.path().join("historical-remote-node-1");
    let data_pg_id = DataPgId::new_for_test(PgId::new(0));
    let historical_epoch = ClusterEpoch::new(7).unwrap();
    let segment_okh = [0x7b; 16];
    let segment_vid = GenerationId::new(3).unwrap();
    let placement_key = crate::cluster::segment_payload_placement_key(&segment_okh, segment_vid);
    let locations = place_payload_shards_for_pg_route(
        historical_epoch,
        data_pg_id,
        ec_shape,
        &placement_key,
        &node_ids,
    )
    .unwrap();
    let location = locations[0];
    let target_node = location.node_id();
    let historical_route = crate::control_plane::PgRouteSnapshot::reconstructed(
        historical_epoch,
        data_pg_id.pg_id(),
        target_node,
        node_ids.to_vec(),
        PgState::Active,
    );
    map.test_install_historical_pg_routes([historical_route.clone()]);
    let shard_key = ShardKey::new(
        &segment_okh,
        segment_vid.get(),
        location.shard_index().get(),
    );
    let payload = b"historical shard inspection over unix";
    let remote = SharedStorageNode::open_with_default_ec_shape(
        &remote_data_dir,
        &[data_pg_id.get()],
        ec_shape,
    )
    .unwrap();
    let ack = remote
        .write_shard_file(data_pg_id.get(), &shard_key, payload)
        .unwrap();
    remote
        .get_pg(data_pg_id.get())
        .unwrap()
        .register_written_shards_batch_exact(&[(&shard_key, ack)])
        .unwrap();

    let server = Arc::new(
        StorageNodeServer::bind(StorageNodeProcessConfig {
            node_id: target_node,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: remote_data_dir,
            default_ec_shape: ec_shape,
            pg_ids: vec![data_pg_id.get()],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: data_pg_id.get(),
                cluster_epoch: current_epoch,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            }],

            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: vec![StorageNodePgRoute {
                pg_id: historical_route.pg_id().get(),
                cluster_epoch: historical_route.cluster_epoch(),
                state: historical_route.state(),
                primary_node_id: historical_route.primary_node_id(),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: historical_route.acting_set().to_vec(),
            }],
        })
        .unwrap(),
    );
    let server_thread = {
        let server = Arc::clone(&server);
        thread::spawn(move || {
            for _ in 0..5 {
                server.accept_one().unwrap();
            }
        })
    };
    map.install_unix_shard_clients([LocalUnixShardNodeClientConfig::new(
        target_node,
        socket_path,
    )])
    .unwrap();

    let (observed, observed_ack) = map
        .read_payload_shard_for_historical_inspection(location, &shard_key)
        .unwrap();

    assert_eq!(observed, payload);
    assert_eq!(observed_ack, ack);
    let mut observed_range = [0; 9];
    map.read_payload_shard_range_for_historical_inspection_into(
        location,
        &shard_key,
        ack,
        4,
        &mut observed_range,
    )
    .unwrap();
    assert_eq!(&observed_range, &payload[4..13]);
    let shard_ack_route = map
        .metadata_pg_primary_node_for_retained_cleanup(historical_epoch, data_pg_id.pg_id())
        .unwrap()
        .retained_shard_ack_client()
        .open_retained_shard_ack_route(historical_epoch, data_pg_id, &shard_key)
        .unwrap();
    assert_eq!(
        shard_ack_route
            .load_written_shard_ack_for_historical_inspection()
            .unwrap(),
        ack
    );
    let local_read = map
        .node(target_node)
        .unwrap()
        .storage_node()
        .read_shard_file(data_pg_id.get(), &shard_key);
    assert!(
        matches!(
            local_read,
            Err(StoreError::NotFound | StoreError::PgNotFound { .. })
        ),
        "frontend-local shard should remain absent: {local_read:?}"
    );
    let deleter = map
        .open_retained_placed_segment_shard_deleter(
            historical_epoch,
            data_pg_id,
            ec_shape,
            &segment_okh,
            segment_vid,
        )
        .unwrap();
    let crossed_key = ShardKey::new(&[0x7c; 16], segment_vid.get(), location.shard_index().get());
    let crossed_error = deleter.delete_matching_key(&crossed_key).unwrap_err();
    assert!(matches!(
        crossed_error,
        ShardIoError::Store {
            source: StoreError::PayloadShardSetMismatch { reason },
            ..
        } if reason == format!(
            "shard key does not match placed segment identity at shard index {}",
            location.shard_index().get()
        )
    ));
    assert_eq!(
        remote
            .read_shard_file(data_pg_id.get(), &shard_key)
            .unwrap(),
        payload
    );
    deleter.delete_matching_key(&shard_key).unwrap();
    shard_ack_route.delete_retained_shard_ack(None).unwrap();
    assert!(matches!(
        remote.read_shard_file(data_pg_id.get(), &shard_key),
        Err(StoreError::NotFound)
    ));
    assert!(matches!(
        remote
            .get_pg(data_pg_id.get())
            .unwrap()
            .validate_written_shard_ack(&shard_key, ack),
        Err(StoreError::NotFound)
    ));
    server_thread.join().unwrap();
}

#[test]
fn cross_epoch_segment_read_uses_retained_route_over_unix_storage_nodes() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [
        NodeId::new(0),
        NodeId::new(1),
        NodeId::new(2),
        NodeId::new(3),
        NodeId::new(4),
        NodeId::new(5),
    ];
    let old_acting_set = vec![NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let new_acting_set = vec![NodeId::new(3), NodeId::new(4), NodeId::new(5)];
    let pg_ids = [0];
    let ec_shape = EcShape { k: 2, m: 1 };
    let current_epoch = ClusterEpoch::INITIAL;
    let next_epoch = ClusterEpoch::new(current_epoch.get() + 1).unwrap();
    let old_route = PgRouteSnapshot::reconstructed(
        current_epoch,
        PgId::new(0),
        NodeId::new(0),
        old_acting_set,
        PgState::Active,
    );
    let new_route = PgRouteSnapshot::reconstructed(
        next_epoch,
        PgId::new(0),
        NodeId::new(3),
        new_acting_set,
        PgState::Active,
    );
    let mut current_map = LocalClusterMap::open(
        &tmp.path().join("frontend-current-read"),
        &node_ids,
        &pg_ids,
        ec_shape,
    )
    .unwrap();
    current_map.test_install_pg_routes([old_route.clone()]);

    let mut server_configs = Vec::new();
    let mut shard_client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp
            .path()
            .join("sockets")
            .join(format!("cross-epoch-read-node-{}.sock", node_id.as_u32()));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: current_epoch,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("cross-epoch-read-remote-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: pg_ids.to_vec(),
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute::from(&old_route)],
            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        shard_client_configs.push(LocalUnixShardNodeClientConfig::new(node_id, socket_path));
    }
    let mut _server_guards = Vec::new();
    for config in server_configs.iter().cloned() {
        let server = StorageNodeServer::bind(config).unwrap();
        _server_guards.push(spawn_storage_node_server(server));
    }
    current_map
        .install_unix_shard_clients(shard_client_configs.clone())
        .unwrap();
    let current_cluster =
        crate::StorageCluster::from_static_local_map(Arc::new(current_map)).unwrap();
    let committed =
        write_committed_direct_segment(&current_cluster, b"cross epoch historical unix read");
    let bucket = crate::tests::bucket_name("bucket");
    let key = crate::tests::object_key("key");
    let snapshot = current_cluster
        .load_object_read_snapshot_if(
            &bucket,
            &key,
            None,
            crate::ObjectReadSnapshotMode::StandardSegments,
            |_| Ok::<_, ()>(()),
        )
        .unwrap()
        .unwrap()
        .snapshot;
    let segment = snapshot.object_segments[0].clone();
    assert!(segment.shard_integrity().is_some());
    let request = crate::SegmentStoredBytesRequest {
        data_pg_id: committed.written.data_pg_id,
        segment_okh: committed.segment_okh,
        segment_vid: committed.generation_id,
        stored_size: committed.encrypted.storage_bytes.len(),
        segment_crc64: committed.encrypted.storage_crc64,
        ec: committed.written.ec,
    };

    let mut next_map = LocalClusterMap::open_frontend_topology_only_with_pg_routes(
        NodeId::new(3),
        node_ids,
        &pg_ids,
        ec_shape,
        next_epoch,
        [LocalPgRoute::from(&new_route)],
    )
    .unwrap();
    next_map.test_install_historical_pg_routes([old_route]);
    next_map
        .install_unix_shard_clients(shard_client_configs)
        .unwrap();
    let next_cluster = crate::StorageCluster::from_static_local_map(Arc::new(next_map)).unwrap();

    let mut current_route_read = Vec::new();
    let current_route_error = next_cluster
        .read_segment_payload_stored_bytes_into(request, &mut current_route_read)
        .unwrap_err();
    assert!(
        matches!(
            current_route_error,
            StoreError::NotFound | StoreError::StorageRpc { .. }
        ),
        "current next-epoch route should fail before reading old placed bytes: {current_route_error:?}"
    );

    let mut historical_read = Vec::new();
    next_cluster
        .read_object_payload_segment_stored_bytes_into(&segment, &mut historical_read)
        .unwrap();
    assert_eq!(historical_read, committed.encrypted.storage_bytes);

    for written in &committed.written.written_shards {
        let location = committed
            .locations
            .iter()
            .copied()
            .find(|location| location.shard_index() == written.key.shard_index())
            .unwrap();
        let config = server_configs
            .iter()
            .find(|config| config.node_id == location.node_id())
            .unwrap();
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &config.data_dir,
            &config.pg_ids,
            config.default_ec_shape,
        )
        .unwrap();
        assert_eq!(
            remote
                .read_shard_file(committed.written.data_pg_id, &written.key)
                .unwrap()
                .len() as u64,
            written.ack.stored_size
        );
    }
}

#[test]
fn remote_shard_files_without_ack_rows_are_not_publishable() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let ec_shape = EcShape { k: 2, m: 1 };
    let frontend_dir = tmp.path().join("frontend");
    let mut map = LocalClusterMap::open(&frontend_dir, &node_ids, &[0], ec_shape).unwrap();
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    let generation_id = crate::GenerationId::new(1).unwrap();
    let segment_okh = [0x91; 16];
    let data_pg = map.object_generation_segment_data_pg(&bucket, &key, generation_id, 0);
    let placement_key =
        super::super::super::segment_payload_placement_key(&segment_okh, generation_id);
    let locations = map
        .place_payload_shards(ClusterEpoch::INITIAL, data_pg, ec_shape, &placement_key)
        .unwrap();
    let mut expected_connections_by_node = BTreeMap::<NodeId, usize>::new();
    for location in &locations {
        *expected_connections_by_node
            .entry(location.node_id())
            .or_default() += 1;
    }
    *expected_connections_by_node
        .entry(NodeId::new(0))
        .or_default() += 1;

    let mut server_configs = Vec::new();
    let mut shard_client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp
            .path()
            .join("sockets")
            .join(format!("node-{}.sock", node_id.as_u32()));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: ClusterEpoch::INITIAL,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("remote-node-missing-ack-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: vec![0],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: 0,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            }],

            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        shard_client_configs.push(LocalUnixShardNodeClientConfig::new(node_id, socket_path));
    }
    let mut server_threads = Vec::new();
    for config in server_configs.iter().cloned() {
        let expected_connections = *expected_connections_by_node
            .get(&config.node_id)
            .unwrap_or(&0);
        let server = StorageNodeServer::bind(config).unwrap();
        server_threads.push(thread::spawn(move || {
            for _ in 0..expected_connections {
                server.accept_one().unwrap();
            }
        }));
    }
    map.install_unix_shard_clients(shard_client_configs)
        .unwrap();
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let payload = b"remote shard file without ack row";
    let direct_written = cluster
        .write_direct_put_segment_payload_shards(
            &bucket,
            &key,
            generation_id,
            0,
            &segment_okh,
            payload,
        )
        .unwrap();
    let shard_batch: Vec<(&ShardKey, WriteAck)> = direct_written
        .written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect();

    crate::StorageCluster::build_payload_shard_integrity_witness(
        direct_written.data_pg_id,
        direct_written.ec,
        &segment_okh,
        generation_id,
        payload.len() as u64,
        checksum::crc64::checksum(payload),
        &shard_batch,
    )
    .unwrap();
    let err = cluster
        .validate_registered_payload_shard_acks(
            direct_written.data_pg_id,
            direct_written.ec,
            &segment_okh,
            generation_id,
            &shard_batch,
        )
        .unwrap_err();
    assert!(
        matches!(err, crate::ObjectPgActionError::Store(StoreError::NotFound)),
        "missing remote ack row should fail publish validation, got {err:?}"
    );

    for thread in server_threads {
        thread.join().unwrap();
    }
    for written in &direct_written.written_shards {
        let location = locations
            .iter()
            .copied()
            .find(|location| location.shard_index() == written.key.shard_index())
            .unwrap();
        let remote_config = server_configs
            .iter()
            .find(|config| config.node_id == location.node_id())
            .unwrap();
        let remote = SharedStorageNode::open_with_default_ec_shape(
            &remote_config.data_dir,
            &remote_config.pg_ids,
            remote_config.default_ec_shape,
        )
        .unwrap();
        assert_eq!(
            remote
                .read_shard_file(direct_written.data_pg_id, &written.key)
                .unwrap()
                .len() as u64,
            written.ack.stored_size
        );
    }
    let remote_primary = SharedStorageNode::open_with_default_ec_shape(
        &server_configs[0].data_dir,
        &server_configs[0].pg_ids,
        server_configs[0].default_ec_shape,
    )
    .unwrap();
    let remote_pg = remote_primary.get_pg(direct_written.data_pg_id).unwrap();
    for written in &direct_written.written_shards {
        assert!(matches!(
            remote_pg.validate_written_shard_ack(&written.key, written.ack),
            Err(StoreError::NotFound)
        ));
    }
}

#[test]
fn remote_shard_ack_rows_on_wrong_node_are_not_publishable() {
    let (_unix_client_test_guard, tmp) = unix_client_tempdir();
    let node_ids = [NodeId::new(0), NodeId::new(1), NodeId::new(2)];
    let wrong_ack_node = NodeId::new(1);
    let ec_shape = EcShape { k: 2, m: 1 };
    let frontend_dir = tmp.path().join("frontend");
    let mut map = LocalClusterMap::open(&frontend_dir, &node_ids, &[0], ec_shape).unwrap();
    set_route_primary(&mut map, 0, NodeId::new(0));
    let bucket = crate::BucketName::try_from("bucket".to_string()).unwrap();
    let key = crate::ObjectKey::try_from("key".to_string()).unwrap();
    let generation_id = crate::GenerationId::new(1).unwrap();
    let segment_okh = [0x92; 16];
    let data_pg = map.object_generation_segment_data_pg(&bucket, &key, generation_id, 0);
    let placement_key =
        super::super::super::segment_payload_placement_key(&segment_okh, generation_id);
    let locations = map
        .place_payload_shards(ClusterEpoch::INITIAL, data_pg, ec_shape, &placement_key)
        .unwrap();
    let mut expected_connections_by_node = BTreeMap::<NodeId, usize>::new();
    for location in &locations {
        *expected_connections_by_node
            .entry(location.node_id())
            .or_default() += 1;
    }
    *expected_connections_by_node
        .entry(NodeId::new(0))
        .or_default() += 1;

    let mut server_configs = Vec::new();
    let mut shard_client_configs = Vec::new();
    for node_id in node_ids {
        let socket_path = tmp
            .path()
            .join("sockets")
            .join(format!("wrong-ack-node-{}.sock", node_id.as_u32()));
        private_socket_dir(socket_path.parent().unwrap());
        server_configs.push(StorageNodeProcessConfig {
            node_id,
            cluster_epoch: ClusterEpoch::INITIAL,
            route_map_validity: RouteMapValidity::Forever,
            data_dir: tmp
                .path()
                .join(format!("remote-node-wrong-ack-{}", node_id.as_u32())),
            default_ec_shape: ec_shape,
            pg_ids: vec![0],
            socket_path: socket_path.clone(),
            pg_routes: vec![StorageNodePgRoute {
                pg_id: 0,
                cluster_epoch: ClusterEpoch::INITIAL,
                state: PgState::Active,
                primary_node_id: NodeId::new(0),
                metadata_transfer_destination_epoch: None,
                metadata_read_route: None,
                acting_set: node_ids.to_vec(),
            }],

            pending_metadata_command_recoveries: Vec::new(),
            historical_pg_routes: Vec::new(),
        });
        shard_client_configs.push(LocalUnixShardNodeClientConfig::new(node_id, socket_path));
    }
    let mut server_threads = Vec::new();
    for config in server_configs.iter().cloned() {
        let expected_connections = *expected_connections_by_node
            .get(&config.node_id)
            .unwrap_or(&0);
        let server = StorageNodeServer::bind(config).unwrap();
        server_threads.push(thread::spawn(move || {
            for _ in 0..expected_connections {
                server.accept_one().unwrap();
            }
        }));
    }
    map.install_unix_shard_clients(shard_client_configs)
        .unwrap();
    let map = Arc::new(map);
    let cluster = crate::StorageCluster::from_static_local_map(Arc::clone(&map)).unwrap();
    let payload = b"remote shard ack row on wrong node";
    let direct_written = cluster
        .write_direct_put_segment_payload_shards(
            &bucket,
            &key,
            generation_id,
            0,
            &segment_okh,
            payload,
        )
        .unwrap();
    let shard_batch: Vec<(&ShardKey, WriteAck)> = direct_written
        .written_shards
        .iter()
        .map(|written| (&written.key, written.ack))
        .collect();
    let wrong_config = server_configs
        .iter()
        .find(|config| config.node_id == wrong_ack_node)
        .unwrap();
    {
        let wrong_node = SharedStorageNode::open_with_default_ec_shape(
            &wrong_config.data_dir,
            &wrong_config.pg_ids,
            wrong_config.default_ec_shape,
        )
        .unwrap();
        let wrong_pg = wrong_node.get_pg(direct_written.data_pg_id).unwrap();
        wrong_pg
            .register_written_shards_batch_exact(&shard_batch)
            .unwrap();
    }

    crate::StorageCluster::build_payload_shard_integrity_witness(
        direct_written.data_pg_id,
        direct_written.ec,
        &segment_okh,
        generation_id,
        payload.len() as u64,
        checksum::crc64::checksum(payload),
        &shard_batch,
    )
    .unwrap();
    let err = cluster
        .validate_registered_payload_shard_acks(
            direct_written.data_pg_id,
            direct_written.ec,
            &segment_okh,
            generation_id,
            &shard_batch,
        )
        .unwrap_err();
    assert!(
        matches!(err, crate::ObjectPgActionError::Store(StoreError::NotFound)),
        "wrong-node remote ack rows should fail publish validation, got {err:?}"
    );

    for thread in server_threads {
        thread.join().unwrap();
    }
    let wrong_node = SharedStorageNode::open_with_default_ec_shape(
        &wrong_config.data_dir,
        &wrong_config.pg_ids,
        wrong_config.default_ec_shape,
    )
    .unwrap();
    let wrong_pg = wrong_node.get_pg(direct_written.data_pg_id).unwrap();
    for written in &direct_written.written_shards {
        wrong_pg
            .validate_written_shard_ack(&written.key, written.ack)
            .unwrap();
    }
    let primary_config = server_configs
        .iter()
        .find(|config| config.node_id == NodeId::new(0))
        .unwrap();
    let primary = SharedStorageNode::open_with_default_ec_shape(
        &primary_config.data_dir,
        &primary_config.pg_ids,
        primary_config.default_ec_shape,
    )
    .unwrap();
    let primary_pg = primary.get_pg(direct_written.data_pg_id).unwrap();
    for written in &direct_written.written_shards {
        assert!(matches!(
            primary_pg.validate_written_shard_ack(&written.key, written.ack),
            Err(StoreError::NotFound)
        ));
    }
}

fn unix_recovery_fixture(
    root: &std::path::Path,
) -> (
    LocalClusterMap,
    CommittedDirectSegment,
    crate::SegmentStoredBytesRequest,
) {
    let nodes = [0, 1, 2, 3, 4, 5].map(NodeId::new);
    let map = Arc::new(
        LocalClusterMap::open(root, &nodes, &[0], SharedStorageNode::DEFAULT_EC_SHAPE).unwrap(),
    );
    let cluster = StorageCluster::from_static_local_map(map.clone()).unwrap();
    let segment = write_committed_direct_segment(&cluster, b"surviving shard reconstruction");
    let request = crate::SegmentStoredBytesRequest {
        data_pg_id: segment.written.data_pg_id,
        segment_okh: segment.segment_okh,
        segment_vid: segment.generation_id,
        stored_size: segment.encrypted.storage_bytes.len(),
        segment_crc64: segment.encrypted.storage_crc64,
        ec: segment.written.ec,
    };
    drop(cluster);
    (Arc::try_unwrap(map).ok().unwrap(), segment, request)
}

#[test]
fn retained_read_handle_delayed_response_cannot_invalidate_reconstruction() {
    use crate::storage_rpc::*;
    use std::io::Read;
    let (_serial, tmp) = unix_client_tempdir();
    let (mut map, segment, request) = unix_recovery_fixture(tmp.path());
    let socket = tmp.path().join("sockets/slow.sock");
    private_socket_dir(socket.parent().unwrap());
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let location = segment.locations[1];
    let node = location.node_id();
    map.nodes.get_mut(&node).unwrap().retained_shard_client = Arc::new(UnixStorageNodeClient::new(
        node,
        ClusterEpoch::INITIAL,
        socket,
    ));
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();
    let route = cluster
        .reconstructed_pg_route_at_epoch(PgId::new(0), ClusterEpoch::INITIAL)
        .unwrap();
    let peer = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        let acquire = read_storage_rpc_frame_from(&mut stream).unwrap();
        assert_eq!(
            acquire.kind,
            StorageRpcMessageKind::RetainedReadHandlesAcquire
        );
        let payload = encode_read_handle_acquire_response(&StorageRpcReadHandleAcquireResponse {
            locations: vec![location.into()],
        })
        .unwrap();
        write_storage_rpc_frame_to(
            &mut stream,
            &StorageRpcFrame {
                request_id: acquire.request_id,
                kind: acquire.kind,
                payload: encode_storage_rpc_success_response(&payload),
            },
        )
        .unwrap();
        let read = read_storage_rpc_frame_from(&mut stream).unwrap();
        assert_eq!(read.kind, StorageRpcMessageKind::ShardHistoricalRead);
        // Withhold the reply until the client times out. A release on this
        // stream would consume the late read reply as its own response.
        let received = stream.read(&mut [0; 1]).unwrap();
        let _ = write_storage_rpc_frame_to(
            &mut stream,
            &StorageRpcFrame {
                request_id: read.request_id,
                kind: read.kind,
                payload: encode_storage_rpc_success_response(
                    &encode_historical_shard_read_response(b"late").unwrap(),
                ),
            },
        );
        assert_eq!(received, 0, "expected disconnect without a release frame");
    });
    // Excluding the first owner forces fallback, leaving exactly k healthy shards.
    let leased = segment.locations[1..]
        .iter()
        .map(|loc| loc.node_id())
        .collect();
    let mut dst = Vec::new();
    let mut targets = Vec::new();
    assert!(cluster
        .try_read_placed_segment_stored_bytes_for_pg_route_snapshot_into(
            &route,
            request,
            None,
            &mut dst,
            Some(&leased),
            Some(&mut targets)
        )
        .unwrap());
    peer.join().unwrap();
    assert_eq!(dst, segment.encrypted.storage_bytes);
    assert!(targets.is_empty());
}

fn reject_read_handle_during_delete(
    listener: std::os::unix::net::UnixListener,
    expected: crate::storage_rpc::StorageRpcMessageKind,
) -> std::thread::JoinHandle<()> {
    use crate::storage_rpc::*;
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let acquire = read_storage_rpc_frame_from(&mut stream).unwrap();
        assert_eq!(acquire.kind, expected);
        let payload = encode_storage_rpc_error_response(&StorageRpcErrorResponse {
            code: StorageRpcErrorCode::ShardDeleteInProgress,
            message: "shard deletion in progress".to_string(),
        })
        .unwrap();
        write_storage_rpc_frame_to(
            &mut stream,
            &StorageRpcFrame {
                request_id: acquire.request_id,
                kind: acquire.kind,
                payload,
            },
        )
        .unwrap();
    })
}

#[test]
fn unused_parity_read_handle_deletion_conflict_does_not_queue_repair() {
    use crate::storage_rpc::*;
    let (_serial, tmp) = unix_client_tempdir();
    let (mut map, segment, request) = unix_recovery_fixture(tmp.path());
    let socket = tmp.path().join("sockets/deleting.sock");
    private_socket_dir(socket.parent().unwrap());
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let node = segment.locations.last().unwrap().node_id();
    map.replace_shard_read_handle_client_for_tests(
        node,
        Arc::new(UnixStorageNodeClient::new(
            node,
            ClusterEpoch::INITIAL,
            socket,
        )),
    );
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();
    let peer =
        reject_read_handle_during_delete(listener, StorageRpcMessageKind::ReadHandlesAcquire);
    let direct = AtomicBool::new(true);
    let _guard =
        cluster.test_install_before_placed_payload_shard_read_hook(Arc::new(move |location, _| {
            if direct.swap(false, Ordering::SeqCst) {
                return Err(StoreError::StorageRpc {
                    node_id: location.node_id().as_u32(),
                    operation: "shard read",
                    failure: StorageRpcErrorCode::TransportClosed,
                    detail: crate::StorageNodeFailureDetail::new("direct read interrupted"),
                });
            }
            Ok(())
        }));
    let mut dst = Vec::new();
    cluster
        .read_segment_payload_stored_bytes_into(request, &mut dst)
        .unwrap();
    peer.join().unwrap();
    assert_eq!(dst, segment.encrypted.storage_bytes);
    assert!(cluster
        .try_take_placed_segment_shard_repair_work()
        .is_none());
    assert!(cluster
        .list_placed_segment_shard_repairs(segment.written.data_pg_id)
        .unwrap()
        .is_empty());
}

fn assert_read_conflict_is_retryable(error: StoreError) {
    let mut summary = crate::cluster::PlacedSegmentShardBackfillCandidateEnqueueSummary::default();
    crate::cluster::note_shard_backfill_candidate_error(&mut summary, &error);
    assert_eq!((summary.deferred, summary.failed), (1, 0));
    assert_eq!(
        error.operation_failure_class(),
        crate::StoreOperationFailureClass::ResourceExhausted
    );
    let failure = crate::ObjectReadFailure::from_store(error);
    assert_eq!(
        failure.kind(),
        crate::ObjectReadFailureKind::ResourceExhausted
    );
    assert_eq!(
        failure.diagnostic_cause_label(),
        crate::ObjectReadFailure::from_store(StoreError::ShardMutationInProgress)
            .diagnostic_cause_label()
    );
}

#[test]
fn active_read_handle_deletion_conflict_below_k_is_retryable() {
    let (_serial, tmp) = unix_client_tempdir();
    let (mut map, segment, request) = unix_recovery_fixture(tmp.path());
    let socket = tmp.path().join("sockets/deleting.sock");
    private_socket_dir(socket.parent().unwrap());
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let node = segment.locations.last().unwrap().node_id();
    map.replace_shard_read_handle_client_for_tests(
        node,
        Arc::new(UnixStorageNodeClient::new(
            node,
            ClusterEpoch::INITIAL,
            socket,
        )),
    );
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();
    // Missing data forces fallback. The last parity owner is now essential.
    for index in 0..request.ec.m {
        let path = cluster
            .test_payload_shard_file_path(
                request.data_pg_id,
                request.ec,
                &request.segment_okh,
                request.segment_vid,
                index,
            )
            .unwrap();
        std::fs::remove_file(path).unwrap();
    }
    let peer = reject_read_handle_during_delete(
        listener,
        crate::storage_rpc::StorageRpcMessageKind::ReadHandlesAcquire,
    );
    let error = cluster
        .read_segment_payload_stored_bytes_into(request, &mut Vec::new())
        .unwrap_err();
    peer.join().unwrap();
    assert_read_conflict_is_retryable(error);
}

#[test]
fn retained_read_handle_deletion_conflict_below_k_is_retryable() {
    let (_serial, tmp) = unix_client_tempdir();
    let (mut map, segment, request) = unix_recovery_fixture(tmp.path());
    let socket = tmp.path().join("sockets/deleting.sock");
    private_socket_dir(socket.parent().unwrap());
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    // Leave exactly k eligible owners, excluding the first direct shard.
    let leased = segment.locations[1..=usize::from(request.ec.k)]
        .iter()
        .map(|loc| loc.node_id())
        .collect();
    let node = segment.locations[1].node_id();
    map.nodes.get_mut(&node).unwrap().retained_shard_client = Arc::new(UnixStorageNodeClient::new(
        node,
        ClusterEpoch::INITIAL,
        socket,
    ));
    let cluster = StorageCluster::from_static_local_map(Arc::new(map)).unwrap();
    let route = cluster
        .reconstructed_pg_route_at_epoch(PgId::new(0), ClusterEpoch::INITIAL)
        .unwrap();
    let peer = reject_read_handle_during_delete(
        listener,
        crate::storage_rpc::StorageRpcMessageKind::RetainedReadHandlesAcquire,
    );
    let mut targets = Vec::new();
    let error = cluster
        .try_read_placed_segment_stored_bytes_for_pg_route_snapshot_into(
            &route,
            request,
            None,
            &mut Vec::new(),
            Some(&leased),
            Some(&mut targets),
        )
        .unwrap_err();
    peer.join().unwrap();
    assert!(targets.is_empty());
    assert_read_conflict_is_retryable(error);
}
