// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use super::retained_read::{long_lived_route_map_validity, TestUnixStorageNodeRuntime};
use crate::control_plane::PgRouteSnapshot;
use crate::metadata_command::{MetadataCommandEnvelope, MetadataCommandPayload};
use crate::{
    ClusterEpoch, EcShape, LocalClusterMap, LocalNodeStoreConfig, LocalPgRoute, NodeId, PgId,
    PgState, StorageCluster, StorageClusterRouteHandle, StorageClusterRuntimeMapHandle,
};

// Scope each one-shot fault to a single test primary, including when tests
// run in the same process. Record the envelope only after a real insertion.
static LOST_PUT_REPLIES: LazyLock<Mutex<HashMap<PathBuf, Option<MetadataCommandEnvelope>>>> =
    LazyLock::new(Mutex::default);

pub(crate) fn lose_put_install_reply(path: &Path, command: &MetadataCommandEnvelope) -> bool {
    if !matches!(
        command.payload(),
        MetadataCommandPayload::CommitDirectPutObject(_)
    ) {
        return false;
    }
    let mut faults = LOST_PUT_REPLIES.lock().unwrap();
    let Some(slot @ None) = faults.get_mut(path) else {
        return false;
    };
    *slot = Some(command.clone());
    true
}

/// A real storage-node client and a separate metadata lock holder on the same
/// route. Keep node and placement identities out of HTTP tests.
pub struct TestUnixPutCluster {
    cluster: Arc<StorageCluster>,
    lock_client: crate::node_client::UnixStorageNodeClient,
    runtime: TestUnixStorageNodeRuntime,
}

impl TestUnixPutCluster {
    #[must_use]
    pub fn new(root: &Path) -> Self {
        let primary = NodeId::new(0);
        let nodes = vec![primary, NodeId::new(1), NodeId::new(2)];
        let configs = nodes
            .iter()
            .map(|node| {
                LocalNodeStoreConfig::new(*node, root.join(format!("node-{}", node.as_u32())))
            })
            .collect::<Vec<_>>();
        let epoch = ClusterEpoch::INITIAL;
        let routes = [PgRouteSnapshot::reconstructed(
            epoch,
            PgId::new(0),
            primary,
            nodes,
            PgState::Active,
        )];
        let shape = EcShape { k: 2, m: 1 };
        let validity = long_lived_route_map_validity();
        let dir = root.join("s");
        let runtime = TestUnixStorageNodeRuntime::start(
            &dir,
            &configs,
            &[0],
            shape,
            epoch,
            &routes,
            validity,
        )
        .unwrap();
        let mut map = LocalClusterMap::open_frontend_with_configs_and_pg_routes(
            primary,
            configs,
            &[0],
            shape,
            epoch,
            routes.iter().map(LocalPgRoute::from),
        )
        .unwrap();
        map.install_unix_storage_node_clients(runtime.client_configs.clone())
            .unwrap();
        map.test_set_route_map_validity(validity);
        Self {
            cluster: StorageCluster::test_from_local_map_with_epoch(Arc::new(map), epoch).unwrap(),
            lock_client: crate::node_client::UnixStorageNodeClient::new(
                primary,
                epoch,
                dir.join("node-0.sock"),
            ),
            runtime,
        }
    }

    #[must_use]
    pub fn route_handle(&self) -> StorageClusterRouteHandle {
        StorageClusterRuntimeMapHandle::new(Arc::clone(&self.cluster))
            .unwrap()
            .route_handle()
    }

    #[must_use]
    pub fn stream_upload_session_count(&self) -> usize {
        self.runtime.servers[0]
            .test_storage_node()
            .test_list_all_stream_uploads()
            .unwrap()
            .len()
    }

    pub fn lose_next_put_install_reply(&self) {
        let path = self.runtime.client_configs[0].socket_path().unwrap();
        let previous = LOST_PUT_REPLIES
            .lock()
            .unwrap()
            .insert(path.to_owned(), None);
        assert!(previous.is_none());
    }

    #[must_use]
    pub fn put_install_reply_lost(&self) -> bool {
        let path = self.runtime.client_configs[0].socket_path().unwrap();
        LOST_PUT_REPLIES
            .lock()
            .unwrap()
            .get(path)
            .is_some_and(Option::is_some)
    }

    pub fn assert_put_install_reply_lost(&self, still_pending: bool) {
        let path = self.runtime.client_configs[0].socket_path().unwrap();
        let command = LOST_PUT_REPLIES
            .lock()
            .unwrap()
            .get(path)
            .and_then(Option::as_ref)
            .cloned()
            .expect("expected a successful PUT pending install with a lost reply");
        let pending = self
            .lock_client
            .pending_metadata_command_envelope_at_epoch(
                command.id().pg_id(),
                command.id().cluster_epoch(),
            )
            .unwrap();
        assert_eq!(pending, still_pending.then_some(command));
    }

    pub fn hold_metadata_lock(&self) -> impl Drop {
        self.lock_client
            .open_metadata_command_critical_section(PgId::new(0))
            .unwrap()
    }
}

impl Drop for TestUnixPutCluster {
    fn drop(&mut self) {
        LOST_PUT_REPLIES
            .lock()
            .unwrap()
            .remove(self.runtime.client_configs[0].socket_path().unwrap());
    }
}
