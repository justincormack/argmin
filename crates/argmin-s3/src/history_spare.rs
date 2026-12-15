// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::path::Path;

use super::{config, static_cluster_state, ServerConfig};

// Environment-shaped UAT normally has no placement certificate, so the
// production unavailable-PG worker is absent. Give this one disposable
// Raft fixture four logical host domains using the static placement builder.
pub(super) fn configure(mut config: ServerConfig) -> Result<ServerConfig, String> {
    let nodes = &config.storage_node_sockets;
    let voters = &config.control_plane_raft_peer_sockets;
    if config.static_cluster_identity.is_some()
        || !config.control_plane_raft_enabled
        || config.storage_pg_ids.len() != 8
        || !nodes.iter().map(|n| n.node_id).eq(0..4)
        || !voters.iter().map(|n| n.node_id).eq(101..104)
        || (config.ec_k, config.ec_m) != (2, 1)
    {
        return Err("expected local 2+1 UAT with four storage nodes and three voters".into());
    }
    let domains = (0..4).map(|id| format!("uat-{id}")).collect::<Vec<_>>();
    let placement_nodes = nodes
        .iter()
        .zip(&domains)
        .map(|(n, domain)| storage::StaticStoragePlacementNode::new(n.node_id, domain, domain))
        .collect::<Vec<_>>();
    let pg_count = u32::try_from(config.storage_pg_ids.len()).map_err(|e| e.to_string())?;
    let placement = storage::derive_static_initial_pg_placement(
        pg_count,
        storage::StaticStoragePlacementParameters::new(
            2,
            1,
            storage::StaticStorageFailureDomain::Host,
            1,
        ),
        &domains,
        &domains,
        &placement_nodes,
    )
    .map_err(|e| e.to_string())?;
    let identity = format!("history-spare-v1:{pg_count}:{nodes:?}:{voters:?}");
    let topology_digest = auth::canonical::sha256_hex(identity.as_bytes());
    let endpoints = nodes
        .iter()
        .map(|n| storage::StaticStorageNodeEndpoint::new(n.node_id, &n.socket_path))
        .collect::<Vec<_>>();
    config.static_initial_cluster_map = Some(
        storage::derive_static_initial_control_plane_topology(
            1,
            &topology_digest,
            &[101, 102, 103],
            &endpoints,
            placement,
        )
        .map_err(|e| e.to_string())?,
    );
    let id = config
        .control_plane_raft_node_id
        .ok_or("expected Raft node ID")?;
    let state = config
        .control_plane_state_path
        .as_deref()
        .ok_or("expected fresh Raft state path")?;
    let identity = config::ConfiguredStaticClusterIdentity {
        cluster_id: "history-spare".into(),
        topology_generation: 1,
        topology_digest,
        process_id: format!("control-{id}"),
        process_identity_digest: auth::canonical::sha256_hex(format!("{id}:{state}").as_bytes()),
    };
    static_cluster_state::initialize_static_control_plane_identity(
        &identity,
        id,
        Path::new(state),
    )?;
    config.static_cluster_identity = Some(identity);
    Ok(config)
}
