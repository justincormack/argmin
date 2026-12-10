// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Process-local evidence from the same full-map refresh that publishes the
//! route. No new persisted format and no authority from a bare route config.

use super::*;
use crate::control_plane::{AuthorityIncarnation, NodeRouteSnapshot, RuntimeMapFreshnessProof};

pub(super) struct InstalledPeeringSelectionRoute {
    authority: AuthorityIncarnation,
    raft_term: Option<u64>,
    nodes: BTreeMap<NodeId, NodeRouteSnapshot>,
    peering: BTreeMap<u32, (StorageNodePgRoute, PendingMetadataCommandRecovery)>,
    #[cfg(test)]
    finalizer_release: BTreeMap<u32, (StorageNodePgRoute, PendingMetadataCommandRecovery)>,
    #[cfg(test)]
    historical_primaries: BTreeMap<(ClusterEpoch, PgId), NodeId>,
}

/// Shared route/report coherence, not local membership or effect authority.
pub(super) fn peering_restart_route_matches(
    source: &StorageNodePgRoute,
    current: &StorageNodePgRoute,
    report: PendingMetadataCommandRecovery,
) -> bool {
    let primary = report.reporting_node_id();
    source.pg_id == current.pg_id
        && source.cluster_epoch == report.pending().cluster_epoch()
        && source.cluster_epoch < current.cluster_epoch
        && source.state == PgState::Active
        && source.primary_node_id == primary
        && source.acting_set.contains(&primary)
        && current.state == PgState::Peering
        && current.primary_node_id == primary
        && current.metadata_transfer_destination_epoch.is_none()
        && source.acting_set.len() == current.acting_set.len()
        && source
            .acting_set
            .iter()
            .all(|member| current.acting_set.contains(member))
}

impl InstalledPeeringSelectionRoute {
    pub(super) fn raft_term(&self) -> Option<u64> {
        self.raft_term
    }

    pub(super) fn process_incarnation(&self, node: NodeId) -> Option<u64> {
        self.nodes
            .get(&node)
            .map(NodeRouteSnapshot::node_incarnation)
    }

    #[cfg(test)]
    pub(super) fn endpoint(&self, node: NodeId) -> Option<&str> {
        self.nodes.get(&node).map(NodeRouteSnapshot::endpoint)
    }

    #[cfg(test)]
    pub(super) fn historical_primary(&self, epoch: ClusterEpoch, pg: PgId) -> Option<NodeId> {
        self.historical_primaries.get(&(epoch, pg)).copied()
    }

    pub(super) fn capture(
        config: &StorageNodeProcessConfig,
        process_incarnation: Option<u64>,
        map: Option<&ClusterRuntimeMapSnapshot>,
    ) -> Option<Self> {
        let incarnation = process_incarnation?;
        let map = map?;
        let freshness = map.freshness_proof();
        if matches!(freshness, RuntimeMapFreshnessProof::Reconstructed { .. })
            || map.cluster_epoch() != config.cluster_epoch
            || map.validity() != config.route_map_validity
            || config.route_map_valid_until_ms().is_none()
            || config.pending_metadata_command_recoveries.is_empty()
            || !map.nodes().iter().any(|node| {
                node.node_id() == config.node_id
                    && node.node_incarnation() == incarnation
                    && Some(node.endpoint()) == config.socket_path.to_str()
            })
        {
            return None;
        }
        // Refuse a split publication if the config's route/report disagree.
        let peering: BTreeMap<_, _> = map
            .pg_routes()
            .iter()
            .filter_map(|route| {
                let report = route.pending_metadata_command_recovery()?;
                let current = StorageNodePgRoute::from(route);
                let admitted = config.admits_peering_restart_member(route.pg_id(), report);
                (admitted && config.pg_routes.contains(&current))
                    .then_some((current.pg_id, (current, report)))
            })
            .collect();
        #[cfg(test)]
        let finalizer_release = project_finalizer_release(config, map);
        #[cfg(test)]
        let has_release = !finalizer_release.is_empty();
        #[cfg(not(test))]
        let has_release = false;
        if peering.is_empty() && !has_release {
            return None;
        }
        #[cfg(test)]
        let historical_primaries = {
            let source_epochs: BTreeSet<_> = peering
                .values()
                .chain(finalizer_release.values())
                .map(|(_, report)| report.pending().cluster_epoch())
                .collect();
            map.historical_pg_routes()
                .iter()
                .filter(|route| {
                    route.state() == PgState::Active
                        && source_epochs.contains(&route.cluster_epoch())
                        && route.acting_set().contains(&route.primary_node_id())
                })
                .map(|route| {
                    (
                        (route.cluster_epoch(), route.pg_id()),
                        route.primary_node_id(),
                    )
                })
                .collect()
        };
        Some(Self {
            authority: freshness.authority_incarnation(),
            raft_term: freshness.read_index().map(|id| id.term()),
            nodes: map
                .nodes()
                .iter()
                .cloned()
                .map(|node| (node.node_id(), node))
                .collect(),
            peering,
            #[cfg(test)]
            finalizer_release,
            #[cfg(test)]
            historical_primaries,
        })
    }

    pub(super) fn require_cohort(
        &self,
        configured: &StorageNodePgRoute,
        report: PendingMetadataCommandRecovery,
    ) -> Option<(AuthorityIncarnation, [u8; 32])> {
        let (route, found_report) = self.peering.get(&configured.pg_id)?;
        if route != configured || *found_report != report {
            return None;
        }
        self.cohort_identity(route)
    }

    /// A bucket-only projection is deliberately unavailable to require_cohort
    /// and cannot be used as object admission or as a replica roster.
    #[cfg(test)]
    pub(super) fn require_finalizer_release_cohort(
        &self,
        configured: &StorageNodePgRoute,
        report: PendingMetadataCommandRecovery,
    ) -> Option<(AuthorityIncarnation, [u8; 32])> {
        let (route, found_report) = self.finalizer_release.get(&configured.pg_id)?;
        if route != configured || *found_report != report {
            return None;
        }
        self.cohort_identity(route)
    }

    fn cohort_identity(
        &self,
        route: &StorageNodePgRoute,
    ) -> Option<(AuthorityIncarnation, [u8; 32])> {
        let members = route
            .acting_set
            .iter()
            .map(|member| {
                let node = self.nodes.get(member)?;
                if node.node_incarnation() == 0 || node.endpoint().is_empty() {
                    return None;
                }
                Some((*member, node.node_incarnation(), node.endpoint()))
            })
            .collect::<Option<Vec<_>>>()?;
        Some((
            self.authority,
            crate::control_plane::peering_primary_cohort_sha256(members.into_iter()),
        ))
    }
}

#[cfg(test)]
fn project_finalizer_release(
    config: &StorageNodeProcessConfig,
    map: &ClusterRuntimeMapSnapshot,
) -> BTreeMap<u32, (StorageNodePgRoute, PendingMetadataCommandRecovery)> {
    if map.freshness_proof().read_index().is_none() {
        return BTreeMap::new();
    }
    let historical: BTreeMap<_, _> = map
        .historical_pg_routes()
        .iter()
        .map(|route| ((route.cluster_epoch(), route.pg_id()), route))
        .collect();
    let local_bucket_epochs: BTreeSet<_> = historical
        .values()
        .filter(|route| {
            route.state() == PgState::Active
                && route.primary_node_id() == config.node_id
                && route.acting_set().contains(&config.node_id)
        })
        .map(|route| route.cluster_epoch())
        .collect();
    map.pg_routes()
        .iter()
        .filter_map(|route| {
            let report = route.pending_metadata_command_recovery()?;
            let source_epoch = report.pending().cluster_epoch();
            if !local_bucket_epochs.contains(&source_epoch)
                || !config
                    .pending_metadata_command_recoveries
                    .contains(&(route.pg_id(), report))
            {
                return None;
            }
            let current = StorageNodePgRoute::from(route);
            let source = StorageNodePgRoute::from(*historical.get(&(source_epoch, route.pg_id()))?);
            (config.pg_routes.contains(&current)
                && peering_restart_route_matches(&source, &current, report))
            .then_some((current.pg_id, (current, report)))
        })
        .collect()
}

#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_has_object_peering_projection(
        &self,
        pg: PgId,
        report: PendingMetadataCommandRecovery,
    ) -> bool {
        let current = self.runtime_route_snapshot();
        current
            .config
            .pg_routes
            .iter()
            .find(|entry| entry.pg_id == pg.get())
            .and_then(|route| {
                current
                    .peering_selection_route
                    .as_ref()?
                    .require_cohort(route, report)
            })
            .is_some()
    }
}
