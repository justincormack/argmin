// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Complete pending inspection, not a raw command or a submission constructor.
//! Embedded and Unix clients share the durable owner's request-bound validator.

use super::*;
use crate::control_plane::PeeringAbandonmentRestartProbe;
use crate::node_runtime::pg_store::{
    CompleteAbandonedEvidence, CompleteAcceptanceEvidence, CompleteAcceptanceKind,
    CompleteAppliedEvidence, CompletePendingEvidence, CompletePendingInspectionError,
    CompletePendingRequest,
};
use crate::storage_rpc::complete_peering_abandonment_restart as peering_restart;

/// Prepared authority-side connector directory. Preparing or installing it
/// neither dispatches finalizer operations nor enables their admission.
#[derive(Clone)]
pub struct PeeringFinalizerConnectors(
    Arc<std::collections::BTreeMap<NodeId, UnixStorageNodeClient>>,
);

impl std::fmt::Debug for PeeringFinalizerConnectors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeeringFinalizerConnectors")
            .field("connector_count", &self.0.len())
            .finish()
    }
}

impl PeeringFinalizerConnectors {
    pub fn prepare(
        credential: crate::control_plane_auth::ControlPlaneScopedCredential,
        verifier: &crate::StorageRpcServerAuthConfig,
        epoch: ClusterEpoch,
        endpoints: Vec<(u32, crate::storage_rpc_transport::StorageRpcClientEndpoint)>,
        topology: crate::PgTopology,
    ) -> Result<Self, crate::control_plane::ControlPlaneError> {
        let capability = crate::storage_rpc_auth::PeeringFinalizerReleaseCapability::from_verifier(
            credential, verifier,
        )?;
        let auth = Arc::new(StorageRpcClientAuthConfig::PeeringFinalizerRelease(
            capability,
        ));
        let topology = Arc::new(topology);
        Self::from_clients(endpoints.into_iter().map(|(node, endpoint)| {
            UnixStorageNodeClient::with_endpoint_rpc_admission_settings_and_auth(
                NodeId::new(node),
                epoch,
                endpoint,
                LocalUnixStorageNodeClientAdmissionSettings::DEFAULT,
                Some(Arc::clone(&auth)),
            )
            .with_pg_topology(Arc::clone(&topology))
        }))
    }

    pub(crate) fn from_clients(
        clients: impl IntoIterator<Item = UnixStorageNodeClient>,
    ) -> Result<Self, crate::control_plane::ControlPlaneError> {
        use crate::control_plane::ControlPlaneError;
        let mut directory = std::collections::BTreeMap::new();
        for client in clients {
            if client.pg_topology.is_none()
                || !matches!(
                    client.rpc_auth.as_deref(),
                    Some(StorageRpcClientAuthConfig::PeeringFinalizerRelease(_))
                )
            {
                return Err(ControlPlaneError::rpc_protocol(
                    "provisioning requires a dedicated Peering finalizer connector with topology",
                ));
            }
            if directory.insert(client.node_id, client).is_some() {
                return Err(ControlPlaneError::rpc_protocol(
                    "duplicate node in Peering finalizer connector directory",
                ));
            }
        }
        if directory.is_empty() {
            return Err(ControlPlaneError::rpc_protocol(
                "empty Peering finalizer connector directory",
            ));
        }
        Ok(Self(Arc::new(directory)))
    }

    #[cfg(test)]
    pub(crate) fn bind_selected_route(
        &self,
        node: NodeId,
        epoch: ClusterEpoch,
        endpoint: &str,
    ) -> Result<UnixStorageNodeClient, StoreError> {
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "bind configured Peering finalizer endpoint",
        };
        let client = self.0.get(&node).ok_or_else(mismatch)?;
        if client.endpoint.advertised_endpoint() != endpoint {
            return Err(mismatch());
        }
        // Rebind the local route subject, not the address or auth domain.
        // Keep per-node admission and request correlation shared across
        // epochs, with no cache of retired epoch clients.
        Ok(UnixStorageNodeClient {
            instance: Arc::new(UnixStorageNodeClientInstance),
            node_id: client.node_id,
            cluster_epoch: epoch,
            endpoint: client.endpoint.clone(),
            pg_topology: client.pg_topology.clone(),
            next_request_id: Arc::clone(&client.next_request_id),
            rpc_admission: Arc::clone(&client.rpc_admission),
            rpc_auth: client.rpc_auth.clone(),
        })
    }
}

#[cfg(test)]
impl UnixStorageNodeClient {
    pub(crate) fn require_peering_finalizer_retirement_connector(
        &self,
        route: crate::storage_rpc::complete_settled_prefix::Request,
        endpoint: &str,
    ) -> Result<(), StoreError> {
        if self.node_id != route.node
            || self.cluster_epoch != route.epoch
            || self.endpoint.advertised_endpoint() != endpoint
            || !matches!(
                self.rpc_auth.as_deref(),
                Some(StorageRpcClientAuthConfig::PeeringFinalizerRelease(_))
            )
            || !self.pg_topology.as_deref().is_some_and(|topology| {
                topology.contains_pg(route.pg)
                    && crate::storage_rpc::complete_settled_prefix::topology_digest(topology)
                        == route.topology
            })
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "bind Peering finalizer retirement connector",
            });
        }
        Ok(())
    }

    pub(crate) fn send_peering_finalizer_retirement(
        &self,
        dispatch: crate::control_plane_raft_host::PreparedPeeringFinalizerRetirementDispatch<'_>,
    ) -> Result<(), StoreError> {
        use crate::storage_rpc::complete_peering_finalizer_retirement::Request;
        const OP: &str = "authenticated Peering finalizer retirement";
        let (payload, deadline, endpoint) = dispatch.into_transport();
        let request = Request::decode(payload)
            .map_err(|error| self.rpc_payload_error(OP, error.to_string()))?;
        let route = request.preparation.applied.restart.route();
        self.require_peering_finalizer_retirement_connector(route, endpoint)?;
        let deadline = deadline.min(route.deadline.local_deadline());
        let require_live = || {
            if crate::clock::current_time_millis() >= route.deadline.portable_wall_valid_until_ms {
                return Err(StoreError::OperationDeadlineExceeded { context: OP });
            }
            crate::node_client::require_metadata_command_operation_deadline(deadline)
        };
        require_live()?;
        let reply = self.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringFinalizerRetire,
            payload.to_vec(),
            deadline,
        )?;
        request
            .require_confirmation(&reply)
            .map_err(|error| self.rpc_payload_error(OP, error.to_string()))?;
        require_live()
    }

    pub(crate) fn prepare_requalified_peering_finalizer_release(
        &self,
        evidence: &crate::storage_rpc::complete_peering_finalizer_preparation::Evidence,
        target: crate::storage_rpc::complete_peering_finalizer_preparation::BucketTarget,
        epoch: ClusterEpoch,
        endpoint: &str,
    ) -> Result<Vec<u8>, StoreError> {
        const OP: &str = "bind qualified Peering finalizer release connector";
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch { operation: OP };
        if self.node_id != target.node
            || self.cluster_epoch != epoch
            || self.endpoint.advertised_endpoint() != endpoint
            || !matches!(
                self.rpc_auth.as_deref(),
                Some(StorageRpcClientAuthConfig::PeeringFinalizerRelease(_))
            )
        {
            return Err(mismatch());
        }
        evidence.require_target(target).map_err(|_| mismatch())?;
        let topology = self.pg_topology.as_deref().ok_or_else(mismatch)?;
        crate::storage_rpc::complete_peering_finalizer_release::Request::encode_evidence(
            evidence, topology,
        )
        .map_err(|error| self.rpc_payload_error(OP, error.to_string()))
    }

    /// The authority owns the request and its original cutoff. Raw codec
    /// bytes alone are not an input to the dedicated transport.
    pub(crate) fn send_peering_finalizer_release(
        &self,
        dispatch: crate::control_plane_raft_host::PreparedPeeringFinalizerReleaseDispatch,
    ) -> Result<(), StoreError> {
        let (payload, deadline) = dispatch.into_transport();
        use crate::storage_rpc::complete_peering_finalizer_release::Request;
        const OP: &str = "authenticated Peering finalizer release";
        let topology = self
            .pg_topology
            .as_deref()
            .ok_or(StoreError::RouteCapabilitySubjectMismatch { operation: OP })?;
        let request = Request::decode(&payload, topology)
            .map_err(|error| self.rpc_payload_error(OP, error.to_string()))?;
        let (prepare, target, _, _) = request.subject();
        if target.node != self.node_id {
            return Err(StoreError::RouteCapabilitySubjectMismatch { operation: OP });
        }
        let cutoff = prepare.applied.restart.route().deadline;
        let deadline = deadline.min(cutoff.local_deadline());
        let reply = self.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringFinalizerRelease,
            payload,
            deadline,
        )?;
        request
            .require_confirmation(&reply, topology)
            .map_err(|error| self.rpc_payload_error(OP, error.to_string()))?;
        crate::node_client::require_metadata_command_operation_deadline(deadline)
    }
}

/// Candidate receipt of a verified, request-bound Peering restart reply.
/// Raw codec observations cannot be supplied to authority qualification.
pub(crate) struct AuthenticatedPeeringAbandonmentRestart<'a> {
    probe: PeeringAbandonmentRestartProbe<'a>,
    observation: peering_restart::Observation,
}

pub(crate) struct AuthenticatedPeeringRetirement<'a> {
    probe: PeeringAbandonmentRestartProbe<'a>,
    observation: crate::storage_rpc::complete_peering_retirement::Observation,
}

pub(crate) struct AuthenticatedPeeringReceiptRemoval(
    crate::control_plane::PeeringReceiptRemovalProbe,
);

/// Configured authority-side receipt reader. Provisioning it does not start
/// recovery or enable candidate inspection RPCs.
#[derive(Clone)]
pub struct PeeringReceiptRemovalReader(
    Arc<std::collections::BTreeMap<NodeId, UnixStorageNodeClient>>,
);

impl std::fmt::Debug for PeeringReceiptRemovalReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeeringReceiptRemovalReader")
            .field("node_count", &self.0.len())
            .finish()
    }
}

impl PeeringReceiptRemovalReader {
    #[cfg(test)]
    pub(crate) fn inspect_reported_retirement<'a>(
        &self,
        probe: PeeringAbandonmentRestartProbe<'a>,
    ) -> Result<AuthenticatedPeeringRetirement<'a>, StoreError> {
        let client = self.0.get(&probe.request().route().node).ok_or(
            StoreError::RouteCapabilitySubjectMismatch {
                operation: "select configured Peering retirement reporter",
            },
        )?;
        client.send_peering_retirement_probe(probe)
    }

    /// Fixture sender only. Authenticated preparation does not authorize release.
    #[cfg(test)]
    pub(crate) fn test_prepare_peering_finalizer(
        &self,
        request: crate::storage_rpc::complete_peering_finalizer_preparation::Request,
        deadline: Instant,
        expected_endpoint: &str,
    ) -> Result<crate::storage_rpc::complete_peering_finalizer_preparation::Evidence, StoreError>
    {
        const OP: &str = "authenticated Peering finalizer preparation";
        let route = request.applied.restart.route();
        let deadline = deadline.min(route.deadline.local_deadline());
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch { operation: OP };
        let client = self.0.get(&route.node).ok_or_else(mismatch)?;
        let topology = client.pg_topology.as_deref().ok_or_else(mismatch)?;
        if client.endpoint.advertised_endpoint() != expected_endpoint
            || !topology.contains_pg(route.pg)
            || crate::storage_rpc::complete_settled_prefix::topology_digest(topology)
                != route.topology
        {
            return Err(mismatch());
        }
        let require_live = || {
            if Instant::now() >= deadline
                || crate::clock::current_time_millis()
                    >= route.deadline.portable_wall_valid_until_ms
            {
                return Err(StoreError::OperationDeadlineExceeded { context: OP });
            }
            Ok(())
        };
        let bytes = request
            .encode()
            .map_err(|error| client.rpc_payload_error(OP, error.to_string()))?;
        require_live()?;
        let reply = client.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringFinalizerPrepare,
            bytes,
            deadline,
        )?;
        let evidence = request
            .decode_response(&reply, topology)
            .map_err(|error| client.rpc_payload_error(OP, error.to_string()))?;
        require_live()?;
        Ok(evidence)
    }

    #[cfg(test)]
    pub(crate) fn test_applied_cohort_handoff(
        &self,
        request: crate::storage_rpc::complete_peering_successor_handoff::Request,
        deadline: Instant,
    ) -> Result<(), StoreError> {
        const OP: &str = "authenticated Peering applied cohort";
        let client = self
            .0
            .get(&request.restart.route().node)
            .ok_or(StoreError::RouteCapabilitySubjectMismatch { operation: OP })?;
        let bytes = request
            .encode()
            .map_err(|err| client.rpc_payload_error(OP, err.to_string()))?;
        let reply = client.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringAppliedCohort,
            bytes,
            deadline,
        )?;
        request
            .require_confirmation(&reply)
            .map_err(|err| client.rpc_payload_error(OP, err.to_string()))
    }

    pub(crate) fn confirm_successor_handoff(
        &self,
        encoded: crate::control_plane_raft_host::EncodedPeeringSuccessorHandoff,
    ) -> Result<(), StoreError> {
        self.confirm_handoff(
            encoded,
            StorageRpcMessageKind::StagingPeeringSuccessorHandoff,
        )
    }

    #[cfg(test)]
    pub(crate) fn confirm_applied_cohort_handoff(
        &self,
        encoded: crate::control_plane_raft_host::EncodedPeeringSuccessorHandoff,
    ) -> Result<(), StoreError> {
        self.confirm_handoff(encoded, StorageRpcMessageKind::StagingPeeringAppliedCohort)
    }

    fn confirm_handoff(
        &self,
        encoded: crate::control_plane_raft_host::EncodedPeeringSuccessorHandoff,
        kind: StorageRpcMessageKind,
    ) -> Result<(), StoreError> {
        use crate::storage_rpc::complete_peering_successor_handoff::Request;
        const OP: &str = "authenticated Peering successor handoff";
        let (bytes, deadline, endpoint) = encoded.into_transport();
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch { operation: OP };
        let request = Request::decode(&bytes).map_err(|_| mismatch())?;
        let route = request.restart.route();
        let client = self.0.get(&route.node).ok_or_else(mismatch)?;
        if client.endpoint.advertised_endpoint() != endpoint
            || !client.pg_topology.as_deref().is_some_and(|topology| {
                topology.contains_pg(route.pg)
                    && crate::storage_rpc::complete_settled_prefix::topology_digest(topology)
                        == route.topology
            })
        {
            return Err(mismatch());
        }
        let require_live = || {
            if Instant::now() >= deadline
                || crate::clock::current_time_millis()
                    >= route.deadline.portable_wall_valid_until_ms
            {
                return Err(StoreError::OperationDeadlineExceeded { context: OP });
            }
            Ok(())
        };
        require_live()?;
        let reply = client.rpc_request_until(kind, bytes, deadline)?;
        request
            .require_confirmation(&reply)
            .map_err(|error| client.rpc_payload_error(OP, error.to_string()))?;
        require_live()
    }

    pub fn prepare(
        credential: crate::control_plane_auth::ControlPlaneScopedCredential,
        verifier: &crate::StorageRpcServerAuthConfig,
        epoch: ClusterEpoch,
        endpoints: Vec<(u32, crate::storage_rpc_transport::StorageRpcClientEndpoint)>,
        topology: crate::PgTopology,
    ) -> Result<Self, crate::control_plane::ControlPlaneError> {
        let capability = crate::storage_rpc_auth::PeeringReceiptReaderCapability::from_verifier(
            credential, verifier,
        )?;
        Self::new(
            capability,
            epoch,
            endpoints
                .into_iter()
                .map(|(node, endpoint)| (NodeId::new(node), endpoint)),
            topology,
        )
    }

    pub(crate) fn new(
        capability: crate::storage_rpc_auth::PeeringReceiptReaderCapability,
        epoch: ClusterEpoch,
        endpoints: impl IntoIterator<
            Item = (
                NodeId,
                crate::storage_rpc_transport::StorageRpcClientEndpoint,
            ),
        >,
        topology: crate::PgTopology,
    ) -> Result<Self, crate::control_plane::ControlPlaneError> {
        let mut clients = std::collections::BTreeMap::new();
        let topology = Arc::new(topology);
        let auth = Arc::new(StorageRpcClientAuthConfig::PeeringReceiptReader(capability));
        for (node_id, endpoint) in endpoints {
            let client = UnixStorageNodeClient::with_endpoint_rpc_admission_settings_and_auth(
                node_id,
                epoch,
                endpoint,
                LocalUnixStorageNodeClientAdmissionSettings::DEFAULT,
                Some(Arc::clone(&auth)),
            )
            .with_pg_topology(Arc::clone(&topology));
            if clients.insert(node_id, client).is_some() {
                return Err(crate::control_plane::ControlPlaneError::rpc_protocol(
                    "duplicate node in Peering receipt reader directory",
                ));
            }
        }
        if clients.is_empty() {
            return Err(crate::control_plane::ControlPlaneError::rpc_protocol(
                "empty Peering receipt reader directory",
            ));
        }
        Ok(Self(Arc::new(clients)))
    }

    pub(crate) fn inspect(
        &self,
        probe: crate::control_plane::PeeringReceiptRemovalProbe,
    ) -> Result<AuthenticatedPeeringReceiptRemoval, StoreError> {
        let reporter = probe.transport().0.route().node;
        self.0
            .get(&reporter)
            .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                operation: "select configured Peering receipt reporter",
            })?
            .send_peering_receipt_removal_probe(probe)
    }

    pub(crate) fn inspect_restart<'a>(
        &self,
        probe: PeeringAbandonmentRestartProbe<'a>,
    ) -> Result<AuthenticatedPeeringAbandonmentRestart<'a>, StoreError> {
        let reporter = probe.request().route().node;
        self.0
            .get(&reporter)
            .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                operation: "select configured Peering restart reporter",
            })?
            .send_peering_abandonment_restart(probe)
    }
}

impl AuthenticatedPeeringReceiptRemoval {
    pub(crate) fn receipt(&self) -> crate::control_plane::PeeringRetirementReceiptQuery {
        self.0.transport().0.query()
    }

    pub(crate) fn completion_log_input(
        &self,
        snapshot: &crate::control_plane::ClusterControlSnapshot,
        accepted_at_ms: u64,
    ) -> Result<
        crate::control_plane::RetirePeeringMarkerAuthorization,
        crate::control_plane::ControlPlaneError,
    > {
        self.0.completion_log_input(snapshot, accepted_at_ms)
    }

    pub(crate) fn prune_sha256(&self) -> Option<[u8; 32]> {
        self.0.transport().0.prune_sha256()
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.0.deadline()
    }

    pub(crate) fn require_live(&self) -> Result<(), crate::control_plane::ControlPlaneError> {
        self.0.require_live()
    }

    pub(crate) fn prune_log_input(
        &self,
        snapshot: &crate::control_plane::ClusterControlSnapshot,
        accepted_at_ms: u64,
    ) -> Result<crate::control_plane::PrunePeeringRetirement, crate::control_plane::ControlPlaneError>
    {
        self.0.prune_log_input(snapshot, accepted_at_ms)
    }

    pub(crate) fn validate(
        &self,
        snapshot: &crate::control_plane::ClusterControlSnapshot,
    ) -> Result<
        crate::control_plane::PeeringRetirementReceiptQuery,
        crate::control_plane::ControlPlaneError,
    > {
        self.0.validate(snapshot)
    }
}

impl<'a> AuthenticatedPeeringRetirement<'a> {
    pub(crate) fn deadline(&self) -> Instant {
        self.probe.deadline()
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        PeeringAbandonmentRestartProbe<'a>,
        crate::storage_rpc::complete_peering_retirement::Observation,
    ) {
        (self.probe, self.observation)
    }
}

impl<'a> AuthenticatedPeeringAbandonmentRestart<'a> {
    pub(crate) fn into_parts(
        self,
    ) -> (
        PeeringAbandonmentRestartProbe<'a>,
        peering_restart::Observation,
    ) {
        (self.probe, self.observation)
    }

    #[cfg(test)]
    pub(crate) fn for_test(
        probe: PeeringAbandonmentRestartProbe<'a>,
        observation: peering_restart::Observation,
    ) -> Self {
        Self { probe, observation }
    }
}

impl LocalStorageNodeClient {
    pub(in crate::node_runtime) fn complete_command_acceptance_until<'a>(
        &self,
        pending: &'a CompletePendingEvidence,
        kind: CompleteAcceptanceKind,
        deadline: Instant,
    ) -> Result<CompleteAcceptanceEvidence<'a>, CompletePendingInspectionError> {
        let probe =
            pending.acceptance_probe(self.node_id, self.storage_node.pg_topology(), kind)?;
        let pg = self
            .storage_node
            .get_pg_until(probe.id().pg_id().get(), deadline)?;
        if Instant::now() >= deadline {
            return Err(
                storage_rpc_deadline_expired("local complete acceptance deadline expired").into(),
            );
        }
        probe.read(&pg)
    }

    pub(in crate::node_runtime) fn complete_abandoned_command_until<'a>(
        &self,
        pending: &'a CompletePendingEvidence,
        deadline: Instant,
    ) -> Result<CompleteAbandonedEvidence<'a>, CompletePendingInspectionError> {
        let probe = pending.abandoned_probe(self.node_id, self.storage_node.pg_topology())?;
        let pg = self
            .storage_node
            .get_pg_until(probe.id().pg_id().get(), deadline)?;
        if Instant::now() >= deadline {
            return Err(storage_rpc_deadline_expired(
                "local complete abandoned inspection deadline expired",
            )
            .into());
        }
        probe.read(&pg)
    }

    pub(in crate::node_runtime) fn complete_applied_command_until<'a>(
        &self,
        pending: &'a CompletePendingEvidence,
        deadline: Instant,
    ) -> Result<CompleteAppliedEvidence<'a>, CompletePendingInspectionError> {
        let probe = pending.applied_probe(self.node_id, self.storage_node.pg_topology())?;
        let pg = self
            .storage_node
            .get_pg_until(probe.id().pg_id().get(), deadline)?;
        if Instant::now() >= deadline {
            return Err(storage_rpc_deadline_expired(
                "local complete applied inspection deadline expired",
            )
            .into());
        }
        probe.read(&pg)
    }

    pub(in crate::node_runtime) fn complete_pending_command_until(
        &self,
        pg_id: PgId,
        epoch: ClusterEpoch,
        deadline: Instant,
    ) -> Result<CompletePendingEvidence, CompletePendingInspectionError> {
        let scope = CompletePendingRequest::new(pg_id, epoch, self.storage_node.pg_topology())?;
        let pg = self.storage_node.get_pg_until(pg_id.get(), deadline)?;
        if Instant::now() >= deadline {
            return Err(storage_rpc_deadline_expired(
                "local complete pending inspection deadline expired",
            )
            .into());
        }
        scope.read(&pg, self.node_id.as_u32())
    }
}

impl UnixStorageNodeClient {
    fn send_peering_receipt_removal_probe(
        &self,
        probe: crate::control_plane::PeeringReceiptRemovalProbe,
    ) -> Result<AuthenticatedPeeringReceiptRemoval, StoreError> {
        const OP: &str = "authenticated Peering receipt removal inspection";
        let (request, endpoint, deadline) = probe.transport();
        let route = request.route();
        // This dedicated reader follows the reporter's current lease, not the
        // route epoch at which its endpoint and credentials were configured.
        // The opaque probe supplies the epoch checked by the receiver.
        if !matches!(
            self.rpc_auth.as_deref(),
            Some(StorageRpcClientAuthConfig::PeeringReceiptReader(_))
        ) || self.endpoint.advertised_endpoint() != endpoint
            || route.node != self.node_id
            || !self.pg_topology.as_deref().is_some_and(|topology| {
                topology.contains_pg(route.pg)
                    && crate::storage_rpc::complete_settled_prefix::topology_digest(topology)
                        == route.topology
            })
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch { operation: OP });
        }
        let require_live = || {
            probe
                .require_live()
                .map_err(|_| StoreError::OperationDeadlineExceeded { context: OP })
        };
        require_live()?;
        let reply = self.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringReceiptRemovalInspect,
            request.encode(),
            deadline,
        )?;
        request
            .require_reply(&reply)
            .map_err(|error| self.rpc_payload_error(OP, error.to_string()))?;
        require_live()?;
        Ok(AuthenticatedPeeringReceiptRemoval(probe))
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn send_peering_retirement_probe<'a>(
        &self,
        probe: PeeringAbandonmentRestartProbe<'a>,
    ) -> Result<AuthenticatedPeeringRetirement<'a>, StoreError> {
        use crate::storage_rpc::{complete_peering_retirement, complete_settled_prefix};
        const OPERATION: &str = "authenticated Peering retirement inspection";
        let request = complete_peering_retirement::Request::from_restart(probe.request());
        let route = probe.request().route();
        if self.rpc_auth.is_none()
            || self.endpoint.advertised_endpoint() != probe.endpoint()
            || route.node != self.node_id
            || route.epoch != self.cluster_epoch
            || !self.pg_topology.as_deref().is_some_and(|topology| {
                topology.contains_pg(route.pg)
                    && complete_settled_prefix::topology_digest(topology) == route.topology
            })
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        let require_live = || {
            probe
                .require_live(crate::clock::current_time_millis())
                .map_err(|_| StoreError::OperationDeadlineExceeded { context: OPERATION })
        };
        require_live()?;
        let reply = self.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringRetirementInspect,
            request.encode(),
            probe.deadline(),
        )?;
        let observation = request
            .decode_reply(&reply)
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        require_live()?;
        Ok(AuthenticatedPeeringRetirement { probe, observation })
    }

    pub(in crate::node_runtime) fn send_peering_abandonment_restart<'a>(
        &self,
        probe: PeeringAbandonmentRestartProbe<'a>,
    ) -> Result<AuthenticatedPeeringAbandonmentRestart<'a>, StoreError> {
        const OPERATION: &str = "authenticated Peering abandonment restart inspection";
        if self.endpoint.advertised_endpoint() != probe.endpoint() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        let require_live = || {
            probe
                .require_live(crate::clock::current_time_millis())
                .map_err(|_| StoreError::OperationDeadlineExceeded { context: OPERATION })
        };
        require_live()?;
        let observation =
            self.read_peering_abandonment_restart_until(probe.request(), probe.deadline())?;
        require_live()?;
        Ok(AuthenticatedPeeringAbandonmentRestart { probe, observation })
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn inspect_peering_abandonment_restart_until(
        &self,
        request: peering_restart::Request,
        deadline: Instant,
    ) -> Result<peering_restart::Observation, StoreError> {
        self.read_peering_abandonment_restart_until(request, deadline)
    }

    fn read_peering_abandonment_restart_until(
        &self,
        request: crate::storage_rpc::complete_peering_abandonment_restart::Request,
        deadline: Instant,
    ) -> Result<crate::storage_rpc::complete_peering_abandonment_restart::Observation, StoreError>
    {
        use crate::storage_rpc::{
            complete_peering_abandonment_restart as wire, complete_settled_prefix,
        };
        const OPERATION: &str = "Peering abandonment restart inspection";
        let route = request.route();
        if self.rpc_auth.is_none()
            || route.node != self.node_id
            // The dedicated directory outlives route epochs. Its caller
            // holds an authority-bound probe; ordinary clients remain
            // bound to the configured epoch.
            || (route.epoch != self.cluster_epoch
                && !matches!(
                    self.rpc_auth.as_deref(),
                    Some(StorageRpcClientAuthConfig::PeeringReceiptReader(_))
                ))
            || !self.pg_topology.as_deref().is_some_and(|topology| {
                topology.contains_pg(route.pg)
                    && complete_settled_prefix::topology_digest(topology) == route.topology
            })
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        let reply = self.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringAbandonmentRestartInspect,
            request.encode(),
            deadline,
        )?;
        let observation = wire::decode_response(&reply, request)
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        if Instant::now() >= deadline {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        Ok(observation)
    }

    #[allow(dead_code)] // Used by the candidate nominated sender.
    pub(in crate::node_runtime) fn inspect_peering_abandonment_until(
        &self,
        request: Vec<u8>,
        deadline: Instant,
    ) -> Result<(), StoreError> {
        let expected = crate::storage_rpc::complete_peering_abandonment::confirmation(&request);
        let response = self.rpc_request_until(
            StorageRpcMessageKind::StagingPeeringAbandonmentInspect,
            request,
            deadline,
        )?;
        if response != expected {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "crossed Peering abandonment inspection confirmation",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn inspect_reported_part_abort_until(
        &self,
        pg_id: PgId,
        epoch: ClusterEpoch,
        sha256: [u8; 32],
        cutoff: StorageRpcOperationDeadline,
        deadline: Instant,
    ) -> Result<(), StoreError> {
        use crate::storage_rpc::{complete_pending as wire, complete_settled_prefix};
        const OPERATION: &str = "reported UploadPart abort inspection";
        let topology = self.pg_topology.as_deref().ok_or_else(|| {
            self.rpc_payload_error(OPERATION, "inspection requires installed topology".into())
        })?;
        let request = wire::ReportedPartAbortRequest {
            route: complete_settled_prefix::Request {
                node: self.node_id,
                pg: pg_id,
                epoch,
                deadline: cutoff,
                topology: complete_settled_prefix::topology_digest(topology),
            },
            command_sha256: sha256,
        };
        let payload = request.encode();
        let expected = wire::reported_part_abort_confirmation(&payload);
        let reply = self.rpc_request_until(
            StorageRpcMessageKind::StagingReportedPartAbortInspect,
            payload,
            deadline,
        )?;
        if reply != expected {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "crossed inspection confirmation for reported UploadPart abort",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn complete_command_acceptance_until<'a>(
        &self,
        pending: &'a CompletePendingEvidence,
        kind: CompleteAcceptanceKind,
        deadline: Instant,
    ) -> Result<CompleteAcceptanceEvidence<'a>, StoreError> {
        const OPERATION: &str = "complete command acceptance";
        let topology = self.pg_topology.as_deref().ok_or_else(|| {
            self.rpc_payload_error(
                OPERATION,
                "complete acceptance requires installed topology".into(),
            )
        })?;
        let probe = pending
            .acceptance_probe(self.node_id, topology, kind)
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        if probe.id().cluster_epoch() > self.cluster_epoch {
            return Err(StoreError::StalePayloadOperation {
                pg_id: probe.id().pg_id().get(),
                operation_epoch: probe.id().cluster_epoch(),
                current_epoch: self.cluster_epoch,
            });
        }
        let payload = probe
            .encode_request()
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        let response = self.rpc_request_until(kind.message_kind(), payload, deadline)?;
        probe.decode_response(&response)
    }

    pub(in crate::node_runtime) fn complete_abandoned_command_until<'a>(
        &self,
        pending: &'a CompletePendingEvidence,
        deadline: Instant,
    ) -> Result<CompleteAbandonedEvidence<'a>, StoreError> {
        const OPERATION: &str = "complete abandoned command probe";
        let topology = self.pg_topology.as_deref().ok_or_else(|| {
            self.rpc_payload_error(
                OPERATION,
                "complete abandoned probe requires installed topology".into(),
            )
        })?;
        let probe = pending
            .abandoned_probe(self.node_id, topology)
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        if probe.id().cluster_epoch() > self.cluster_epoch {
            return Err(StoreError::StalePayloadOperation {
                pg_id: probe.id().pg_id().get(),
                operation_epoch: probe.id().cluster_epoch(),
                current_epoch: self.cluster_epoch,
            });
        }
        let payload = probe
            .encode_request()
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        let response = self.rpc_request_until(
            StorageRpcMessageKind::MetadataCommandAbandoned,
            payload,
            deadline,
        )?;
        probe.decode_response(&response)
    }

    pub(in crate::node_runtime) fn complete_applied_command_until<'a>(
        &self,
        pending: &'a CompletePendingEvidence,
        deadline: Instant,
    ) -> Result<CompleteAppliedEvidence<'a>, StoreError> {
        const OPERATION: &str = "complete applied command probe";
        let topology = self.pg_topology.as_deref().ok_or_else(|| {
            self.rpc_payload_error(
                OPERATION,
                "complete applied probe requires installed topology".into(),
            )
        })?;
        let probe = pending
            .applied_probe(self.node_id, topology)
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        if probe.id().cluster_epoch() > self.cluster_epoch {
            return Err(StoreError::StalePayloadOperation {
                pg_id: probe.id().pg_id().get(),
                operation_epoch: probe.id().cluster_epoch(),
                current_epoch: self.cluster_epoch,
            });
        }
        let payload = probe
            .encode_request()
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        let response = self.rpc_request_until(
            StorageRpcMessageKind::MetadataCommandAppliedLogHashes,
            payload,
            deadline,
        )?;
        probe.decode_response(&response)
    }

    pub(in crate::node_runtime) fn complete_pending_command_until(
        &self,
        pg_id: PgId,
        epoch: ClusterEpoch,
        deadline: Instant,
    ) -> Result<CompletePendingEvidence, StoreError> {
        const OPERATION: &str = "decode complete pending command response";
        if epoch > self.cluster_epoch {
            return Err(StoreError::StalePayloadOperation {
                pg_id: pg_id.get(),
                operation_epoch: epoch,
                current_epoch: self.cluster_epoch,
            });
        }
        let topology = self.pg_topology.as_deref().ok_or_else(|| {
            self.rpc_payload_error(
                OPERATION,
                "complete pending read requires installed topology".into(),
            )
        })?;
        let scope = CompletePendingRequest::new(pg_id, epoch, topology)
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))?;
        let bytes = self.rpc_request_until(
            StorageRpcMessageKind::MetadataCommandPendingEnvelope,
            encode_metadata_command_state_request(&StorageRpcMetadataCommandStateRequest {
                node_id: self.node_id,
                cluster_epoch: epoch,
                pg_id,
            }),
            deadline,
        )?;
        scope
            .decode_response(&bytes)
            .map_err(|error| self.rpc_payload_error(OPERATION, error.to_string()))
    }
}
