// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Immutable, admission-owned current or complete historical acting set. No supplied node list, raw
//! route DTO or later route renewal can substitute for this captured cohort.

use super::complete_publication_route::HistoricalFanoutSubject;
use super::*;
use crate::node_client::UnixStorageNodeClient;
use crate::storage_rpc::StorageRpcOperationDeadline;
use crate::PgTopology;

mod embedded_replica;
mod terminal_work;
mod window_confirmation;
pub(super) use embedded_replica::RemotePrimaryEmbeddedTarget;
pub(crate) use terminal_work::DirectPutTerminalWork;

enum FanoutSubject<'a> {
    Current,
    ReportedCurrent(PendingMetadataCommandObservation),
    Historical(HistoricalFanoutSubject<'a>),
}

pub(crate) struct CompleteFanoutRoute<'a> {
    admission: &'a StorageClusterRouteAdmission,
    pg_id: PgId,
    primary: NodeId,
    peers: Vec<&'a local::LocalNodeStore>,
    fence: AdmittedRouteEffectFence,
    cutoff: Option<(Instant, StorageRpcOperationDeadline)>,
    subject: FanoutSubject<'a>,
}

/// Identity only: neither weak reference keeps a runtime map or admission
/// permit alive while the request waits.
pub(crate) struct ParkedAppendRouteIdentity {
    cluster: std::sync::Weak<StorageCluster>,
    gate: std::sync::Weak<StorageClusterRouteAdmissionGateInner>,
    publication_generation: u64,
}

impl ParkedAppendRouteIdentity {
    pub(crate) fn require_admission(
        &self,
        admission: &StorageClusterRouteAdmission,
    ) -> Result<(), StoreError> {
        let gate = &admission._permit.gate;
        if self.cluster.as_ptr() != Arc::as_ptr(&admission.cluster)
            || self.gate.as_ptr() != Arc::as_ptr(&gate.inner)
            || self.publication_generation != gate.publication_generation()
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation:
                    "parked append requires the original route admission domain and generation",
            });
        }
        admission.require_valid_now_raw()
    }
}

#[cfg(test)]
impl StorageClusterRouteHandle {
    /// Exercise the real drain barrier without changing the fixture's cluster
    /// pointer or epoch. This isolates the publication-generation check.
    pub(crate) fn test_run_parked_append_admission_barrier(&self) {
        drop(self.route_admission.begin_publication());
    }
}

impl StorageClusterRouteAdmission {
    pub(crate) fn complete_fanout_route(
        &self,
        pg_id: PgId,
        epoch: ClusterEpoch,
    ) -> Result<CompleteFanoutRoute<'_>, StoreError> {
        self.require_valid_now_raw()?;
        let map = &self.cluster.local_map;
        let primary = map.metadata_pg_primary_node(epoch, pg_id)?.node_id();
        let peers = map.metadata_pg_acting_nodes(epoch, pg_id)?;
        self.bind_fanout_route(pg_id, primary, peers, FanoutSubject::Current)
    }

    pub(super) fn complete_reported_fanout_route(
        &self,
        map: &ClusterRuntimeMapSnapshot,
        pg_id: PgId,
    ) -> Result<CompleteFanoutRoute<'_>, StoreError> {
        self.require_valid_now_raw()?;
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "reported fanout requires the exact admitted recovery map and primary",
        };
        let StorageClusterRouteAuthority::Dynamic(proof) = self.cluster.route_authority else {
            return Err(mismatch());
        };
        if map.cluster_epoch() != self.cluster_epoch()
            || map.content_digest() != proof.content_digest
        {
            return Err(mismatch());
        }
        let pg = map
            .pg_routes()
            .iter()
            .find(|route| route.pg_id() == pg_id)
            .ok_or_else(mismatch)?;
        if pg.state() == PgState::Peering {
            return self.complete_historical_fanout_route(map, pg_id);
        }
        let recovery = pg
            .pending_metadata_command_recovery()
            .ok_or_else(mismatch)?;
        let pending = recovery.pending();
        if pg.state() != PgState::Active || pending.cluster_epoch() != self.cluster_epoch() {
            return Err(mismatch());
        }
        let local = &self.cluster.local_map;
        let primary = local
            .metadata_pg_primary_node(self.cluster_epoch(), pg_id)?
            .node_id();
        let peers = local.metadata_pg_acting_nodes(self.cluster_epoch(), pg_id)?;
        let route = self.bind_fanout_route(
            pg_id,
            primary,
            peers,
            FanoutSubject::ReportedCurrent(pending),
        )?;
        if route.primary != recovery.reporting_node_id() || route.cutoff.is_none() {
            return Err(mismatch());
        }
        Ok(route)
    }

    pub(crate) fn complete_historical_fanout_route(
        &self,
        map: &ClusterRuntimeMapSnapshot,
        pg_id: PgId,
    ) -> Result<CompleteFanoutRoute<'_>, StoreError> {
        let subject = self.historical_fanout_subject(map, pg_id)?;
        let peers = subject
            .nodes()
            .map(|node| {
                let member = self.cluster.local_map.node(node).ok_or(
                    StoreError::RouteCapabilitySubjectMismatch {
                        operation: "historical fanout member is absent from admitted map",
                    },
                )?;
                Ok(member)
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        self.bind_fanout_route(
            pg_id,
            subject.primary(),
            peers,
            FanoutSubject::Historical(subject),
        )
    }

    fn bind_fanout_route<'a>(
        &'a self,
        pg_id: PgId,
        primary: NodeId,
        peers: Vec<&'a local::LocalNodeStore>,
        subject: FanoutSubject<'a>,
    ) -> Result<CompleteFanoutRoute<'a>, StoreError> {
        let unique: std::collections::BTreeSet<_> =
            peers.iter().map(|peer| peer.node_id()).collect();
        if peers.is_empty() || unique.len() != peers.len() || !unique.contains(&primary) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "complete fanout requires a nonempty unique acting set with its primary",
            });
        }
        let fence = self.effect_fence();
        let cutoff = fence.deadline().map(|deadline| {
            let portable = StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: deadline.portable_wall_valid_until_ms(),
            };
            (portable.local_deadline(), portable)
        });
        let route = CompleteFanoutRoute {
            admission: self,
            pg_id,
            primary,
            peers,
            fence,
            cutoff,
            subject,
        };
        route.require_valid()?;
        Ok(route)
    }
}

/// Shared EC scratch/encoding only; not a physical effect grant.
pub(crate) struct StagingPayloadEncoder<'a>(&'a LocalClusterMap);

impl StagingPayloadEncoder<'_> {
    pub(crate) fn encode<E: From<StoreError>>(
        &self,
        hash: &[u8; 16],
        generation: GenerationId,
        bytes: &[u8],
        ec: EcShape,
        action: impl FnOnce(&[(ShardKey, &[u8])]) -> Result<Vec<(ShardKey, WriteAck)>, E>,
    ) -> Result<(), E> {
        self.0
            .write_erasure_coded_segment_shards_with(hash, generation, bytes, ec, action)?;
        Ok(())
    }
}

impl<'a> CompleteFanoutRoute<'a> {
    #[allow(dead_code)] // Candidate nominated abandonment sender; startup is unchanged.
    pub(crate) fn peering_abandonment_clients(
        &self,
        nomination: &crate::control_plane::PeeringAbandonmentDestination<'_>,
    ) -> Result<impl Iterator<Item = &'a UnixStorageNodeClient>, StoreError> {
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "Peering abandonment nomination must match the admitted historical route",
        };
        self.require_valid()?;
        let StorageClusterRouteAuthority::Dynamic(proof) = self.admission.cluster.route_authority
        else {
            return Err(mismatch());
        };
        if !self.is_historical() {
            return Err(mismatch());
        }
        nomination
            .require_map(
                self.admission.cluster_epoch(),
                proof.freshness_proof,
                proof.content_digest,
            )
            .map_err(|_| mismatch())?;
        let (primary, mut replicas) = self.reported_remote_clients()?;
        replicas.sort_unstable_by_key(|client| client.node_id());
        Ok(std::iter::once(primary).chain(replicas))
    }

    pub(crate) fn parked_append_identity(&self) -> ParkedAppendRouteIdentity {
        let gate = &self.admission._permit.gate;
        ParkedAppendRouteIdentity {
            cluster: Arc::downgrade(&self.admission.cluster),
            gate: Arc::downgrade(&gate.inner),
            publication_generation: gate.publication_generation(),
        }
    }
    /// An owning fanout view of the same current route, without refreshing
    /// admission or recomputing its captured cutoff.
    pub(crate) fn current_contender_cohort(&self) -> Result<Self, StoreError> {
        self.require_valid()?;
        if !matches!(self.subject, FanoutSubject::Current) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "contender cohort requires current primary admission",
            });
        }
        Ok(Self {
            admission: self.admission,
            pg_id: self.pg_id,
            primary: self.primary,
            peers: self.peers.clone(),
            fence: self.fence,
            cutoff: self.cutoff,
            subject: FanoutSubject::Current,
        })
    }

    /// Retain the existing budget, not only its cutoff. Consuming encrypted
    /// custody carries it through every preparation/installation retry.
    pub(crate) fn begin_direct_put_terminal_work(
        &self,
        original: Instant,
        portable: StorageRpcOperationDeadline,
    ) -> DirectPutTerminalWork {
        DirectPutTerminalWork::new(self, original, portable)
    }

    pub(crate) fn staging_payload_encoder(&self) -> Result<StagingPayloadEncoder<'a>, StoreError> {
        self.staging_file_placement()?;
        Ok(StagingPayloadEncoder(&self.admission.cluster.local_map))
    }
    pub(super) fn require_current_admission(
        &self,
        admission: &StorageClusterRouteAdmission,
        pg: PgId,
        epoch: ClusterEpoch,
        primary: NodeId,
    ) -> Result<(), StoreError> {
        self.require_valid()?;
        if !matches!(self.subject, FanoutSubject::Current)
            || !std::ptr::eq(self.admission, admission)
            || self.pg_id != pg
            || self.epoch() != epoch
            || self.primary != primary
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "request introduction requires its original admitted primary route",
            });
        }
        Ok(())
    }

    /// Retain the exact immutable admission for a consuming custody handoff.
    /// Never re-read the runtime map or recapture a deadline.
    pub(crate) fn retain_current(&self) -> Result<Self, StoreError> {
        self.require_valid()?;
        if !matches!(self.subject, FanoutSubject::Current) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "direct introduction requires current fanout authority",
            });
        }
        Ok(Self {
            admission: self.admission,
            pg_id: self.pg_id,
            primary: self.primary,
            peers: self.peers.clone(),
            fence: self.fence,
            cutoff: self.cutoff,
            subject: FanoutSubject::Current,
        })
    }

    fn staging_remote_client(&self, node: NodeId) -> Result<&'a UnixStorageNodeClient, StoreError> {
        self.require_valid()?;
        self.admission
            .cluster
            .local_map
            .node(node)
            .and_then(local::LocalNodeStore::remote_complete_fanout_client)
            .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging requires an admitted remote data participant",
            })
    }

    pub(crate) fn remote_append_primary_client(
        &self,
    ) -> Result<&'a UnixStorageNodeClient, StoreError> {
        let client = self.remote_append_member_client(self.primary)?;
        for node in self.nodes().filter(|&node| node != self.primary) {
            self.remote_append_member_client(node)?;
        }
        Ok(client)
    }

    /// Select clients from the exact reported cohort without using local shadow stores.
    pub(super) fn reported_remote_clients(
        &self,
    ) -> Result<(&'a UnixStorageNodeClient, Vec<&'a UnixStorageNodeClient>), StoreError> {
        self.require_valid()?;
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "retained UploadPart recovery requires the complete remote reported cohort",
        };
        if self.reported_command_id().is_none() {
            return Err(mismatch());
        }
        let mut primary = None;
        let mut replicas = Vec::new();
        for peer in &self.peers {
            if peer.confirmation_embedded_runtime()?.is_some() {
                return Err(mismatch());
            }
            let client = peer.remote_complete_fanout_client().ok_or_else(mismatch)?;
            self.require_client(client)?;
            if peer.node_id() == self.primary {
                primary = Some(client);
            } else {
                replicas.push(client);
            }
        }
        Ok((primary.ok_or_else(mismatch)?, replicas))
    }

    /// The owned remote append driver currently requires an all-remote
    /// object-PG cohort. Never fall back to an embedded or shadow store.
    pub(crate) fn remote_append_member_client(
        &self,
        node: NodeId,
    ) -> Result<&'a UnixStorageNodeClient, StoreError> {
        self.staging_file_placement()?;
        let peer = self
            .peers
            .iter()
            .find(|peer| peer.node_id() == node)
            .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                operation: "append requires an admitted object PG member",
            })?;
        if peer.confirmation_embedded_runtime()?.is_some() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "owned remote append requires a remote object PG cohort",
            });
        }
        let client = self.staging_remote_client(node)?;
        self.require_client(client)?;
        Ok(client)
    }

    pub(crate) fn staging_remote_ack_client(
        &self,
        pg: PgId,
        primary: NodeId,
    ) -> Result<&'a UnixStorageNodeClient, StoreError> {
        let client = self.staging_remote_client(primary)?;
        self.require_staging_ack_client(pg, primary, client)?;
        Ok(client)
    }

    pub(crate) fn staging_remote_file_client(
        &self,
        location: &ShardLocation,
    ) -> Result<&'a UnixStorageNodeClient, StoreError> {
        let client = self.staging_remote_client(location.node_id())?;
        self.require_staging_file_client(location, client)?;
        Ok(client)
    }

    pub(crate) fn require_staging_ack_client(
        &self,
        pg: PgId,
        primary: NodeId,
        client: &UnixStorageNodeClient,
    ) -> Result<(), StoreError> {
        self.staging_file_placement()?;
        let map = &self.admission.cluster.local_map;
        let route = map
            .pg_route(pg)
            .ok_or(StoreError::PgNotFound { pg_id: pg.get() })?;
        let member = map
            .node(primary)
            .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging acknowledgement captured remote primary",
            })?;
        if route.cluster_epoch() != self.epoch()
            || route.state() != PgState::Active
            || route.primary_node_id() != primary
            || !member.is_complete_fanout_client(client)
            || member.confirmation_embedded_runtime()?.is_some()
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging acknowledgement captured remote primary",
            });
        }
        Ok(())
    }

    pub(crate) fn require_staging_file_client(
        &self,
        location: &ShardLocation,
        client: &UnixStorageNodeClient,
    ) -> Result<(), StoreError> {
        self.staging_file_placement()?;
        let map = &self.admission.cluster.local_map;
        let pg = PgId::new(location.data_pg_id().get());
        let route = map
            .pg_route(pg)
            .ok_or(StoreError::PgNotFound { pg_id: pg.get() })?;
        let member =
            map.node(location.node_id())
                .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "staging file requires the exact admitted remote participant",
                })?;
        if location.cluster_epoch() != self.epoch()
            || route.cluster_epoch() != self.epoch()
            || route.state() != PgState::Active
            || !route.acting_set().contains(&location.node_id())
            || !member.is_complete_fanout_client(client)
            || member.confirmation_embedded_runtime()?.is_some()
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging file requires the exact admitted remote participant",
            });
        }
        Ok(())
    }

    pub(crate) fn embedded_staging_ack_runtime(
        &self,
        pg: PgId,
        primary: NodeId,
        epoch: ClusterEpoch,
    ) -> Result<&crate::node::LocalNodeRuntime, StoreError> {
        self.staging_file_placement()?;
        let map = &self.admission.cluster.local_map;
        let route = map
            .pg_route(pg)
            .ok_or(StoreError::PgNotFound { pg_id: pg.get() })?;
        if epoch != self.epoch()
            || route.cluster_epoch() != epoch
            || route.state() != PgState::Active
            || route.primary_node_id() != primary
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging acknowledgement captured Active primary",
            });
        }
        let runtime = map
            .node(primary)
            .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging acknowledgement captured node",
            })?
            .embedded_publication_runtime()?;
        if runtime.pg_topology() != self.topology() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging acknowledgement topology",
            });
        }
        Ok(runtime)
    }

    /// Captured placement data, not a physical grant. The consuming staging
    /// holder validates its exact descriptor and retains the effect fence.
    pub(crate) fn staging_file_placement(
        &self,
    ) -> Result<
        (
            crate::node_runtime::payload_placement::PayloadPlacementInput<'_>,
            AdmittedRouteEffectFence,
        ),
        StoreError,
    > {
        self.require_valid()?;
        if !matches!(self.subject, FanoutSubject::Current) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging files require current admission",
            });
        }
        Ok((
            crate::node_runtime::payload_placement::PayloadPlacementInput::from_local_map(
                &self.admission.cluster.local_map,
            ),
            self.fence,
        ))
    }

    pub(crate) fn embedded_staging_file_runtime(
        &self,
        location: &ShardLocation,
    ) -> Result<&crate::node::LocalNodeRuntime, StoreError> {
        self.staging_file_placement()?;
        let map = &self.admission.cluster.local_map;
        // Resolve only the captured map, never the runtime handle's replacement.
        let pg = PgId::new(location.data_pg_id().get());
        let route = map
            .pg_route(pg)
            .ok_or(StoreError::PgNotFound { pg_id: pg.get() })?;
        if location.cluster_epoch() != self.epoch()
            || route.cluster_epoch() != self.epoch()
            || route.state() != PgState::Active
            || !route.acting_set().contains(&location.node_id())
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging file captured Active route",
            });
        }
        let member =
            map.node(location.node_id())
                .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "staging file captured node",
                })?;
        let runtime = member.embedded_publication_runtime()?;
        if runtime.pg_topology() != self.topology() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "staging file runtime topology",
            });
        }
        Ok(runtime)
    }

    pub(crate) fn require_embedded_section(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), StoreError> {
        self.require_valid()?;
        match &self.subject {
            FanoutSubject::Current => section.require_current_admission(
                self.admission,
                self.pg_id,
                self.epoch(),
                self.primary,
            ),
            FanoutSubject::Historical(subject) => subject.require_section(section),
            FanoutSubject::ReportedCurrent(_) => Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "reported current fanout requires a remote primary section",
            }),
        }
    }

    pub(crate) fn require_command(
        &self,
        id: MetadataCommandId,
        crc: u64,
        sha: [u8; 32],
    ) -> Result<(), StoreError> {
        self.require_valid()?;
        match &self.subject {
            FanoutSubject::Historical(subject) => subject.require_command(id, crc, sha),
            FanoutSubject::ReportedCurrent(pending)
                if self.reported_command_id() == Some(id)
                    && pending.command_checksum() == crc
                    && pending.command_sha256() == sha =>
            {
                Ok(())
            }
            FanoutSubject::Current
                if id.pg_id() == self.pg_id && id.cluster_epoch() == self.epoch() =>
            {
                Ok(())
            }
            FanoutSubject::Current | FanoutSubject::ReportedCurrent(_) => {
                Err(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "complete fanout command differs from admitted route",
                })
            }
        }
    }

    pub(crate) fn is_historical(&self) -> bool {
        matches!(self.subject, FanoutSubject::Historical(_))
    }

    pub(crate) fn is_request_current(&self) -> bool {
        matches!(self.subject, FanoutSubject::Current)
    }

    pub(crate) fn is_reported_current(&self) -> bool {
        matches!(self.subject, FanoutSubject::ReportedCurrent(_))
    }

    /// Position to inspect, not authority for any bytes returned at it.
    pub(crate) fn reported_command_id(&self) -> Option<MetadataCommandId> {
        match &self.subject {
            FanoutSubject::Current => None,
            FanoutSubject::ReportedCurrent(pending) => Some(MetadataCommandId::new(
                pending.cluster_epoch(),
                self.pg_id,
                MetadataCommandLogIndex::new(pending.log_index())
                    .expect("recovery report index is nonzero"),
            )),
            FanoutSubject::Historical(subject) => Some(subject.reported_command_id()),
        }
    }

    /// Only the complete terminal owner can produce this borrowed operation.
    /// Resolve the proof's historical bucket PG from the SAME admitted map;
    /// neither a caller-provided client nor the current object PG may replace it.
    pub(crate) fn release_terminal_reservation(
        &self,
        release: &crate::node_runtime::CompleteTerminalReservationRelease<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        release.require_route(self)?;
        let cluster = &self.admission.cluster;
        let pg = PgId::new(cluster.bucket_metadata_pg_id(release.bucket()));
        let node = cluster
            .local_map
            .metadata_pg_primary_node_for_retained_cleanup(release.epoch(), pg)?;
        let route = node
            .retained_bucket_write_reservation_client()
            .open_retained_bucket_write_reservation_route_until(
                cluster.validated_bucket_metadata_pg(pg),
                release.bucket(),
                release.deadline(),
            )?;
        release.send(route.as_ref())
    }

    pub(crate) fn require_valid(&self) -> Result<(), StoreError> {
        self.fence
            .require_valid_for(self.admission.cluster_epoch())?;
        self.admission.require_valid_now_raw()?;
        if self
            .cutoff
            .is_some_and(|(cutoff, _)| Instant::now() >= cutoff)
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "complete fanout captured route cutoff",
            });
        }
        Ok(())
    }

    pub(crate) fn pg_id(&self) -> PgId {
        self.pg_id
    }
    pub(crate) fn epoch(&self) -> ClusterEpoch {
        match &self.subject {
            FanoutSubject::Current | FanoutSubject::ReportedCurrent(_) => {
                self.fence.cluster_epoch()
            }
            FanoutSubject::Historical(subject) => subject.epoch(),
        }
    }
    pub(crate) fn primary(&self) -> NodeId {
        self.primary
    }
    pub(crate) fn topology(&self) -> &PgTopology {
        self.admission.cluster.local_map.pg_topology()
    }
    pub(crate) fn nodes(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.peers.iter().map(|peer| peer.node_id())
    }

    pub(crate) fn require_client(&self, client: &UnixStorageNodeClient) -> Result<(), StoreError> {
        self.require_valid()?;
        if !self
            .peers
            .iter()
            .any(|peer| peer.is_complete_fanout_client(client))
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "complete fanout requires the exact admitted peer client",
            });
        }
        Ok(())
    }

    /// Connectivity for the entire captured non-primary cohort. A missing
    /// remote connection must not silently select that member's local shadow.
    pub(crate) fn require_complete_replica_clients(
        &self,
        clients: &[&UnixStorageNodeClient],
    ) -> Result<(), StoreError> {
        self.require_valid()?;
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "complete fanout requires exactly its remote replica clients",
        };
        let mut supplied = std::collections::BTreeSet::new();
        for client in clients {
            self.require_client(client)?;
            if client.node_id() == self.primary || !supplied.insert(client.node_id()) {
                return Err(mismatch());
            }
        }
        for peer in &self.peers {
            if peer.node_id() != self.primary
                && (peer.confirmation_embedded_runtime()?.is_none()
                    != supplied.contains(&peer.node_id()))
            {
                return Err(mismatch());
            }
        }
        Ok(())
    }

    /// The client owner keeps raw epoch selection private. Only this admitted
    /// cohort can select its primary and historical command epoch; the sender
    /// additionally intersects its original work cutoff before opening.
    pub(crate) fn primary_session_parameters(
        &self,
        client: &UnixStorageNodeClient,
        deadline: Instant,
    ) -> Result<(PgId, ClusterEpoch, Instant), StoreError> {
        self.require_client(client)?;
        if client.node_id() != self.primary {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "complete fanout session requires its admitted primary",
            });
        }
        let deadline = self
            .cutoff
            .map_or(deadline, |(cutoff, _)| deadline.min(cutoff));
        if Instant::now() >= deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "complete fanout primary session",
            });
        }
        Ok((self.pg_id, self.epoch(), deadline))
    }

    /// Can only narrow the holder's already-captured authority. This projection
    /// carries no command, cohort, effect or completion capability of its own.
    pub(crate) fn intersect_deadline(
        &self,
        local: Instant,
        portable: StorageRpcOperationDeadline,
    ) -> (Instant, StorageRpcOperationDeadline) {
        self.cutoff.map_or((local, portable), |(bound, wire)| {
            (
                local.min(bound),
                StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: portable
                        .portable_wall_valid_until_ms
                        .min(wire.portable_wall_valid_until_ms),
                },
            )
        })
    }
}
