// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Test-gated local successor admission. No read receipt, old installation
//! selection, or bare configuration can stand in for a successor selection.

use super::complete_peering_abandonment_primary_installation::PeeringFinalizerRoute;
use super::*;
use crate::control_plane::{AuthorityIncarnation, PeeringSuccessorSelection, PgMetadataProof};
use crate::node_runtime::clients::UnixStorageNodeClient;
use crate::node_runtime::pg_store::{
    CompletePendingInspectionError, PeeringSuccessorProbeMaterial, PgStore,
};
use crate::node_runtime::{
    PeeringAbandonmentRestart, PeeringAbandonmentSuccessorReport, PeeringSuccessorPhase,
};
use crate::storage_rpc::{
    complete_peering_replica_delivery as wire, complete_settled_prefix, StorageRpcOperationDeadline,
};
use crate::types::AdmittedRouteEffectFence;

const OPERATION: &str = "admit selected Peering abandonment successor";
const DURABLE_REPORT: &str = "match selected Peering abandonment successor to durable slot";
const LOCAL_TERMINAL: &str =
    "finish provisioned Peering successor on local historical bucket primary";

#[derive(Clone, Copy, PartialEq, Eq)]
enum SuccessorAdmission {
    Observe,
    FixtureTerminal,
    ProvisionedLocalTerminal,
}

/// Scope-bound evidence only. It cannot reset a PG, expose the store, or
/// publish a command. Neither guard can outlive the callback.
pub(in crate::node_runtime) struct PeeringSuccessorSection<'a> {
    report: PeeringAbandonmentSuccessorReport,
    _section: &'a StorageNodeMetadataCommandGuard,
    pg: &'a PgStore,
    handler: &'a StorageNodeConnectionHandler,
    installed: &'a peering_selection_route::InstalledPeeringSelectionRoute,
    startup_transport: Option<&'a complete_window_peers::PeerTransport>,
    members: &'a [NodeId],
    authority: AuthorityIncarnation,
    cohort: [u8; 32],
    process: u64,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
    portable: StorageRpcOperationDeadline,
    terminal: Option<PeeringRestartTerminalRoute<'a>>,
}

struct PeeringRestartTerminalRoute<'a> {
    bucket: crate::BucketName,
    epoch: ClusterEpoch,
    lower_bucket: Option<&'a PgStore>,
}

const PROBE: &str = "verify exact Peering successor cohort";

/// One read-only collection attempt. The ordered, prevalidated clients and
/// the exact durable material cannot outlive the admitted primary section.
struct PeeringReplicaCohortProbe<'section, 'client> {
    scope: PeeringProgressRead<'section>,
    material: PeeringSuccessorProbeMaterial,
    replicas: Vec<(NodeId, &'client UnixStorageNodeClient)>,
}

enum PeeringProgressRoster<'a> {
    Fixture(&'a BTreeMap<NodeId, &'a UnixStorageNodeClient>),
    Provisioned(&'a complete_window_peers::ProvisionedPeeringProgressClients),
}

/// Inputs borrowed from a pinned primary section. This read-only owner can
/// collect exact replies, but cannot construct the candidate's effect scope.
pub(super) struct PeeringProgressRead<'a> {
    pub(super) pg: &'a PgStore,
    pub(super) topology: &'a crate::PgTopology,
    pub(super) report: PeeringAbandonmentSuccessorReport,
    pub(super) authority: AuthorityIncarnation,
    pub(super) cohort: [u8; 32],
    pub(super) fence: AdmittedRouteEffectFence,
    pub(super) deadline: Instant,
    pub(super) portable: StorageRpcOperationDeadline,
}

impl<'scope> PeeringProgressRead<'scope> {
    fn require_live(&self) -> Result<(), StoreError> {
        self.fence
            .require_valid_for(self.report.successor().cluster_epoch())?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.portable.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded { context: PROBE });
        }
        Ok(())
    }

    pub(super) fn inspect_provisioned(
        self,
        members: &[NodeId],
        clients: &complete_window_peers::ProvisionedPeeringProgressClients,
    ) -> Result<BTreeMap<NodeId, wire::Progress>, CompletePendingInspectionError> {
        Ok(self
            .prepare(members, PeeringProgressRoster::Provisioned(clients))?
            .collect()?
            .observations)
    }

    fn prepare<'client>(
        self,
        members: &[NodeId],
        clients: PeeringProgressRoster<'client>,
    ) -> Result<PeeringReplicaCohortProbe<'scope, 'client>, CompletePendingInspectionError> {
        self.require_live()?;
        let count = match &clients {
            PeeringProgressRoster::Fixture(clients) => clients.len(),
            PeeringProgressRoster::Provisioned(clients) => clients.len(),
        };
        let primary = self.report.source().reporting_node_id();
        if count != members.len().saturating_sub(1) || !members.contains(&primary) {
            return Err(mismatch(PROBE).into());
        }
        let mut replicas = Vec::with_capacity(count);
        for recipient in members.iter().copied().filter(|&node| node != primary) {
            let client = match &clients {
                PeeringProgressRoster::Fixture(clients) => clients.get(&recipient).copied(),
                PeeringProgressRoster::Provisioned(clients) => clients.get(recipient),
            }
            .ok_or_else(|| mismatch(PROBE))?;
            replicas.push((recipient, client));
        }
        let material = self.pg.capture_peering_successor_probes(
            self.topology,
            self.report,
            self.deadline,
            self.fence,
        )?;
        Ok(PeeringReplicaCohortProbe {
            scope: self,
            material,
            replicas,
        })
    }
}

struct CollectedPeeringProgress {
    material: PeeringSuccessorProbeMaterial,
    observations: BTreeMap<NodeId, wire::Progress>,
}

/// A complete local comparison of freshly authenticated replies. Keeping the
/// borrow prevents a later recovery stage from treating it as transferable.
pub(in crate::node_runtime) struct PeeringReplicaCohortProgress<'a> {
    section: &'a PeeringSuccessorSection<'a>,
    material: PeeringSuccessorProbeMaterial,
    observations: BTreeMap<NodeId, wire::Progress>,
}

impl<'a> PeeringReplicaCohortProgress<'a> {
    pub(in crate::node_runtime) fn observations(&self) -> &BTreeMap<NodeId, wire::Progress> {
        &self.observations
    }
    pub(in crate::node_runtime) fn into_work(
        self,
    ) -> (
        &'a PeeringSuccessorSection<'a>,
        PeeringSuccessorProbeMaterial,
        BTreeMap<NodeId, wire::Progress>,
    ) {
        (self.section, self.material, self.observations)
    }

    pub(in crate::node_runtime) fn resume(
        self,
        clients: &BTreeMap<NodeId, &UnixStorageNodeClient>,
    ) -> Result<
        crate::metadata_command::MetadataCommandReplicaState,
        crate::node_runtime::pg_store::PeeringRestartResumeError,
    > {
        self.section.pg.resume_peering_successor(self, clients)
    }

    pub(in crate::node_runtime) fn finish(
        self,
        bucket_client: Option<&UnixStorageNodeClient>,
    ) -> Result<
        crate::metadata_command::MetadataCommandReplicaState,
        crate::node_runtime::pg_store::PeeringRestartResumeError,
    > {
        self.section
            .pg
            .finish_peering_successor(self, bucket_client)
    }
}

impl PeeringSuccessorSection<'_> {
    pub(in crate::node_runtime) fn require_terminal(&self) -> Result<(), StoreError> {
        self.require_effect(self.pg)?;
        if self.terminal.is_none() || self.report.phase() != PeeringSuccessorPhase::Applied {
            return Err(mismatch(
                "resume Peering finalizer release without applied terminal admission",
            ));
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn release_historical_finalizer(
        &self,
        client: Option<&UnixStorageNodeClient>,
        release: &crate::node_runtime::pg_store::PeeringFinalizerRelease<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        self.require_terminal()?;
        let terminal = self.terminal.as_ref().ok_or_else(|| mismatch(PROBE))?;
        if !release.matches_restart(self)
            || release.bucket() != &terminal.bucket
            || release.epoch() != terminal.epoch
        {
            return Err(mismatch(PROBE).into());
        }
        PeeringFinalizerRoute {
            handler: self.handler,
            object: self.pg,
            lower_bucket: terminal.lower_bucket,
            installed: self.installed,
            destination: self.report.successor().cluster_epoch(),
            deadline: self.deadline,
        }
        .send(client, release)
    }

    pub(in crate::node_runtime) fn report(&self) -> PeeringAbandonmentSuccessorReport {
        self.report
    }

    pub(in crate::node_runtime) fn require_effect(&self, pg: &PgStore) -> Result<(), StoreError> {
        if !std::ptr::eq(pg, self.pg) || self._section.released {
            return Err(mismatch(PROBE));
        }
        self.fence
            .require_valid_for(self.report.successor().cluster_epoch())?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.portable.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded { context: PROBE });
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn bounds(
        &self,
    ) -> (
        &crate::PgTopology,
        Instant,
        AdmittedRouteEffectFence,
        StorageRpcOperationDeadline,
    ) {
        (
            self.handler.node.pg_topology(),
            self.deadline,
            self.fence,
            self.portable,
        )
    }

    pub(in crate::node_runtime) fn require_replica_cohort(&self) -> Result<&[NodeId], StoreError> {
        self.require_effect(self.pg)?;
        Ok(self.members)
    }

    pub(in crate::node_runtime) fn signed_cohort(
        &self,
    ) -> Option<(&str, AuthorityIncarnation, [u8; 32])> {
        Some((
            self.handler.rpc_auth.as_ref()?.cluster_id(),
            self.authority,
            self.cohort,
        ))
    }

    pub(in crate::node_runtime) fn require_replica_client(
        &self,
        recipient: NodeId,
        client: &UnixStorageNodeClient,
    ) -> Result<(), StoreError> {
        let primary = self.report.source().reporting_node_id();
        let auth = self
            .handler
            .rpc_auth
            .as_ref()
            .ok_or_else(|| mismatch(PROBE))?;
        let endpoint = self
            .installed
            .endpoint(recipient)
            .ok_or_else(|| mismatch(PROBE))?;
        if recipient == primary
            || !self.require_replica_cohort()?.contains(&recipient)
            || !client.matches_peering_replica_delivery(
                recipient,
                self.report.successor().cluster_epoch(),
                endpoint,
                self.handler.node.pg_topology(),
                (primary, self.process),
                auth,
            )
        {
            return Err(mismatch(PROBE));
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn inspect_cohort<'a>(
        &'a self,
        clients: &BTreeMap<NodeId, &UnixStorageNodeClient>,
    ) -> Result<PeeringReplicaCohortProgress<'a>, CompletePendingInspectionError> {
        self.require_effect(self.pg)?;
        for (&recipient, client) in clients {
            self.require_replica_client(recipient, client)?;
        }
        let CollectedPeeringProgress {
            material,
            observations,
        } = self
            .progress_read()
            .prepare(self.members, PeeringProgressRoster::Fixture(clients))?
            .collect()?;
        Ok(PeeringReplicaCohortProgress {
            section: self,
            material,
            observations,
        })
    }

    /// Run the collector using trusted endpoint provisioning, not a roster
    /// supplied by the handoff request. Probes still confer no write authority.
    fn inspect_provisioned_cohort(
        &self,
        transport: &complete_window_peers::PeerTransport,
    ) -> Result<BTreeMap<NodeId, wire::Progress>, CompletePendingInspectionError> {
        Ok(self.collect_provisioned_cohort(transport)?.observations)
    }

    fn collect_provisioned_cohort(
        &self,
        transport: &complete_window_peers::PeerTransport,
    ) -> Result<CollectedPeeringProgress, CompletePendingInspectionError> {
        self.require_effect(self.pg)?;
        let clients = transport.bind_peering_progress(
            &self.handler.config,
            self.installed,
            self.process,
            self.members,
            self.handler.node.pg_topology(),
            self.handler
                .rpc_auth
                .as_deref()
                .ok_or_else(|| mismatch(PROBE))?,
        )?;
        self.progress_read()
            .prepare(self.members, PeeringProgressRoster::Provisioned(&clients))?
            .collect()
    }

    fn finish_provisioned_local(
        &self,
    ) -> Result<
        crate::metadata_command::MetadataCommandReplicaState,
        crate::node_runtime::pg_store::PeeringRestartResumeError,
    > {
        self.require_terminal()?;
        let transport = self
            .startup_transport
            .ok_or_else(|| mismatch("finish Peering successor without startup transport"))?;
        let CollectedPeeringProgress {
            material,
            observations,
        } = self.collect_provisioned_cohort(transport)?;
        // This section already has terminal admission. Never expose this
        // owner to the caller or route it to publication or replica apply.
        PeeringReplicaCohortProgress {
            section: self,
            material,
            observations,
        }
        .finish(None)
    }

    fn progress_read(&self) -> PeeringProgressRead<'_> {
        PeeringProgressRead {
            pg: self.pg,
            topology: self.handler.node.pg_topology(),
            report: self.report,
            authority: self.authority,
            cohort: self.cohort,
            deadline: self.deadline,
            fence: self.fence,
            portable: self.portable,
        }
    }
}

impl<'section> PeeringReplicaCohortProbe<'section, '_> {
    fn collect(self) -> Result<CollectedPeeringProgress, CompletePendingInspectionError> {
        let Self {
            scope,
            material,
            replicas,
        } = self;
        let require_live = || scope.require_live();
        let report = material.report;
        let source = report.source();
        let successor = report.successor();
        let topology = complete_settled_prefix::topology_digest(scope.topology);
        let mut observations = BTreeMap::new();
        let mut applied_prefix =
            (report.phase() == PeeringSuccessorPhase::Applied).then_some(report.prefix());
        for (recipient, client) in replicas {
            require_live()?;
            let probe = wire::Request {
                route: complete_settled_prefix::Request {
                    node: recipient,
                    pg: report.pg(),
                    epoch: successor.cluster_epoch(),
                    deadline: scope.portable,
                    topology,
                },
                authority: scope.authority,
                cohort: scope.cohort,
                source,
                old_prefix: material.old_prefix,
                successor_checksum: successor.command_checksum(),
                successor_sha256: successor.command_sha256(),
                successor: &material.successor,
            }
            .prepare_probe()?;
            require_live()?;
            let progress = client.inspect_peering_replica_progress_until(&probe, scope.deadline)?;
            require_live()?;
            match progress {
                wire::Progress::HistoricalTip
                    if report.phase() == PeeringSuccessorPhase::Applied =>
                {
                    return Err(mismatch(PROBE).into())
                }
                wire::Progress::Applied(state) => {
                    let prefix = PgMetadataProof::from_carriers(
                        state.applied_log_index,
                        state.applied_log_hash,
                        state.state_digest,
                    );
                    if report.phase() == PeeringSuccessorPhase::Installed
                        || applied_prefix.is_some_and(|expected| expected != prefix)
                    {
                        return Err(mismatch(PROBE).into());
                    }
                    applied_prefix = Some(prefix);
                }
                wire::Progress::HistoricalTip => (),
            }
            observations.insert(recipient, progress);
        }
        require_live()?;
        Ok(CollectedPeeringProgress {
            material,
            observations,
        })
    }
}

fn mismatch(operation: &'static str) -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch { operation }
}

impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_finish_startup_local_peering_successor(
        &self,
        selection: PeeringSuccessorSelection,
        work_deadline: Instant,
    ) -> Result<
        crate::metadata_command::MetadataCommandReplicaState,
        crate::node_runtime::pg_store::PeeringRestartResumeError,
    > {
        self.with_selected_peering_successor(
            selection,
            work_deadline,
            SuccessorAdmission::ProvisionedLocalTerminal,
            |section| section.finish_provisioned_local(),
        )?
    }

    /// Candidate read path. Take transport only from the admitted runtime
    /// projection; the caller supplies neither endpoints nor a signer.
    pub(in crate::node_runtime) fn test_inspect_startup_peering_cohort(
        &self,
        selection: PeeringSuccessorSelection,
        work_deadline: Instant,
    ) -> Result<BTreeMap<NodeId, wire::Progress>, CompletePendingInspectionError> {
        self.with_selected_peering_successor(
            selection,
            work_deadline,
            SuccessorAdmission::Observe,
            |section| {
                let transport = section.startup_transport.ok_or(
                    StoreError::RouteCapabilitySubjectMismatch {
                        operation: "collect Peering progress without startup transport",
                    },
                )?;
                // Project only observations. This entry cannot return a borrowed
                // recovery owner or perform any terminal effect.
                section.inspect_provisioned_cohort(transport)
            },
        )?
    }

    pub(in crate::node_runtime) fn test_inspect_provisioned_peering_cohort<T>(
        &self,
        selection: PeeringSuccessorSelection,
        work_deadline: Instant,
        endpoints: Vec<(
            NodeId,
            crate::storage_rpc_transport::StorageRpcClientEndpoint,
        )>,
        auth: crate::StorageNodeStorageRpcClientCapability,
        observe: impl FnOnce(&BTreeMap<NodeId, wire::Progress>) -> T,
    ) -> Result<T, CompletePendingInspectionError> {
        let transport = complete_window_peers::PeerTransport::new(endpoints, auth)
            .map_err(|_| mismatch(PROBE))?;
        self.with_selected_peering_successor(
            selection,
            work_deadline,
            SuccessorAdmission::Observe,
            |section| {
                section
                    .inspect_provisioned_cohort(&transport)
                    .map(|cohort| observe(&cohort))
            },
        )?
    }

    pub(in crate::node_runtime) fn test_with_selected_peering_successor<T>(
        &self,
        selection: PeeringSuccessorSelection,
        work_deadline: Instant,
        action: impl FnOnce(&PeeringSuccessorSection<'_>) -> T,
    ) -> Result<T, CompletePendingInspectionError> {
        self.with_selected_peering_successor(
            selection,
            work_deadline,
            SuccessorAdmission::Observe,
            action,
        )
    }

    pub(in crate::node_runtime) fn test_with_selected_peering_terminal<T>(
        &self,
        selection: PeeringSuccessorSelection,
        work_deadline: Instant,
        action: impl FnOnce(&PeeringSuccessorSection<'_>) -> T,
    ) -> Result<T, CompletePendingInspectionError> {
        self.with_selected_peering_successor(
            selection,
            work_deadline,
            SuccessorAdmission::FixtureTerminal,
            action,
        )
    }

    fn with_selected_peering_successor<T>(
        &self,
        selection: PeeringSuccessorSelection,
        work_deadline: Instant,
        admission: SuccessorAdmission,
        action: impl FnOnce(&PeeringSuccessorSection<'_>) -> T,
    ) -> Result<T, CompletePendingInspectionError> {
        let (pg_id, source, destination) = selection.subject();
        let route = self
            .route_admission
            .try_acquire_active()
            .ok_or(StoreError::MetadataCommandContention { context: OPERATION })?;
        let captured = self.runtime_route_snapshot();
        let config = &captured.config;
        let handler = self.connection_handler();
        handler
            .validate_active_admission(&route, OPERATION)
            .map_err(|_| mismatch(OPERATION))?;
        let installed = captured
            .peering_selection_route
            .as_ref()
            .ok_or_else(|| mismatch(OPERATION))?;
        let process = captured
            .process_incarnation
            .ok_or_else(|| mismatch(OPERATION))?;
        let configured = config
            .pg_routes
            .iter()
            .find(|route| route.pg_id == pg_id.get())
            .ok_or_else(|| mismatch(OPERATION))?;
        if !self.complete_log_operations
            || self.rpc_auth.is_none()
            || !Arc::ptr_eq(config, &handler.config)
            || config.cluster_epoch != destination
            || !config.admits_peering_restart_source(pg_id, source)
        {
            return Err(mismatch(OPERATION).into());
        }
        let (authority, cohort) = installed
            .require_cohort(configured, source)
            .ok_or_else(|| mismatch(OPERATION))?;
        let (selected_deadline, portable_cutoff) = selection
            .require_local_projection(authority, process, cohort)
            .map_err(|_| mismatch(OPERATION))?;
        let configured_fence = StorageNodeRouteFence::current(config, captured.route_map_lease);
        if configured_fence.valid_until_ms.is_none() {
            return Err(mismatch(OPERATION).into());
        }
        let fence = configured_fence.intersect_effect_fence(
            AdmittedRouteEffectFence::bind_portable(destination, portable_cutoff, portable_cutoff),
        )?;
        let start = Instant::now();
        let local_cutoff = fence
            .deadline()
            .ok_or_else(|| mismatch(OPERATION))?
            .local_valid_until_monotonic_ms();
        let deadline = selected_deadline.min(work_deadline).min(
            start
                .checked_add(Duration::from_millis(
                    local_cutoff.saturating_sub(crate::clock::monotonic_time_millis()),
                ))
                .unwrap_or(start),
        );
        let require_live = || {
            fence.require_valid_for(destination)?;
            if Instant::now() >= deadline {
                return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
            }
            Ok(())
        };
        require_live()?;
        let terminal_subject = if admission != SuccessorAdmission::Observe {
            // This unlocked peek cannot release anything. Drop the temporary
            // object PG guard before waiting on a lower local bucket PG.
            let pg = self._node.get_pg_until(pg_id.get(), deadline)?;
            let topology = self._node.pg_topology();
            let PeeringAbandonmentRestart::Successor(observed) = pg
                .inspect_peering_abandonment_restart(
                    config.node_id,
                    topology,
                    source,
                    destination,
                    deadline,
                    fence,
                )?
            else {
                return Err(mismatch(DURABLE_REPORT).into());
            };
            selection
                .require_report(observed, crate::clock::current_time_millis())
                .map_err(|_| mismatch(DURABLE_REPORT))?;
            if observed.phase() != PeeringSuccessorPhase::Applied {
                return Err(mismatch(DURABLE_REPORT).into());
            }
            let material =
                pg.capture_peering_successor_probes(topology, observed, deadline, fence)?;
            Some((material.bucket, source.pending().cluster_epoch()))
        } else {
            None
        };
        let lower_bucket = if let Some((bucket, epoch)) = &terminal_subject {
            let bucket_pg = self._node.bucket_metadata_pg_for(bucket).pg_id();
            let primary = installed
                .historical_primary(*epoch, bucket_pg)
                .ok_or_else(|| mismatch(OPERATION))?;
            if admission == SuccessorAdmission::ProvisionedLocalTerminal
                && primary != config.node_id
            {
                // The replica signer cannot issue frontend ProofRelease. Do
                // not accept a caller's client or widen its role to get there.
                return Err(mismatch(LOCAL_TERMINAL).into());
            }
            if primary == config.node_id && bucket_pg < pg_id {
                complete_peering_abandonment_primary_installation::before_lower_bucket_lock(
                    bucket_pg,
                );
                Some(self._node.get_pg_until(bucket_pg.get(), deadline)?)
            } else {
                None
            }
        } else {
            None
        };
        let section = handler
            .metadata_command_locks
            .acquire_until(config.node_id, pg_id, None, deadline)
            .map_err(|_| StoreError::MetadataCommandContention { context: OPERATION })?;
        let pg = self._node.get_pg_until(pg_id.get(), deadline)?;
        let current = self
            .runtime_route_state
            .read()
            .unwrap_or_else(|e| e.into_inner());
        if !Arc::ptr_eq(config, &current.config)
            || current.route_map_lease != captured.route_map_lease
            || current.process_incarnation != Some(process)
            || current
                .peering_selection_route
                .as_ref()
                .is_none_or(|candidate| !Arc::ptr_eq(candidate, installed))
        {
            return Err(mismatch(OPERATION).into());
        }
        // Validity-only runtime refreshes can proceed during the lock wait
        // but not after this exact comparison, through durable inspection.
        require_live()?;
        let PeeringAbandonmentRestart::Successor(report) = pg.inspect_peering_abandonment_restart(
            config.node_id,
            self._node.pg_topology(),
            source,
            destination,
            deadline,
            fence,
        )?
        else {
            return Err(mismatch(DURABLE_REPORT).into());
        };
        selection
            .require_report(report, crate::clock::current_time_millis())
            .map_err(|_| mismatch(DURABLE_REPORT))?;
        require_live()?;
        let result = action(&PeeringSuccessorSection {
            report,
            _section: &section,
            pg: &pg,
            handler: &handler,
            installed,
            startup_transport: current.peering_progress_transport.as_deref(),
            members: &configured.acting_set,
            authority,
            cohort,
            process,
            fence,
            deadline,
            portable: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: portable_cutoff.min(
                    StorageRpcOperationDeadline::from_instant(deadline)
                        .portable_wall_valid_until_ms,
                ),
            },
            terminal: terminal_subject.map(|(bucket, epoch)| PeeringRestartTerminalRoute {
                bucket,
                epoch,
                lower_bucket: lower_bucket.as_deref(),
            }),
        });
        drop(current);
        Ok(result)
    }
}
