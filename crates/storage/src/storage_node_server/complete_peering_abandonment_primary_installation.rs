// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Local, test-gated installation. The remote candidate obtains selection
//! directly from the authenticated control plane, never from a frontend.

use super::*;
use crate::control_plane::{
    AuthorityIncarnation, ClusterControlSnapshot, PeeringAbandonmentDestination,
    PeeringPrimarySelectionLocalSubject, PeeringPrimarySelectionSubject,
    PendingMetadataCommandRecovery, PgMetadataProof,
};
use crate::node_runtime::pg_store::PgStore;
use crate::storage_rpc::{
    complete_peering_abandonment as wire, complete_settled_prefix, StorageRpcOperationDeadline,
};
use crate::types::AdmittedRouteEffectFence;

const OPERATION: &str = "admit Peering abandonment primary installation";

type BeforeLowerBucketLock = Box<dyn FnOnce(PgId)>;
thread_local! {
    static BEFORE_LOWER_BUCKET_LOCK: std::cell::RefCell<Option<BeforeLowerBucketLock>> =
        std::cell::RefCell::new(None);
}

pub(super) fn before_lower_bucket_lock(pg: PgId) {
    if let Some(hook) = BEFORE_LOWER_BUCKET_LOCK.with(|slot| slot.borrow_mut().take()) {
        hook(pg);
    }
}

struct PrimarySelection<'a> {
    request: &'a wire::Request<'a>,
    report: PendingMetadataCommandRecovery,
    tip: PgMetadataProof,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
    delivery_cutoff: StorageRpcOperationDeadline,
    signed_cohort: Option<SignedCohort<'a>>,
}

struct SignedCohort<'a> {
    authority: AuthorityIncarnation,
    digest: [u8; 32],
    primary_incarnation: u64,
    installed: &'a peering_selection_route::InstalledPeeringSelectionRoute,
}

/// Only this server owner can bind a selection to active route admission,
/// a fresh held PG section, and the exact local store.
pub(in crate::node_runtime) struct PeeringPrimaryWriteAuthority<'a> {
    handler: &'a StorageNodeConnectionHandler,
    route: &'a StorageNodeRouteAdmissionPermit,
    section: &'a StorageNodeMetadataCommandGuard,
    pg: &'a PgStore,
    lower_bucket: Option<&'a PgStore>,
    selection: PrimarySelection<'a>,
}

fn mismatch() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: OPERATION,
    }
}

pub(super) struct PeeringFinalizerRoute<'a> {
    pub(super) handler: &'a StorageNodeConnectionHandler,
    pub(super) object: &'a PgStore,
    pub(super) lower_bucket: Option<&'a PgStore>,
    pub(super) installed: &'a peering_selection_route::InstalledPeeringSelectionRoute,
    pub(super) destination: ClusterEpoch,
    pub(super) deadline: Instant,
}

impl PeeringPrimaryWriteAuthority<'_> {
    pub(in crate::node_runtime) fn test_prelocked_bucket(&self) -> Option<&PgStore> {
        self.lower_bucket
    }

    pub(in crate::node_runtime) fn release_historical_finalizer(
        &self,
        client: Option<&crate::node_runtime::clients::UnixStorageNodeClient>,
        release: &crate::node_runtime::pg_store::PeeringFinalizerRelease<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        self.require_effect(self.pg)?;
        if !release.matches_installation(self) {
            return Err(mismatch().into());
        }
        let signed = self.selection.signed_cohort.as_ref().ok_or_else(mismatch)?;
        PeeringFinalizerRoute {
            handler: self.handler,
            object: self.pg,
            lower_bucket: self.lower_bucket,
            installed: signed.installed,
            destination: self.selection.request.source.route.epoch,
            deadline: self.selection.deadline,
        }
        .send(client, release)
    }
}

impl PeeringFinalizerRoute<'_> {
    pub(super) fn send(
        &self,
        client: Option<&crate::node_runtime::clients::UnixStorageNodeClient>,
        release: &crate::node_runtime::pg_store::PeeringFinalizerRelease<'_>,
    ) -> Result<(), BucketSnapshotLoadError> {
        use crate::node_client::RetainedBucketWriteReservationNodeClient;
        let auth = self.handler.rpc_auth.as_ref().ok_or_else(mismatch)?;
        let pg = self.handler.node.bucket_metadata_pg_for(release.bucket());
        let primary = self
            .installed
            .historical_primary(release.epoch(), pg.pg_id())
            .ok_or_else(mismatch)?;
        if primary == self.handler.config.node_id {
            if client.is_some() {
                return Err(mismatch().into());
            }
            let deadline = release.local_deadline()?;
            if self.object.pg_id() == pg.get() {
                return release.send_local(self.object, pg, deadline);
            }
            if pg.get() < self.object.pg_id() {
                let store = self
                    .lower_bucket
                    .filter(|store| store.pg_id() == pg.get())
                    .ok_or_else(mismatch)?;
                return release.send_local(store, pg, deadline);
            }
            // Only a higher local PG can be acquired under the object lock.
            let store = self.handler.node.get_pg_until(pg.get(), deadline)?;
            return release.send_local(&store, pg, deadline);
        }
        let client = client.ok_or_else(mismatch)?;
        let endpoint = self.installed.endpoint(primary).ok_or_else(mismatch)?;
        if !client.matches_peering_finalizer_release(
            primary,
            self.destination,
            endpoint,
            self.handler.node.pg_topology(),
            auth,
        ) {
            return Err(mismatch().into());
        }
        let route = client.open_retained_bucket_write_reservation_route_until(
            pg,
            release.bucket(),
            self.deadline,
        )?;
        release.send(route.as_ref())
    }
}

impl PeeringPrimaryWriteAuthority<'_> {
    pub(in crate::node_runtime) fn signed_cohort(
        &self,
    ) -> Option<(&str, AuthorityIncarnation, [u8; 32])> {
        let cohort = self.selection.signed_cohort.as_ref()?;
        Some((
            self.handler.rpc_auth.as_ref()?.cluster_id(),
            cohort.authority,
            cohort.digest,
        ))
    }

    pub(in crate::node_runtime) fn require_replica_client(
        &self,
        recipient: NodeId,
        client: &crate::node_runtime::clients::UnixStorageNodeClient,
    ) -> Result<(), StoreError> {
        self.require_replica_member(recipient)?;
        let signed = self.selection.signed_cohort.as_ref().ok_or_else(mismatch)?;
        let auth = self.handler.rpc_auth.as_ref().ok_or_else(mismatch)?;
        let endpoint = signed.installed.endpoint(recipient).ok_or_else(mismatch)?;
        if !client.matches_peering_replica_delivery(
            recipient,
            self.selection.request.source.route.epoch,
            endpoint,
            self.handler.node.pg_topology(),
            (self.handler.config.node_id, signed.primary_incarnation),
            auth,
        ) {
            return Err(mismatch());
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn delivery_cutoff(&self) -> StorageRpcOperationDeadline {
        self.selection.delivery_cutoff
    }

    pub(in crate::node_runtime) fn require_replica_member(
        &self,
        node: NodeId,
    ) -> Result<(), StoreError> {
        let subject = self.selection.request.source.route;
        if node == subject.node || !self.require_replica_cohort()?.contains(&node) {
            return Err(mismatch());
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn require_replica_cohort(&self) -> Result<&[NodeId], StoreError> {
        self.require_effect(self.pg)?;
        let subject = self.selection.request.source.route;
        let route = self
            .handler
            .config
            .pg_routes
            .iter()
            .find(|route| route.pg_id == subject.pg.get())
            .ok_or_else(mismatch)?;
        Ok(&route.acting_set)
    }

    pub(in crate::node_runtime) fn require_effect(&self, pg: &PgStore) -> Result<(), StoreError> {
        let selection = &self.selection;
        let subject = selection.request.source.route;
        if !std::ptr::eq(pg, self.pg)
            || pg.pg_id() != subject.pg.get()
            || self.section.pg_id != subject.pg
            || self.section.released
            || !Arc::ptr_eq(
                &self.section.locks.state,
                &self.handler.metadata_command_locks.state,
            )
        {
            return Err(mismatch());
        }
        self.handler
            .validate_active_admission(self.route, OPERATION)
            .map_err(|_| mismatch())?;
        selection.fence.require_valid_for(subject.epoch)?;
        if Instant::now() >= selection.deadline {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn inputs(
        &self,
    ) -> (
        &wire::Request<'_>,
        &crate::PgTopology,
        PendingMetadataCommandRecovery,
        PgMetadataProof,
        Instant,
        AdmittedRouteEffectFence,
    ) {
        let selection = &self.selection;
        (
            selection.request,
            self.handler.node.pg_topology(),
            selection.report,
            selection.tip,
            selection.deadline,
            selection.fence,
        )
    }
}

impl StorageNodeConnectionHandler {
    fn select_peering_primary_installation<'a>(
        &self,
        current: &'a ClusterControlSnapshot,
        nomination: &'a PeeringAbandonmentDestination<'a>,
        request: &'a wire::Request<'a>,
        work_deadline: Instant,
    ) -> Result<PrimarySelection<'a>, StoreError> {
        let now = crate::clock::current_time_millis();
        let route = request.source.route;
        nomination
            .require_current(current, now)
            .map_err(|_| mismatch())?;
        let (report, tip, destination, lease) = nomination
            .require_source_member(route.node, route.pg, now)
            .map_err(|_| mismatch())?;
        let source = report.pending();
        let configured = self
            .config
            .pg_routes
            .iter()
            .find(|configured| configured.pg_id == route.pg.get())
            .ok_or_else(mismatch)?;
        let authority_route = current.pg_route(route.pg, now).map_err(|_| mismatch())?;
        // The actual selection is checked above. The transport candidate only
        // supports a locally installed projection that also agrees with it.
        if !self.complete_log_operations
            || self.rpc_auth.is_none()
            || route.node != self.config.node_id
            || report.reporting_node_id() != route.node
            || route.epoch != destination
            || route.epoch != self.config.cluster_epoch
            || route.topology != complete_settled_prefix::topology_digest(self.node.pg_topology())
            || !self.config.admits_peering_restart_source(route.pg, report)
            || authority_route.acting_set() != configured.acting_set.as_slice()
            || current.node(route.node).map(|node| node.endpoint())
                != self.config.socket_path.to_str()
            || source.cluster_epoch() != request.prefix.cluster_epoch
            || source.log_index() != request.source.source_index.get()
            || source.command_checksum() != request.source.source_checksum
            || source.command_sha256() != checksum::sha256::digest(request.source.source)
            || tip
                != PgMetadataProof::from_carriers(
                    request.prefix.applied_log_index,
                    request.prefix.applied_log_hash,
                    request.prefix.state_digest,
                )
        {
            return Err(mismatch());
        }
        let cutoff =
            route
                .deadline
                .portable_wall_valid_until_ms
                .min(lease.saturating_sub(
                    crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS,
                ));
        let fence = self
            .bounded_historical_metadata_command_fence(destination, route.pg)
            .map_err(|_| mismatch())?
            .intersect_effect_fence(AdmittedRouteEffectFence::bind_portable(
                destination,
                lease,
                cutoff,
            ))?;
        fence.require_valid_for(destination)?;
        let start = Instant::now();
        let local = fence
            .deadline()
            .ok_or_else(mismatch)?
            .local_valid_until_monotonic_ms();
        let deadline = start
            .checked_add(Duration::from_millis(
                local.saturating_sub(crate::clock::monotonic_time_millis()),
            ))
            .unwrap_or(start)
            .min(work_deadline);
        if start >= deadline {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        Ok(PrimarySelection {
            request,
            report,
            tip,
            fence,
            deadline,
            delivery_cutoff: StorageRpcOperationDeadline {
                portable_wall_valid_until_ms: cutoff.min(
                    StorageRpcOperationDeadline::from_instant(work_deadline)
                        .portable_wall_valid_until_ms,
                ),
            },
            signed_cohort: None,
        })
    }
}

impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_before_peering_lower_bucket_lock<T>(
        hook: impl FnOnce(PgId) + 'static,
        action: impl FnOnce() -> T,
    ) -> T {
        struct Reset(Option<BeforeLowerBucketLock>);
        impl Drop for Reset {
            fn drop(&mut self) {
                BEFORE_LOWER_BUCKET_LOCK.with(|slot| *slot.borrow_mut() = self.0.take());
            }
        }
        let _reset =
            Reset(BEFORE_LOWER_BUCKET_LOCK.with(|slot| slot.replace(Some(Box::new(hook)))));
        action()
    }

    pub(in crate::node_runtime) fn test_install_peering_selection_map(
        &self,
        map: &ClusterRuntimeMapSnapshot,
    ) -> Result<StorageNodeProcessConfig, StorageNodeServerError> {
        let config = StorageNodeProcessConfig::from_runtime_map_refresh(
            &self.config_snapshot(),
            map,
            self._node.cluster_map_history_reference_summary()?,
        )?;
        self.install_runtime_config_with_peer_map(config.clone(), Some(map))?;
        Ok(config)
    }

    pub(in crate::node_runtime) fn test_with_peering_primary_write_authority<T>(
        &self,
        current: &ClusterControlSnapshot,
        nomination: &PeeringAbandonmentDestination<'_>,
        request: &wire::Request<'_>,
        deadline: Instant,
        action: impl FnOnce(&PgStore, &PeeringPrimaryWriteAuthority<'_>) -> T,
    ) -> Result<T, StoreError> {
        let route = self
            .route_admission
            .try_acquire_active()
            .ok_or(StoreError::MetadataCommandContention { context: OPERATION })?;
        let handler = self.connection_handler();
        handler
            .validate_active_admission(&route, OPERATION)
            .map_err(|_| mismatch())?;
        let selection =
            handler.select_peering_primary_installation(current, nomination, request, deadline)?;
        let pg_id = request.source.route.pg;
        let section = handler
            .metadata_command_locks
            .acquire_until(handler.config.node_id, pg_id, None, selection.deadline)
            .map_err(|_| StoreError::MetadataCommandContention { context: OPERATION })?;
        let pg = self._node.get_pg_until(pg_id.get(), selection.deadline)?;
        nomination
            .require_current(current, crate::clock::current_time_millis())
            .map_err(|_| mismatch())?;
        let authority = PeeringPrimaryWriteAuthority {
            handler: &handler,
            route: &route,
            section: &section,
            pg: &pg,
            lower_bucket: None,
            selection,
        };
        authority.require_effect(&pg)?;
        Ok(action(&pg, &authority))
    }

    pub(in crate::node_runtime) fn test_with_authenticated_peering_primary_write_authority<T>(
        &self,
        client: &crate::ControlPlaneStorageNodeClient,
        request: &wire::Request<'_>,
        work_deadline: Instant,
        action: impl FnOnce(&PgStore, &PeeringPrimaryWriteAuthority<'_>) -> T,
    ) -> Result<T, StorageNodeServerError> {
        let subject = request.source.route;
        let captured = self.runtime_route_snapshot();
        let config = &captured.config;
        let installed = captured
            .peering_selection_route
            .as_ref()
            .ok_or_else(mismatch)?;
        let incarnation = captured.process_incarnation.ok_or_else(mismatch)?;
        let report = config
            .pending_metadata_command_recoveries
            .iter()
            .find(|(pg, _)| *pg == subject.pg)
            .map(|(_, report)| *report)
            .ok_or_else(mismatch)?;
        let configured = config
            .pg_routes
            .iter()
            .find(|route| route.pg_id == subject.pg.get())
            .ok_or_else(mismatch)?;
        let (authority_incarnation, cohort) = installed
            .require_cohort(configured, report)
            .ok_or_else(mismatch)?;
        let auth = self.rpc_auth.as_ref().ok_or_else(mismatch)?;
        if !self.complete_log_operations
            || subject.node != config.node_id
            || subject.epoch != config.cluster_epoch
            || subject.topology
                != complete_settled_prefix::topology_digest(self._node.pg_topology())
            || !config.admits_peering_restart_source(subject.pg, report)
        {
            return Err(mismatch().into());
        }
        let source = report.pending();
        if source.cluster_epoch() != request.prefix.cluster_epoch
            || source.log_index() != request.source.source_index.get()
            || source.command_checksum() != request.source.source_checksum
            || source.command_sha256() != checksum::sha256::digest(request.source.source)
        {
            return Err(mismatch().into());
        }
        let route_fence = StorageNodeRouteFence::current(config, captured.route_map_lease);
        route_fence.validate_store_at(
            crate::clock::current_time_millis(),
            crate::clock::monotonic_time_millis(),
        )?;
        let start = Instant::now();
        let lease_remaining = captured
            .route_map_lease
            .ok_or_else(mismatch)?
            .local_valid_until_monotonic_ms()
            .saturating_sub(crate::clock::monotonic_time_millis());
        let work_deadline = work_deadline.min(
            start
                .checked_add(Duration::from_millis(lease_remaining))
                .unwrap_or(start),
        );
        let cutoff = subject
            .deadline
            .portable_wall_valid_until_ms
            .min(route_fence.valid_until_ms.ok_or_else(mismatch)?)
            .min(
                StorageRpcOperationDeadline::from_instant(work_deadline)
                    .portable_wall_valid_until_ms,
            );
        // No local admission, PG lock, or route publication lock spans the
        // authority RPC. Re-enter against the very same installed snapshot.
        let selection = client.peering_primary_selection(
            PeeringPrimarySelectionSubject {
                pg: subject.pg,
                destination_epoch: subject.epoch,
                source,
                not_after_ms: cutoff,
            },
            work_deadline,
        )?;
        let validated = selection.require_local_subject(PeeringPrimarySelectionLocalSubject {
            cluster_id: auth.cluster_id(),
            authority: authority_incarnation,
            incarnation,
            pg: subject.pg,
            destination: subject.epoch,
            report,
            cohort,
        })?;
        let tip = validated.tip;
        let deadline = validated.deadline;
        if tip
            != PgMetadataProof::from_carriers(
                request.prefix.applied_log_index,
                request.prefix.applied_log_hash,
                request.prefix.state_digest,
            )
        {
            return Err(mismatch().into());
        }
        let route = self
            .route_admission
            .try_acquire_active()
            .ok_or(StoreError::MetadataCommandContention { context: OPERATION })?;
        let handler = self.connection_handler();
        handler
            .validate_active_admission(&route, OPERATION)
            .map_err(|_| mismatch())?;
        let bucket = PgStore::peering_reported_finalizer_bucket(
            self._node.pg_topology(),
            subject.pg,
            report,
            request.source.source,
        )?;
        let bucket_pg = self._node.bucket_metadata_pg_for(&bucket).pg_id();
        // Take a lower bucket store before either object lock. The exact
        // runtime projection is pinned and revalidated below, after the wait.
        let lower_bucket = if bucket_pg < subject.pg
            && installed.historical_primary(source.cluster_epoch(), bucket_pg)
                == Some(config.node_id)
        {
            before_lower_bucket_lock(bucket_pg);
            Some(self._node.get_pg_until(bucket_pg.get(), deadline)?)
        } else {
            None
        };
        let section = handler
            .metadata_command_locks
            .acquire_until(config.node_id, subject.pg, None, deadline)
            .map_err(|_| StoreError::MetadataCommandContention { context: OPERATION })?;
        let pg = self._node.get_pg_until(subject.pg.get(), deadline)?;
        let current = self
            .runtime_route_state
            .read()
            .unwrap_or_else(|e| e.into_inner());
        if !Arc::ptr_eq(&current.config, config)
            || !Arc::ptr_eq(&handler.config, config)
            || current.route_map_lease != captured.route_map_lease
            || current.process_incarnation != Some(incarnation)
            || current
                .peering_selection_route
                .as_ref()
                .is_none_or(|route| !Arc::ptr_eq(route, installed))
        {
            return Err(mismatch().into());
        }
        // Pin even validity-only refreshes (which do not drain active route
        // permits) until the effect and final transaction check have run.
        let fence = route_fence
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(subject.epoch))?;
        let authority = PeeringPrimaryWriteAuthority {
            handler: &handler,
            route: &route,
            section: &section,
            pg: &pg,
            lower_bucket: lower_bucket.as_deref(),
            selection: PrimarySelection {
                request,
                report,
                tip,
                fence,
                deadline,
                // Already bounded by the route/work cutoff in the signed
                // query and shortened for clock skew when verifying the reply.
                delivery_cutoff: StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: validated.portable_valid_until_ms,
                },
                signed_cohort: Some(SignedCohort {
                    authority: authority_incarnation,
                    digest: cohort,
                    primary_incarnation: incarnation,
                    installed,
                }),
            },
        };
        authority.require_effect(&pg)?;
        let result = action(&pg, &authority);
        drop(current);
        Ok(result)
    }
}
