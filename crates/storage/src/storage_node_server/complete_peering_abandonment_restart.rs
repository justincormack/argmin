// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate read of primary restart evidence. The current Peering projection
//! is not control-plane selection authority; no effect follows from this read.

use super::*;
use crate::control_plane::{
    ConfirmedPeeringMarkerCompletion, ConfirmedPeeringMarkerDeletion, ConfirmedPeeringRetirement,
    PeeringRetirementReceiptQuery,
};
use crate::control_plane::{NodePgHeartbeatObservation, PendingMetadataCommandRecovery};
use crate::node_runtime::pg_store::{CompletePendingInspectionError, PgStore};
use crate::node_runtime::PeeringAbandonmentRestart;
#[cfg(test)]
use crate::storage_rpc::complete_peering_finalizer_preparation as preparation;
#[cfg(test)]
use crate::storage_rpc::complete_peering_finalizer_retirement as finalizer_retirement;
use crate::storage_rpc::{
    complete_peering_abandonment_restart as wire,
    complete_peering_successor_handoff as successor_handoff, complete_settled_prefix,
};
use crate::types::AdmittedRouteEffectFence;

const OPERATION: &str = "Peering UploadPart abandonment restart inspection";
const RETIRE_RECEIPT: &str = "remove acknowledged Peering retirement receipt";
const DELETE_MARKER: &str = "complete authorized Peering removal marker deletion";
const CLEAR_COMPLETION: &str = "clear durable Peering marker completion receipt";

#[cfg(test)]
thread_local! {
    static LOSE_FINALIZER_RETIREMENT_REPLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
pub(super) fn test_lose_finalizer_retirement_reply(response: &StorageRpcFrame) -> bool {
    if response.kind != StorageRpcMessageKind::StagingPeeringFinalizerRetire
        || !LOSE_FINALIZER_RETIREMENT_REPLY.with(|slot| slot.replace(false))
    {
        return false;
    }
    let reply = crate::storage_rpc::decode_storage_rpc_response_payload(&response.payload)
        .expect("retirement response envelope")
        .expect("only a successful retirement response may be lost");
    assert!(reply.starts_with(b"PFTR"));
    true
}

#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_disconnect_after_finalizer_retirement() {
        LOSE_FINALIZER_RETIREMENT_REPLY.with(|slot| slot.set(true));
    }

    pub(in crate::node_runtime) fn test_apply_remote_finalizer_retirement(
        &self,
        prepared: &crate::control_plane_raft_host::PreparedPeeringFinalizerRetirement,
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        let admission = self
            .route_admission
            .try_acquire_active()
            .ok_or_else(successor_scope_mismatch)?;
        let handler = self.connection_handler();
        let session =
            StorageNodeSession::new(Arc::clone(&handler.read_handles), Arc::clone(&handler.node));
        handler.inspect_peering_abandonment_restart_inner(
            &session,
            &admission,
            prepared.test_view().0,
            InspectionKind::FinalizerRetirement,
            Some(RetirementAuthorization::Local(prepared)),
        )
    }

    /// Local preview of receiver admission; no signed reply or effect owner.
    pub(in crate::node_runtime) fn test_inspect_remote_finalizer_retirement(
        &self,
        payload: &[u8],
    ) -> Result<(), StorageRpcErrorResponse> {
        let admission = self
            .route_admission
            .try_acquire_active()
            .ok_or_else(successor_scope_mismatch)?;
        let handler = self.connection_handler();
        let session =
            StorageNodeSession::new(Arc::clone(&handler.read_handles), Arc::clone(&handler.node));
        let response = handler.inspect_peering_abandonment_restart(
            &session,
            &admission,
            payload,
            InspectionKind::FinalizerRetirement,
        )?;
        if !response.is_empty() {
            return Err(successor_scope_mismatch());
        }
        Ok(())
    }
}

/// This receiver-side scope binds the signed request to the held PG and
/// runtime-map guards. It cannot return the report, store, or either guard.
struct AdmittedSuccessorRead<'a> {
    handler: &'a StorageNodeConnectionHandler,
    admission: &'a StorageNodeRouteAdmissionPermit,
    section: &'a StorageNodeMetadataCommandGuard,
    pg: &'a PgStore,
    runtime: std::sync::RwLockReadGuard<'a, StorageNodeRuntimeRouteState>,
    request: successor_handoff::Request,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
}

#[cfg(test)]
pub(in crate::node_runtime) struct AdmittedRemoteFinalizerRetirement<'a> {
    scope: AdmittedSuccessorRead<'a>,
    request: finalizer_retirement::Request,
}

#[cfg(test)]
enum RetirementAuthorization<'a> {
    Local(&'a crate::control_plane_raft_host::PreparedPeeringFinalizerRetirement),
    Signed(&'a StorageRpcResponseSigningContext),
}

#[cfg(test)]
impl RetirementAuthorization<'_> {
    fn require(&self, payload: &[u8]) -> Result<Option<Instant>, StorageRpcErrorResponse> {
        match self {
            Self::Local(prepared) if prepared.test_view().0 == payload => {
                Ok(Some(prepared.test_view().1))
            }
            Self::Signed(auth) if auth.authorizes_finalizer_retirement(payload) => Ok(None),
            _ => Err(successor_scope_mismatch()),
        }
    }
}

#[cfg(test)]
impl AdmittedRemoteFinalizerRetirement<'_> {
    pub(in crate::node_runtime) fn sql_subject(
        &self,
        pg: &PgStore,
    ) -> Result<
        (
            finalizer_retirement::Request,
            &crate::PgTopology,
            Instant,
            AdmittedRouteEffectFence,
        ),
        StoreError,
    > {
        if !std::ptr::eq(self.scope.pg, pg) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        let deadline = self.scope.deadline;
        if Instant::now() >= deadline
            || crate::clock::current_time_millis()
                >= self
                    .scope
                    .request
                    .restart
                    .route()
                    .deadline
                    .portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
        }
        self.scope
            .require_live()
            .map_err(|_| StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            })?;
        Ok((
            self.request,
            self.scope.handler.node.pg_topology(),
            deadline,
            self.scope.fence,
        ))
    }

    pub(in crate::node_runtime) fn require_release_subject(
        &self,
        proof: &BucketWriteReservationProof,
    ) -> Result<(), StoreError> {
        let invalid = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        let target = self
            .scope
            .remote_finalizer_target(proof)
            .map_err(|_| invalid())?;
        if target != self.request.bucket_target {
            return Err(invalid());
        }
        self.request
            .require_release(proof, self.scope.handler.node.pg_topology())
            .map_err(|_| invalid())
    }
}

fn successor_scope_mismatch() -> StorageRpcErrorResponse {
    StorageRpcErrorResponse {
        code: StorageRpcErrorCode::StaleShardLocation,
        message: "Peering successor handoff requires its exact admitted route and durable slot"
            .into(),
    }
}

impl AdmittedSuccessorRead<'_> {
    fn require_live(&self) -> Result<(), StorageRpcErrorResponse> {
        self.handler
            .validate_active_admission(self.admission, OPERATION)?;
        let route = self.request.restart.route();
        if self.section.released
            || self.section.pg_id != route.pg
            || self.pg.pg_id() != route.pg.get()
            || !Arc::ptr_eq(
                &self.section.locks.state,
                &self.handler.metadata_command_locks.state,
            )
            || !Arc::ptr_eq(&self.runtime.config, &self.handler.config)
            || self.runtime.route_map_lease != self.handler.route_map_lease
            || self.runtime.process_incarnation != Some(self.request.process.get())
        {
            return Err(successor_scope_mismatch());
        }
        self.fence
            .require_valid_for(route.epoch)
            .map_err(store_error_response)?;
        if Instant::now() >= self.deadline {
            return Err(store_error_response(
                StoreError::OperationDeadlineExceeded { context: OPERATION },
            ));
        }
        Ok(())
    }

    fn confirm(self, _kind: InspectionKind) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        self.require_live()?;
        #[cfg(test)]
        if matches!(_kind, InspectionKind::AppliedCohort)
            && self.request.phase != crate::node_runtime::PeeringSuccessorPhase::Applied
        {
            return Err(successor_scope_mismatch());
        }
        let observed = self.inspect_matching_successor()?;
        let response = self
            .request
            .confirm(observed)
            .map_err(|_| successor_scope_mismatch())?;
        #[cfg(test)]
        if matches!(_kind, InspectionKind::AppliedCohort) {
            self.confirm_applied_cohort(observed)?;
        }
        self.require_live()?;
        Ok(response)
    }

    fn inspect_matching_successor(
        &self,
    ) -> Result<crate::node_runtime::PeeringAbandonmentSuccessorReport, StorageRpcErrorResponse>
    {
        let route = self.request.restart.route();
        let observed = self
            .pg
            .inspect_peering_abandonment_restart(
                route.node,
                self.handler.node.pg_topology(),
                self.request.restart.source(),
                route.epoch,
                self.deadline,
                self.fence,
            )
            .map_err(inspection_error)?;
        let PeeringAbandonmentRestart::Successor(observed) = observed else {
            return Err(successor_scope_mismatch());
        };
        self.request
            .require_report(observed)
            .map_err(|_| successor_scope_mismatch())?;
        Ok(observed)
    }

    #[cfg(test)]
    fn prepare_remote_finalizer(
        self,
        request: preparation::Request,
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        self.require_live()?;
        if request.applied != self.request
            || self.request.phase != crate::node_runtime::PeeringSuccessorPhase::Applied
        {
            return Err(successor_scope_mismatch());
        }
        let observed = self.inspect_matching_successor()?;
        let topology = self.handler.node.pg_topology();
        let (proof, target) = self.capture_remote_finalizer(observed)?;
        let response = request
            .encode_response(target, &proof, topology)
            .map_err(|_| successor_scope_mismatch())?;
        self.confirm_applied_cohort(observed)?;
        self.require_live()?;
        Ok(response)
    }

    #[cfg(test)]
    fn capture_remote_finalizer(
        &self,
        observed: crate::node_runtime::PeeringAbandonmentSuccessorReport,
    ) -> Result<(BucketWriteReservationProof, preparation::BucketTarget), StorageRpcErrorResponse>
    {
        let topology = self.handler.node.pg_topology();
        let proof = self
            .pg
            .capture_peering_finalizer_proof(topology, observed, self.deadline, self.fence)
            .map_err(inspection_error)?;
        let target = self.remote_finalizer_target(&proof)?;
        Ok((proof, target))
    }

    #[cfg(test)]
    fn remote_finalizer_target(
        &self,
        proof: &BucketWriteReservationProof,
    ) -> Result<preparation::BucketTarget, StorageRpcErrorResponse> {
        let pg = self
            .handler
            .node
            .bucket_metadata_pg_for(&proof.bucket)
            .pg_id();
        let installed = self
            .runtime
            .peering_selection_route
            .as_deref()
            .ok_or_else(successor_scope_mismatch)?;
        let node = installed
            .historical_primary(proof.cluster_epoch, pg)
            .ok_or_else(successor_scope_mismatch)?;
        let process = installed
            .process_incarnation(node)
            .and_then(std::num::NonZeroU64::new)
            .ok_or_else(successor_scope_mismatch)?;
        Ok(preparation::BucketTarget { node, process, pg })
    }

    /// Read-only preview. Do not emit PFTR: admission alone isn't a
    /// retirement, and an absent pending slot isn't a receipt.
    #[cfg(test)]
    fn inspect_remote_finalizer_retirement(
        self,
        request: finalizer_retirement::Request,
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        let require_live = || {
            if crate::clock::current_time_millis()
                >= self
                    .request
                    .restart
                    .route()
                    .deadline
                    .portable_wall_valid_until_ms
            {
                return Err(store_error_response(
                    StoreError::OperationDeadlineExceeded {
                        context: "inspect remote Peering finalizer retirement",
                    },
                ));
            }
            self.require_live()
        };
        require_live()?;
        if request.preparation.applied != self.request {
            return Err(successor_scope_mismatch());
        }
        let observed = self.inspect_matching_successor()?;
        let (proof, target) = self.capture_remote_finalizer(observed)?;
        if request.bucket_target != target {
            return Err(successor_scope_mismatch());
        }
        request
            .require_release(&proof, self.handler.node.pg_topology())
            .map_err(|_| successor_scope_mismatch())?;
        require_live()?;
        Ok(Vec::new())
    }

    #[cfg(test)]
    fn confirm_applied_cohort(
        &self,
        observed: crate::node_runtime::PeeringAbandonmentSuccessorReport,
    ) -> Result<(), StorageRpcErrorResponse> {
        use super::complete_peering_successor_admission::PeeringProgressRead;
        self.require_live()?;
        let config = &self.runtime.config;
        let transport =
            self.runtime
                .peering_progress_transport
                .as_deref()
                .ok_or(StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::UnsupportedOperation,
                    message: "no startup transport for Peering applied cohort".into(),
                })?;
        let installed = self
            .runtime
            .peering_selection_route
            .as_deref()
            .ok_or_else(successor_scope_mismatch)?;
        let route = self.request.restart.route();
        let configured = config
            .pg_routes
            .iter()
            .find(|r| r.pg_id == route.pg.get())
            .ok_or_else(successor_scope_mismatch)?;
        let members = &configured.acting_set;
        let topology = self.handler.node.pg_topology();
        let verifier = self
            .handler
            .rpc_auth
            .as_deref()
            .ok_or_else(successor_scope_mismatch)?;
        let clients = transport
            .bind_peering_progress(
                config,
                installed,
                self.request.process.get(),
                members,
                topology,
                verifier,
            )
            .map_err(store_error_response)?;
        let portable = crate::storage_rpc::StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: route.deadline.portable_wall_valid_until_ms.min(
                self.fence
                    .deadline()
                    .ok_or_else(successor_scope_mismatch)?
                    .portable_wall_valid_until_ms(),
            ),
        };
        PeeringProgressRead {
            pg: self.pg,
            topology,
            report: observed,
            authority: self.request.authority,
            cohort: self.request.cohort,
            fence: self.fence,
            deadline: self.deadline,
            portable,
        }
        .inspect_provisioned(members, &clients)
        .map_err(inspection_error)?;
        self.require_live()
    }
}

/// Only the local server can join exact authority confirmation with a live
/// route admission and the held metadata section for this store.
pub(in crate::node_runtime) struct PeeringReceiptRetirementAuthority<'a> {
    handler: &'a StorageNodeConnectionHandler,
    admission: &'a StorageNodeRouteAdmissionPermit,
    section: &'a StorageNodeMetadataCommandGuard,
    pg: &'a PgStore,
    confirmed: &'a ConfirmedPeeringRetirement,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
}

fn receipt_mismatch() -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch {
        operation: RETIRE_RECEIPT,
    }
}

impl PeeringReceiptRetirementAuthority<'_> {
    pub(in crate::node_runtime) fn require_effect(&self, pg: &PgStore) -> Result<(), StoreError> {
        let query = self.confirmed.receipt();
        self.handler
            .validate_active_admission(self.admission, RETIRE_RECEIPT)
            .map_err(|_| receipt_mismatch())?;
        if !std::ptr::eq(self.pg, pg)
            || self.section.pg_id != query.pg
            || pg.pg_id() != query.pg.get()
            || self.section.released
            || !Arc::ptr_eq(
                &self.section.locks.state,
                &self.handler.metadata_command_locks.state,
            )
        {
            return Err(receipt_mismatch());
        }
        if !self.confirmed.is_live() || Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: RETIRE_RECEIPT,
            });
        }
        self.fence
            .require_valid_for(self.handler.config.cluster_epoch)
    }

    pub(in crate::node_runtime) fn inputs(
        &self,
    ) -> (
        &crate::PgTopology,
        PeeringRetirementReceiptQuery,
        Instant,
        AdmittedRouteEffectFence,
    ) {
        (
            self.handler.node.pg_topology(),
            self.confirmed.receipt(),
            self.deadline,
            self.fence,
        )
    }
}

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum PeeringReceiptRetirementError {
    #[error(transparent)]
    Configuration(#[from] StorageNodeServerError),
    #[error(transparent)]
    Authority(#[from] crate::control_plane::ControlPlaneError),
    #[error("local Peering receipt retirement failed: {0:?}")]
    Local(StorageRpcErrorResponse),
}

/// Local mutation observation, not evidence that the authority may prune.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime) enum PeeringReceiptRemoval {
    Removed,
    ExactReplay,
}

/// Joined only by the local node, after the signed read, with the current
/// runtime config pinned and both PG locks held through transaction commit.
pub(in crate::node_runtime) struct PeeringMarkerDeletionAuthority<'a> {
    scope: PeeringMarkerEffectScope<'a>,
    confirmed: &'a ConfirmedPeeringMarkerDeletion,
}

pub(in crate::node_runtime) struct PeeringMarkerCompletionClearAuthority<'a> {
    scope: PeeringMarkerEffectScope<'a>,
    confirmed: &'a ConfirmedPeeringMarkerCompletion,
}

struct PeeringMarkerEffectScope<'a> {
    handler: &'a StorageNodeConnectionHandler,
    admission: &'a StorageNodeRouteAdmissionPermit,
    section: &'a StorageNodeMetadataCommandGuard,
    pg: &'a PgStore,
    operation: &'static str,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime) enum PeeringMarkerDeletion {
    Deleted,
    ExactReplay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime) enum PeeringMarkerCompletionClear {
    Cleared,
    /// No local effect remains. This is not independent proof of completion.
    AlreadyAbsent,
}

/// Restart inventory, not proof that the authority has committed anything.
/// Every following step must obtain fresh authority and re-read the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime) enum PeeringRetirementWork {
    RetirementReceipt(PeeringRetirementReceiptQuery),
    RemovalMarker(PeeringRetirementReceiptQuery),
    DeletionReceipt(PeeringRetirementReceiptQuery, [u8; 32]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime) enum PeeringRetirementResume {
    Idle,
    ReceiptRemoval(PeeringReceiptRemoval),
    MarkerDeletion(PeeringMarkerDeletion),
    CompletionClear(PeeringMarkerCompletionClear),
}

struct ObservedPeeringRetirementWork {
    work: PeeringRetirementWork,
    deadline: Instant,
    not_after_ms: u64,
}

const RESUME_RETIREMENT: &str = "resume local Peering retirement work";

fn retirement_resume_expired() -> PeeringReceiptRetirementError {
    PeeringReceiptRetirementError::Local(store_error_response(
        StoreError::OperationDeadlineExceeded {
            context: RESUME_RETIREMENT,
        },
    ))
}

fn marker_mismatch(operation: &'static str) -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch { operation }
}

impl PeeringMarkerDeletionAuthority<'_> {
    pub(in crate::node_runtime) fn require_effect(
        &self,
        pg: &PgStore,
    ) -> Result<(PeeringRetirementReceiptQuery, [u8; 32]), StoreError> {
        let query = self.confirmed.receipt();
        self.scope
            .require_effect(pg, query, self.confirmed.is_live())?;
        Ok((query, self.confirmed.prune_sha256()))
    }
}

impl PeeringMarkerCompletionClearAuthority<'_> {
    pub(in crate::node_runtime) fn require_effect(
        &self,
        pg: &PgStore,
    ) -> Result<(PeeringRetirementReceiptQuery, [u8; 32]), StoreError> {
        let subject = self.confirmed.subject();
        self.scope
            .require_effect(pg, subject.0, self.confirmed.is_live())?;
        Ok(subject)
    }
}

impl PeeringMarkerEffectScope<'_> {
    fn require_effect(
        &self,
        pg: &PgStore,
        query: PeeringRetirementReceiptQuery,
        live: bool,
    ) -> Result<(), StoreError> {
        self.handler
            .validate_active_admission(self.admission, self.operation)
            .map_err(|_| marker_mismatch(self.operation))?;
        if !std::ptr::eq(self.pg, pg)
            || self.section.pg_id != query.pg
            || self.section.released
            || pg.pg_id() != query.pg.get()
            || !Arc::ptr_eq(
                &self.section.locks.state,
                &self.handler.metadata_command_locks.state,
            )
        {
            return Err(marker_mismatch(self.operation));
        }
        if !live || Instant::now() >= self.deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: self.operation,
            });
        }
        self.fence
            .require_valid_for(self.handler.config.cluster_epoch)?;
        Ok(())
    }
}

#[cfg(test)]
impl StorageNodeServer {
    pub(in crate::node_runtime) fn test_discover_peering_retirement_work(
        &self,
        pg_id: PgId,
        deadline: Instant,
    ) -> Result<Option<PeeringRetirementWork>, PeeringReceiptRetirementError> {
        self.discover_peering_retirement_work(pg_id, deadline)
            .map(|selection| selection.map(|observed| observed.work))
    }
}

impl StorageNodeServer {
    /// Run at most one selected transition; the caller owns any later pass.
    /// No storage admission, runtime read guard, or PG lock spans the RPC.
    pub(super) fn resume_peering_retirement_once(
        &self,
        pg_id: PgId,
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<PeeringRetirementResume, PeeringReceiptRetirementError> {
        let now = Instant::now();
        let wall_now = crate::clock::current_time_millis();
        let not_after_ms = not_after_ms.min(wall_now.saturating_add(
            u64::try_from(deadline.saturating_duration_since(now).as_millis()).unwrap_or(u64::MAX),
        ));
        let wall_remaining = Duration::from_millis(not_after_ms.saturating_sub(wall_now));
        let deadline = deadline.min(now.checked_add(wall_remaining).unwrap_or(deadline));
        if now >= deadline || wall_remaining.is_zero() {
            return Err(retirement_resume_expired());
        }
        let Some(observed) = self.discover_peering_retirement_work(pg_id, deadline)? else {
            return Ok(PeeringRetirementResume::Idle);
        };
        // Keep the original local and portable bounds even if the runtime
        // route is refreshed after discovery. Neither form can renew the other.
        let deadline = observed.deadline;
        let not_after_ms = not_after_ms.min(observed.not_after_ms);
        if Instant::now() >= deadline || crate::clock::current_time_millis() >= not_after_ms {
            return Err(retirement_resume_expired());
        }
        match observed.work {
            PeeringRetirementWork::RetirementReceipt(query) => self
                .retire_peering_receipt_via_configured_authority(query, deadline, not_after_ms)
                .map(PeeringRetirementResume::ReceiptRemoval),
            PeeringRetirementWork::RemovalMarker(query) => self
                .delete_peering_marker_via_configured_authority(query, deadline, not_after_ms)
                .map(PeeringRetirementResume::MarkerDeletion),
            PeeringRetirementWork::DeletionReceipt(query, digest) => self
                .clear_peering_marker_completion_via_configured_authority(
                    query,
                    digest,
                    deadline,
                    not_after_ms,
                )
                .map(PeeringRetirementResume::CompletionClear),
        }
    }

    fn discover_peering_retirement_work(
        &self,
        pg_id: PgId,
        deadline: Instant,
    ) -> Result<Option<ObservedPeeringRetirementWork>, PeeringReceiptRetirementError> {
        const OP: &str = "discover local Peering retirement work";
        let mismatch =
            || PeeringReceiptRetirementError::Local(store_error_response(marker_mismatch(OP)));
        let expired = || {
            PeeringReceiptRetirementError::Local(store_error_response(
                StoreError::OperationDeadlineExceeded { context: OP },
            ))
        };
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let client = self
            .peering_retirement_reader
            .as_ref()
            .ok_or(StorageNodeServerError::PeeringRetirementReaderIdentityMismatch)?;
        let admission = self.route_admission.try_acquire_active().ok_or_else(|| {
            PeeringReceiptRetirementError::Local(store_error_response(
                StoreError::MetadataCommandContention { context: OP },
            ))
        })?;
        let route = self
            .runtime_route_state
            .try_read()
            .map_err(|_| mismatch())?
            .clone();
        let handler = self.connection_handler_from_route(route.clone());
        handler
            .validate_active_admission(&admission, OP)
            .map_err(PeeringReceiptRetirementError::Local)?;
        let config = &handler.config;
        require_peering_retirement_reader_identity(
            client,
            config.node_id,
            route.process_incarnation,
            self.rpc_auth.as_deref(),
        )?;
        if !handler.node.pg_topology().contains_pg(pg_id) {
            return Err(mismatch());
        }
        let fence = handler
            .bounded_historical_metadata_command_fence(config.cluster_epoch, pg_id)
            .map_err(PeeringReceiptRetirementError::Local)?;
        let effect = fence
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(config.cluster_epoch))
            .map_err(|error| PeeringReceiptRetirementError::Local(store_error_response(error)))?
            .deadline()
            .ok_or_else(mismatch)?;
        let now = Instant::now();
        let remaining = effect
            .local_valid_until_monotonic_ms()
            .saturating_sub(crate::clock::monotonic_time_millis());
        let not_after_ms = effect.portable_wall_valid_until_ms().min(
            crate::clock::current_time_millis().saturating_add(
                u64::try_from(deadline.saturating_duration_since(now).as_millis())
                    .unwrap_or(u64::MAX),
            ),
        );
        let deadline = deadline.min(
            now.checked_add(Duration::from_millis(remaining))
                .ok_or_else(expired)?,
        );
        let require_live = || {
            if Instant::now() >= deadline {
                return Err(expired());
            }
            fence
                .validate_rpc_at(
                    crate::clock::current_time_millis(),
                    crate::clock::monotonic_time_millis(),
                )
                .map_err(PeeringReceiptRetirementError::Local)
        };
        let pg = handler
            .node
            .get_pg_until(pg_id.get(), deadline)
            .map_err(|error| PeeringReceiptRetirementError::Local(store_error_response(error)))?;
        let current = self
            .runtime_route_state
            .try_read()
            .map_err(|_| mismatch())?;
        if !Arc::ptr_eq(&current.config, config)
            || current.process_incarnation != route.process_incarnation
            || current.route_map_lease != route.route_map_lease
        {
            return Err(mismatch());
        }
        require_live()?;
        let work = pg
            .discover_peering_retirement_work(config.node_id, config.cluster_epoch, deadline)
            .map_err(|error| PeeringReceiptRetirementError::Local(inspection_error(error)))?;
        require_live()?;
        Ok(work.map(|work| ObservedPeeringRetirementWork {
            work,
            deadline,
            not_after_ms,
        }))
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_resume_peering_retirement_once(
        &self,
        pg_id: PgId,
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<PeeringRetirementResume, PeeringReceiptRetirementError> {
        self.resume_peering_retirement_once(pg_id, deadline, not_after_ms)
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_read_peering_marker_completion(
        &self,
        query: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<ConfirmedPeeringMarkerCompletion, PeeringReceiptRetirementError> {
        self.read_peering_marker_completion(query, prune_sha256, deadline, not_after_ms)
    }
}

impl StorageNodeServer {
    fn read_peering_marker_completion(
        &self,
        query: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<ConfirmedPeeringMarkerCompletion, PeeringReceiptRetirementError> {
        let client = self
            .peering_retirement_reader
            .as_ref()
            .ok_or(StorageNodeServerError::PeeringRetirementReaderIdentityMismatch)?;
        let mismatch = || {
            PeeringReceiptRetirementError::Local(store_error_response(marker_mismatch(
                CLEAR_COMPLETION,
            )))
        };
        let route = || {
            self.runtime_route_state
                .try_read()
                .map(|runtime| runtime.clone())
                .map_err(|_| mismatch())
        };
        let before = route()?;
        require_peering_retirement_reader_identity(
            client,
            before.config.node_id,
            before.process_incarnation,
            self.rpc_auth.as_deref(),
        )?;
        // No PG lock or effect authority is acquired by this lookup.
        let confirmation = client.confirm_peering_marker_completion(
            query,
            prune_sha256,
            deadline,
            not_after_ms,
        )?;
        let after = route()?;
        let auth = self
            .rpc_auth
            .as_deref()
            .ok_or(StorageNodeServerError::PeeringRetirementReaderIdentityMismatch)?;
        require_peering_retirement_reader_identity(
            client,
            after.config.node_id,
            after.process_incarnation,
            Some(auth),
        )?;
        if !after.process_incarnation.is_some_and(|incarnation| {
            confirmation.matches_live_process(auth.cluster_id(), after.config.node_id, incarnation)
        }) {
            return Err(mismatch());
        }
        Ok(confirmation)
    }

    /// Only a new signed lookup using this storage process's configured reader
    /// can enter the marker effect. No admission spans the authority RPC.
    pub(in crate::node_runtime) fn delete_peering_marker_via_configured_authority(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<PeeringMarkerDeletion, PeeringReceiptRetirementError> {
        let client = self
            .peering_retirement_reader
            .as_ref()
            .ok_or(StorageNodeServerError::PeeringRetirementReaderIdentityMismatch)?;
        let runtime = self
            .runtime_route_state
            .try_read()
            .map_err(|_| {
                PeeringReceiptRetirementError::Local(store_error_response(marker_mismatch(
                    DELETE_MARKER,
                )))
            })?
            .clone();
        require_peering_retirement_reader_identity(
            client,
            runtime.config.node_id,
            runtime.process_incarnation,
            self.rpc_auth.as_deref(),
        )?;
        if query.source.reporting_node_id() != runtime.config.node_id {
            return Err(PeeringReceiptRetirementError::Local(store_error_response(
                marker_mismatch(DELETE_MARKER),
            )));
        }
        let confirmed = client.confirm_peering_marker_deletion(query, deadline, not_after_ms)?;
        self.consume_peering_marker_deletion(confirmed)
            .map_err(PeeringReceiptRetirementError::Local)
    }

    fn consume_peering_marker_deletion(
        &self,
        confirmed: ConfirmedPeeringMarkerDeletion,
    ) -> Result<PeeringMarkerDeletion, StorageRpcErrorResponse> {
        self.with_peering_marker_effect(
            confirmed.receipt(),
            confirmed.deadline(),
            confirmed.is_live(),
            DELETE_MARKER,
            |cluster, node, incarnation| confirmed.matches_process(cluster, node, incarnation),
            |scope| {
                scope
                    .pg
                    .complete_peering_marker_deletion(&PeeringMarkerDeletionAuthority {
                        scope,
                        confirmed: &confirmed,
                    })
                    .map_err(inspection_error)
            },
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_consume_peering_marker_deletion(
        &self,
        confirmed: ConfirmedPeeringMarkerDeletion,
    ) -> Result<PeeringMarkerDeletion, StorageRpcErrorResponse> {
        self.consume_peering_marker_deletion(confirmed)
    }

    /// Clear only the receipt confirmed by the configured authority, using
    /// a fresh route admission after the signed read has completed.
    pub(in crate::node_runtime) fn clear_peering_marker_completion_via_configured_authority(
        &self,
        query: PeeringRetirementReceiptQuery,
        prune_sha256: [u8; 32],
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<PeeringMarkerCompletionClear, PeeringReceiptRetirementError> {
        let confirmed =
            self.read_peering_marker_completion(query, prune_sha256, deadline, not_after_ms)?;
        self.consume_peering_marker_completion(confirmed)
            .map_err(PeeringReceiptRetirementError::Local)
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_consume_peering_marker_completion(
        &self,
        confirmed: ConfirmedPeeringMarkerCompletion,
    ) -> Result<PeeringMarkerCompletionClear, StorageRpcErrorResponse> {
        self.consume_peering_marker_completion(confirmed)
    }

    fn consume_peering_marker_completion(
        &self,
        confirmed: ConfirmedPeeringMarkerCompletion,
    ) -> Result<PeeringMarkerCompletionClear, StorageRpcErrorResponse> {
        self.with_peering_marker_effect(
            confirmed.subject().0,
            confirmed.deadline(),
            confirmed.is_live(),
            CLEAR_COMPLETION,
            |cluster, node, incarnation| confirmed.matches_process(cluster, node, incarnation),
            |scope| {
                scope
                    .pg
                    .clear_peering_marker_completion(&PeeringMarkerCompletionClearAuthority {
                        scope,
                        confirmed: &confirmed,
                    })
                    .map_err(inspection_error)
            },
        )
    }

    fn with_peering_marker_effect<T>(
        &self,
        query: PeeringRetirementReceiptQuery,
        confirmed_deadline: Instant,
        live: bool,
        operation: &'static str,
        matches_process: impl FnOnce(&str, NodeId, u64) -> bool,
        effect: impl FnOnce(PeeringMarkerEffectScope<'_>) -> Result<T, StorageRpcErrorResponse>,
    ) -> Result<T, StorageRpcErrorResponse> {
        let operation_expired =
            || store_error_response(StoreError::OperationDeadlineExceeded { context: operation });
        let mismatch = || store_error_response(marker_mismatch(operation));
        if !live {
            return Err(operation_expired());
        }
        // The authority exchange is complete; the effect belongs to the
        // reporter's current epoch, not the historical successor route.
        let admission = self.route_admission.try_acquire_active().ok_or_else(|| {
            store_error_response(StoreError::MetadataCommandContention { context: operation })
        })?;
        let runtime = self
            .runtime_route_state
            .try_read()
            .map_err(|_| mismatch())?
            .clone();
        let handler = self.connection_handler_from_route(runtime.clone());
        let config = &handler.config;
        let epoch = config.cluster_epoch;
        let auth = handler.rpc_auth.as_ref().ok_or_else(mismatch)?;
        let incarnation = runtime.process_incarnation.ok_or_else(mismatch)?;
        if !handler.node.pg_topology().contains_pg(query.pg)
            || epoch < query.successor.cluster_epoch()
            || !matches_process(auth.cluster_id(), config.node_id, incarnation)
        {
            return Err(mismatch());
        }
        let fence = handler
            .bounded_historical_metadata_command_fence(epoch, query.pg)?
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(epoch))
            .map_err(store_error_response)?;
        let now = Instant::now();
        let remaining = fence
            .deadline()
            .ok_or_else(mismatch)?
            .local_valid_until_monotonic_ms()
            .saturating_sub(crate::clock::monotonic_time_millis());
        let deadline = confirmed_deadline.min(
            now.checked_add(Duration::from_millis(remaining))
                .ok_or_else(operation_expired)?,
        );
        let section = handler.metadata_command_locks.acquire_until(
            config.node_id,
            query.pg,
            None,
            deadline,
        )?;
        let pg = handler
            .node
            .get_pg_until(query.pg.get(), deadline)
            .map_err(store_error_response)?;
        let current = self
            .runtime_route_state
            .try_read()
            .map_err(|_| mismatch())?;
        if !Arc::ptr_eq(&current.config, config)
            || current.process_incarnation != Some(incarnation)
            || current.route_map_lease != runtime.route_map_lease
        {
            return Err(mismatch());
        }
        effect(PeeringMarkerEffectScope {
            handler: &handler,
            admission: &admission,
            section: &section,
            pg: &pg,
            operation,
            fence,
            deadline,
        })
    }
}

impl StorageNodeServer {
    /// No external confirmation or per-operation client can enter this path.
    /// The authority RPC completes before any route or PG lock is taken.
    pub(in crate::node_runtime) fn retire_peering_receipt_via_configured_authority(
        &self,
        query: PeeringRetirementReceiptQuery,
        deadline: Instant,
        not_after_ms: u64,
    ) -> Result<PeeringReceiptRemoval, PeeringReceiptRetirementError> {
        let client = self
            .peering_retirement_reader
            .as_ref()
            .ok_or(StorageNodeServerError::PeeringRetirementReaderIdentityMismatch)?;
        let runtime = self.runtime_route_snapshot();
        require_peering_retirement_reader_identity(
            client,
            runtime.config.node_id,
            runtime.process_incarnation,
            self.rpc_auth.as_deref(),
        )?;
        if query.source.reporting_node_id() != runtime.config.node_id {
            return Err(PeeringReceiptRetirementError::Local(store_error_response(
                receipt_mismatch(),
            )));
        }
        let confirmed = client.confirm_peering_retirement(query, deadline, not_after_ms)?;
        self.retire_acknowledged_peering_receipt(confirmed)
            .map_err(PeeringReceiptRetirementError::Local)
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_configure_peering_retirement_reader(
        &mut self,
        client: crate::ControlPlaneStorageNodeClient,
    ) -> Result<(), StorageNodeServerError> {
        let runtime = self.runtime_route_snapshot();
        require_peering_retirement_reader_identity(
            &client,
            runtime.config.node_id,
            runtime.process_incarnation,
            self.rpc_auth.as_deref(),
        )?;
        assert!(
            self.peering_retirement_reader.is_none(),
            "cannot replace the configured reader"
        );
        self.peering_retirement_reader = Some(client);
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_consume_acknowledged_peering_receipt(
        &self,
        confirmed: ConfirmedPeeringRetirement,
    ) -> Result<PeeringReceiptRemoval, StorageRpcErrorResponse> {
        self.retire_acknowledged_peering_receipt(confirmed)
    }

    fn retire_acknowledged_peering_receipt(
        &self,
        confirmed: ConfirmedPeeringRetirement,
    ) -> Result<PeeringReceiptRemoval, StorageRpcErrorResponse> {
        if !confirmed.is_live() {
            return Err(store_error_response(
                StoreError::OperationDeadlineExceeded {
                    context: RETIRE_RECEIPT,
                },
            ));
        }
        // Never hold route or PG admission across the control-plane RPC.
        let admission = self.route_admission.try_acquire_active().ok_or_else(|| {
            store_error_response(StoreError::MetadataCommandContention {
                context: RETIRE_RECEIPT,
            })
        })?;
        let mismatch = || store_error_response(receipt_mismatch());
        let runtime = self
            .runtime_route_state
            .try_read()
            .map_err(|_| mismatch())?
            .clone();
        let handler = self.connection_handler_from_route(runtime.clone());
        let query = confirmed.receipt();
        let config = &handler.config;
        let epoch = config.cluster_epoch;
        let successor_epoch = query.successor.cluster_epoch();
        let reporter = query.source.reporting_node_id();
        let auth = handler.rpc_auth.as_ref().ok_or_else(mismatch)?;
        let incarnation = runtime.process_incarnation.ok_or_else(mismatch)?;
        if epoch < successor_epoch
            || reporter != config.node_id
            || !handler.node.pg_topology().contains_pg(query.pg)
            || !confirmed.matches_process(auth.cluster_id(), reporter, incarnation)
        {
            return Err(mismatch());
        }
        if epoch == successor_epoch {
            let old_epoch = query.source.pending().cluster_epoch();
            let incumbent = config
                .pg_routes
                .iter()
                .find(|route| route.pg_id == query.pg.get() && route.cluster_epoch == epoch)
                .ok_or_else(mismatch)?;
            let prior = config
                .historical_pg_routes
                .iter()
                .find(|route| route.pg_id == query.pg.get() && route.cluster_epoch == old_epoch)
                .ok_or_else(mismatch)?;
            if !(incumbent.state == PgState::Peering
                && incumbent.primary_node_id == reporter
                && incumbent.acting_set.contains(&reporter)
                && incumbent.metadata_transfer_destination_epoch.is_none()
                && prior.state == PgState::Active
                && prior.primary_node_id == reporter
                && prior.acting_set.contains(&reporter)
                && prior.acting_set.len() == incumbent.acting_set.len()
                && prior
                    .acting_set
                    .iter()
                    .all(|node| incumbent.acting_set.contains(node)))
            {
                return Err(mismatch());
            }
        }
        // On a later map, the signed acknowledgement and retained local
        // bridge bind the historical subject. The current route only bounds
        // local access; it need not still make this reporter the PG primary.
        let fence = handler
            .bounded_historical_metadata_command_fence(epoch, query.pg)?
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(epoch))
            .map_err(store_error_response)?;
        let now = Instant::now();
        let route_remaining_ms = fence
            .deadline()
            .ok_or_else(|| store_error_response(receipt_mismatch()))?
            .local_valid_until_monotonic_ms()
            .saturating_sub(crate::clock::monotonic_time_millis());
        let deadline = confirmed.deadline().min(
            now.checked_add(Duration::from_millis(route_remaining_ms))
                .unwrap_or(now),
        );
        let section = handler
            .metadata_command_locks
            .acquire_until(reporter, query.pg, None, deadline)?;
        let pg = handler
            .node
            .get_pg_until(query.pg.get(), deadline)
            .map_err(store_error_response)?;
        // Incarnation rotation also invalidates custody, even when the
        // runtime config itself does not change. Pin that publication only
        // after acquiring both PG locks and hold it through the commit.
        let current = self
            .runtime_route_state
            .try_read()
            .map_err(|_| store_error_response(receipt_mismatch()))?;
        if !Arc::ptr_eq(&current.config, config)
            || current.process_incarnation != runtime.process_incarnation
            || current.route_map_lease != runtime.route_map_lease
        {
            return Err(store_error_response(receipt_mismatch()));
        }
        pg.remove_confirmed_peering_retirement(&PeeringReceiptRetirementAuthority {
            handler: &handler,
            admission: &admission,
            section: &section,
            pg: &pg,
            confirmed: &confirmed,
            fence,
            deadline,
        })
        .map_err(inspection_error)
    }
}

#[derive(Clone, Copy)]
enum InspectionKind {
    Restart,
    SuccessorHandoff,
    #[cfg(test)]
    AppliedCohort,
    #[cfg(test)]
    FinalizerPreparation,
    #[cfg(test)]
    FinalizerRetirement,
    #[cfg(test)]
    Retirement,
}

fn inspection_error(error: CompletePendingInspectionError) -> StorageRpcErrorResponse {
    match error {
        CompletePendingInspectionError::Store(StoreError::MetadataCommandContention {
            context,
        }) => StorageRpcErrorResponse {
            code: StorageRpcErrorCode::ResourceExhausted,
            message: context.into(),
        },
        CompletePendingInspectionError::Store(error) => store_error_response(error),
        other => StorageRpcErrorResponse {
            code: StorageRpcErrorCode::Internal,
            message: other.to_string(),
        },
    }
}

impl StorageNodeProcessConfig {
    pub(super) fn admits_peering_restart_source(
        &self,
        pg: PgId,
        report: PendingMetadataCommandRecovery,
    ) -> bool {
        report.reporting_node_id() == self.node_id && self.admits_peering_restart_member(pg, report)
    }

    pub(super) fn admits_peering_restart_member(
        &self,
        pg: PgId,
        report: PendingMetadataCommandRecovery,
    ) -> bool {
        let source_epoch = report.pending().cluster_epoch();
        if source_epoch >= self.cluster_epoch
            || !self
                .pending_metadata_command_recoveries
                .contains(&(pg, report))
        {
            return false;
        }
        let Some(source) = self
            .historical_pg_routes
            .iter()
            .find(|route| route.pg_id == pg.get() && route.cluster_epoch == source_epoch)
        else {
            return false;
        };
        let Some(current) = self
            .pg_routes
            .iter()
            .find(|route| route.pg_id == pg.get() && route.cluster_epoch == self.cluster_epoch)
        else {
            return false;
        };
        source.acting_set.contains(&self.node_id)
            && peering_selection_route::peering_restart_route_matches(source, current, report)
    }
}

/// Owner-minted projection for the authenticated complete-log path.
/// The PG mutex spans both the ordinary and restart observations.
pub(in crate::node_runtime) struct PeeringRestartHeartbeatProjection<'a> {
    config: &'a StorageNodeProcessConfig,
    topology: &'a crate::PgTopology,
    fence: StorageNodeRouteFence,
    deadline: Instant,
    projected: std::cell::Cell<bool>,
    authority: PeeringRestartHeartbeatAuthority<'a>,
}

enum PeeringRestartHeartbeatAuthority<'a> {
    Installed {
        projection: Option<&'a peering_selection_route::InstalledPeeringSelectionRoute>,
        process: Option<u64>,
        heartbeat_incarnation: u64,
    },
    #[cfg(test)]
    Fixture,
}

impl PeeringRestartHeartbeatProjection<'_> {
    pub(in crate::node_runtime) fn project(
        &self,
        pg: &PgStore,
        observation: &mut NodePgHeartbeatObservation,
    ) -> Result<(), StoreError> {
        let destination = self.config.cluster_epoch;
        if observation.state != PgState::Peering {
            return Ok(());
        }
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "project Peering restart heartbeat from exact historical source",
        };
        // Unrelated complete-command Peering fixtures and startup slots still
        // use the ordinary observation. A source-bound projection only exists
        // while this config explicitly nominates a historical local source.
        let Some((_, source)) =
            self.config
                .pending_metadata_command_recoveries
                .iter()
                .find(|(pg, report)| {
                    *pg == observation.pg_id
                        && report.reporting_node_id() == self.config.node_id
                        && report.pending().cluster_epoch() < destination
                })
        else {
            return Ok(());
        };
        match &self.authority {
            PeeringRestartHeartbeatAuthority::Installed {
                projection,
                process,
                heartbeat_incarnation,
            } => {
                let route = self
                    .config
                    .pg_routes
                    .iter()
                    .find(|route| route.pg_id == observation.pg_id.get());
                if *heartbeat_incarnation == 0
                    || *process != Some(*heartbeat_incarnation)
                    || route
                        .zip(*projection)
                        .and_then(|(route, projection)| projection.require_cohort(route, *source))
                        .is_none()
                {
                    return Err(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "project Peering restart heartbeat without matching installed map and process",
                    });
                }
                self.projected.set(true);
            }
            #[cfg(test)]
            PeeringRestartHeartbeatAuthority::Fixture => {}
        }
        let Some(pending) = observation.pending_metadata_command else {
            // Reporting no pending command here would replace the authority's
            // historical anchor, both before reset and at the destination.
            // Slot absence does not prove retirement.
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "project Peering restart heartbeat with missing nominated slot",
            });
        };
        let has_destination_slot = pending.cluster_epoch() == destination;
        if observation.metadata_log_epoch != destination && !has_destination_slot {
            // Only the exact nominated identity can follow the ordinary
            // path; a crossed slot must not replace the authority's anchor.
            return if pending == source.pending() {
                Ok(())
            } else {
                Err(mismatch())
            };
        }
        if observation.metadata_log_epoch != destination
            || !has_destination_slot
            || !self
                .config
                .admits_peering_restart_source(observation.pg_id, *source)
            || self.fence.valid_until_ms.is_none()
        {
            return Err(mismatch());
        }
        let fence = self
            .fence
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(destination))?;
        let PeeringAbandonmentRestart::Successor(report) = pg
            .inspect_peering_abandonment_restart(
                self.config.node_id,
                self.topology,
                *source,
                destination,
                self.deadline,
                fence,
            )
            .map_err(|error| match error {
                CompletePendingInspectionError::Store(error) => error,
                other => StoreError::ShardScavengerScanIncomplete {
                    context: OPERATION,
                    errors: other.to_string(),
                },
            })?
        else {
            return Err(mismatch());
        };
        if report.pg() != observation.pg_id
            || observation.pending_metadata_command != Some(report.successor())
            || observation.metadata_proof != report.prefix()
        {
            return Err(mismatch());
        }
        self.projected.set(true);
        observation.pending_metadata_command = Some(report.source().pending());
        Ok(())
    }
}

impl StorageNodeServer {
    #[cfg(test)]
    pub(in crate::node_runtime) fn test_hold_peering_successor_section<T>(
        &self,
        pg: PgId,
        deadline: Instant,
        action: impl FnOnce() -> T,
    ) -> Result<T, StorageRpcErrorResponse> {
        let node = self.config_snapshot_arc().node_id;
        let _held = self
            .metadata_command_locks
            .acquire_until(node, pg, None, deadline)?;
        Ok(action())
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_peering_restart_heartbeat(
        &self,
        node_incarnation: u64,
        requested_lease_duration_ms: u64,
    ) -> Result<crate::control_plane::NodeHeartbeat, StorageNodeServerError> {
        self.build_peering_restart_heartbeat(
            node_incarnation,
            requested_lease_duration_ms,
            false,
            |_| {},
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_submit_peering_restart_heartbeat(
        &self,
        control_plane: &mut impl ControlPlaneHeartbeatSink,
        after_projection: impl FnOnce(&NodeHeartbeat),
    ) -> Result<HeartbeatLease, StorageNodeServerError> {
        Self::submit_built_heartbeat(
            control_plane,
            crate::clock::current_time_millis(),
            self.build_peering_restart_heartbeat(1, 1_000, false, after_projection),
        )
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn test_refresh_peering_restart_heartbeat(
        &self,
        control_plane: &mut impl ControlPlaneHeartbeatRuntimeMapSource,
    ) -> Result<StorageNodeControlPlaneRefresh, StorageNodeServerError> {
        let heartbeat =
            self.test_peering_restart_heartbeat(1, crate::control_plane::MAX_HEARTBEAT_LEASE_MS)?;
        self.refresh_control_plane_runtime_map_with_heartbeat(
            control_plane,
            heartbeat,
            crate::clock::current_time_millis(),
        )
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) fn control_plane_heartbeat_with_peering_restart_projection(
        &self,
        node_incarnation: u64,
        requested_lease_duration_ms: u64,
    ) -> Result<crate::control_plane::NodeHeartbeat, StorageNodeServerError> {
        self.build_peering_restart_heartbeat(
            node_incarnation,
            requested_lease_duration_ms,
            #[cfg(test)]
            true,
            #[cfg(test)]
            |_| {},
        )
    }

    #[allow(dead_code)] // The production startup still selects the current log.
    fn build_peering_restart_heartbeat(
        &self,
        node_incarnation: u64,
        requested_lease_duration_ms: u64,
        #[cfg(test)] fixture: bool,
        #[cfg(test)] after_projection: impl FnOnce(&NodeHeartbeat),
    ) -> Result<crate::control_plane::NodeHeartbeat, StorageNodeServerError> {
        let runtime = self.runtime_route_snapshot();
        let now = Instant::now();
        let authority = PeeringRestartHeartbeatAuthority::Installed {
            projection: runtime.peering_selection_route.as_deref(),
            process: runtime.process_incarnation,
            heartbeat_incarnation: node_incarnation,
        };
        #[cfg(test)]
        let authority = if fixture {
            PeeringRestartHeartbeatAuthority::Fixture
        } else {
            authority
        };
        let projection = PeeringRestartHeartbeatProjection {
            config: &runtime.config,
            topology: self._node.pg_topology(),
            fence: StorageNodeRouteFence::current(&runtime.config, runtime.route_map_lease),
            deadline: now
                .checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                .unwrap_or(now),
            projected: std::cell::Cell::new(false),
            authority,
        };
        let heartbeat = runtime.config.control_plane_heartbeat_projected(
            &self._node,
            node_incarnation,
            requested_lease_duration_ms,
            Some(&projection),
        )?;
        if projection.projected.get() {
            #[cfg(test)]
            after_projection(&heartbeat);
            projection.fence.validate_store_at(
                crate::clock::current_time_millis(),
                crate::clock::monotonic_time_millis(),
            )?;
            if Instant::now() >= projection.deadline {
                return Err(StoreError::OperationDeadlineExceeded {
                    context: "build Peering restart heartbeat",
                }
                .into());
            }
            let current = self.runtime_route_snapshot();
            let same_projection = match (
                &runtime.peering_selection_route,
                &current.peering_selection_route,
            ) {
                (Some(before), Some(after)) => Arc::ptr_eq(before, after),
                (None, None) => true,
                _ => false,
            };
            if !Arc::ptr_eq(&runtime.config, &current.config)
                || runtime.route_map_lease != current.route_map_lease
                || runtime.process_incarnation != current.process_incarnation
                || !same_projection
            {
                return Err(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "project Peering restart heartbeat across runtime-map replacement",
                }
                .into());
            }
        }
        Ok(heartbeat)
    }
}

impl StorageNodeConnectionHandler {
    pub(super) fn staging_peering_receipt_removal_inspect(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        use crate::storage_rpc::complete_peering_receipt_removal::Request;
        const OP: &str = "inspect durable Peering receipt removal";
        let result = (|| -> Result<Vec<u8>, StorageRpcErrorResponse> {
            let mismatch = || {
                store_error_response(StoreError::RouteCapabilitySubjectMismatch { operation: OP })
            };
            // Kind 210 is authenticated exclusively as the provisioned
            // receipt-reader service. This read needs neither the candidate
            // write selector nor a caller-held metadata section.
            if self.rpc_auth.is_none() || !session.metadata_command_guards.is_empty() {
                return Err(mismatch());
            }
            self.validate_active_admission(admission, OP)?;
            let request = Request::decode(payload).map_err(|error| StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: error.to_string(),
            })?;
            let route = request.route();
            let topology = self.node.pg_topology();
            if route.node != self.config.node_id
                || route.epoch != self.config.cluster_epoch
                || !topology.contains_pg(route.pg)
                || route.topology != complete_settled_prefix::topology_digest(topology)
                || (request.prune_sha256().is_none()
                    && !request.is_historical()
                    && !self.config.pg_routes.iter().any(|pg| {
                        pg.pg_id == route.pg.get()
                            && pg.cluster_epoch == route.epoch
                            && pg.state == PgState::Peering
                            && pg.primary_node_id == route.node
                            && pg.acting_set.contains(&route.node)
                    }))
            {
                return Err(mismatch());
            }
            // This positive read must not depend on the old pending report, a
            // still-pinned log prefix, or the historical selection projection.
            let fence = self.bounded_historical_metadata_command_fence(route.epoch, route.pg)?;
            let started = Instant::now();
            let remaining = fence
                .local_valid_until_monotonic_ms
                .ok_or_else(mismatch)?
                .saturating_sub(crate::clock::monotonic_time_millis());
            let deadline = route
                .deadline
                .local_deadline()
                .min(
                    started
                        .checked_add(Duration::from_millis(remaining))
                        .unwrap_or(started),
                )
                .min(started + storage_node_rpc_io_timeout(self.rpc_auth.as_deref()));
            let require_live = || {
                fence.validate_rpc_at(
                    crate::clock::current_time_millis(),
                    crate::clock::monotonic_time_millis(),
                )?;
                if Instant::now() >= deadline {
                    return Err(store_error_response(
                        StoreError::OperationDeadlineExceeded { context: OP },
                    ));
                }
                Ok(())
            };
            require_live()?;
            let _section = self
                .metadata_command_pg_guard_until(session, route.pg, Some(deadline))?
                .ok_or_else(mismatch)?;
            let pg = self
                .node
                .get_pg_until(route.pg.get(), deadline)
                .map_err(store_error_response)?;
            let current = self
                .runtime_route_source
                .try_read()
                .map_err(|_| mismatch())?;
            if !Arc::ptr_eq(&current.config, &self.config)
                || current.process_incarnation != Some(request.incarnation())
                || current.route_map_lease != self.route_map_lease
            {
                return Err(mismatch());
            }
            require_live()?;
            let proof = pg
                .inspect_peering_receipt_removal(request.query(), request.prune_sha256())
                .map_err(inspection_error)?;
            let response = request
                .respond(proof)
                .map_err(|error| StorageRpcErrorResponse {
                    code: StorageRpcErrorCode::Internal,
                    message: error.to_string(),
                })?;
            require_live()?;
            Ok(response)
        })();
        match result {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    pub(super) fn staging_peering_abandonment_restart_inspect(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        match self.inspect_peering_abandonment_restart(
            session,
            admission,
            payload,
            InspectionKind::Restart,
        ) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    pub(super) fn staging_peering_successor_handoff(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        match self.inspect_peering_abandonment_restart(
            session,
            admission,
            payload,
            InspectionKind::SuccessorHandoff,
        ) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    #[cfg(test)]
    pub(super) fn staging_peering_applied_cohort(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        if !self.complete_log_operations {
            return encode_storage_rpc_error_response(&StorageRpcErrorResponse {
                code: StorageRpcErrorCode::UnsupportedOperation,
                message: "Peering applied cohort inspection is not enabled".into(),
            });
        }
        match self.inspect_peering_abandonment_restart(
            session,
            admission,
            payload,
            InspectionKind::AppliedCohort,
        ) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    #[cfg(test)]
    pub(super) fn staging_peering_finalizer_prepare(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        match self.inspect_peering_abandonment_restart(
            session,
            admission,
            payload,
            InspectionKind::FinalizerPreparation,
        ) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    #[cfg(test)]
    pub(super) fn staging_peering_finalizer_retire(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
        auth: Option<&StorageRpcResponseSigningContext>,
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        let Some(auth) = auth else {
            return encode_storage_rpc_error_response(&successor_scope_mismatch());
        };
        match self.inspect_peering_abandonment_restart_inner(
            session,
            admission,
            payload,
            InspectionKind::FinalizerRetirement,
            Some(RetirementAuthorization::Signed(auth)),
        ) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    #[cfg(test)]
    pub(super) fn staging_peering_retirement_inspect(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
    ) -> Result<Vec<u8>, crate::storage_rpc::StorageRpcPayloadError> {
        match self.inspect_peering_abandonment_restart(
            session,
            admission,
            payload,
            InspectionKind::Retirement,
        ) {
            Ok(reply) => Ok(encode_storage_rpc_success_response(&reply)),
            Err(error) => encode_storage_rpc_error_response(&error),
        }
    }

    fn inspect_peering_abandonment_restart(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
        kind: InspectionKind,
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        self.inspect_peering_abandonment_restart_inner(
            session,
            admission,
            payload,
            kind,
            #[cfg(test)]
            None,
        )
    }

    fn inspect_peering_abandonment_restart_inner(
        &self,
        session: &StorageNodeSession,
        admission: &StorageNodeRouteAdmissionPermit,
        payload: &[u8],
        kind: InspectionKind,
        #[cfg(test)] authorization: Option<RetirementAuthorization<'_>>,
    ) -> Result<Vec<u8>, StorageRpcErrorResponse> {
        #[cfg(test)]
        let issuer_deadline = authorization
            .as_ref()
            .map(|authority| authority.require(payload))
            .transpose()?
            .flatten();
        #[cfg(any(test, feature = "test-hooks"))]
        let candidate_enabled = self.complete_log_operations;
        #[cfg(not(any(test, feature = "test-hooks")))]
        let candidate_enabled = false;
        #[cfg(test)]
        let retirement = matches!(kind, InspectionKind::Retirement);
        #[cfg(not(test))]
        let retirement = false;
        #[cfg(test)]
        if matches!(
            kind,
            InspectionKind::FinalizerPreparation | InspectionKind::FinalizerRetirement
        ) && !candidate_enabled
        {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::UnsupportedOperation,
                message: "Peering finalizer handoff is not enabled".into(),
            });
        }
        if !candidate_enabled
            && (retirement
                || !self
                    .rpc_auth
                    .as_ref()
                    .is_some_and(|auth| auth.has_peering_receipt_reader_credential()))
        {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::UnsupportedOperation,
                message: "Peering abandonment restart inspection is not enabled".into(),
            });
        }
        if self.rpc_auth.is_none() {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::UnsupportedOperation,
                message: "Peering abandonment restart inspection requires RPC authentication"
                    .into(),
            });
        }
        self.validate_active_admission(admission, OPERATION)?;
        if !session.metadata_command_guards.is_empty() {
            return Err(StorageRpcErrorResponse {
                code: StorageRpcErrorCode::MetadataCommandContention,
                message: "Peering abandonment restart inspection requires a standalone session"
                    .into(),
            });
        }
        let decode_error =
            |error: crate::storage_rpc::StorageRpcPayloadError| StorageRpcErrorResponse {
                code: StorageRpcErrorCode::PayloadDecode,
                message: error.to_string(),
            };
        #[cfg(test)]
        let mut finalizer_preparation = None;
        #[cfg(test)]
        let mut finalizer_retirement = None;
        let (request, handoff) = match kind {
            InspectionKind::Restart => {
                (wire::Request::decode(payload).map_err(decode_error)?, None)
            }
            InspectionKind::SuccessorHandoff => {
                let handoff = successor_handoff::Request::decode(payload).map_err(decode_error)?;
                (handoff.restart, Some(handoff))
            }
            #[cfg(test)]
            InspectionKind::AppliedCohort => {
                let handoff = successor_handoff::Request::decode(payload).map_err(decode_error)?;
                (handoff.restart, Some(handoff))
            }
            #[cfg(test)]
            InspectionKind::FinalizerPreparation => {
                let preparation = preparation::Request::decode(payload).map_err(decode_error)?;
                finalizer_preparation = Some(preparation);
                (preparation.applied.restart, Some(preparation.applied))
            }
            #[cfg(test)]
            InspectionKind::FinalizerRetirement => {
                let request =
                    finalizer_retirement::Request::decode(payload).map_err(decode_error)?;
                finalizer_retirement = Some(request);
                (
                    request.preparation.applied.restart,
                    Some(request.preparation.applied),
                )
            }
            #[cfg(test)]
            InspectionKind::Retirement => (
                crate::storage_rpc::complete_peering_retirement::Request::decode(payload)
                    .map_err(decode_error)?
                    .subject(),
                None,
            ),
        };
        let route = request.route();
        let report = request.source();
        let source_epoch = report.pending().cluster_epoch();
        let topology = self.node.pg_topology();
        let mismatch = || {
            StorageRpcErrorResponse {
            code: StorageRpcErrorCode::StaleShardLocation,
            message: "Peering abandonment restart inspection requires the exact report and unchanged current Peering primary projection".into(),
        }
        };
        if route.node != self.config.node_id
            || route.epoch != self.config.cluster_epoch
            || !topology.contains_pg(route.pg)
            || route.topology != complete_settled_prefix::topology_digest(topology)
        {
            return Err(mismatch());
        }
        self.validate_historical_active_pg_route_for_metadata_command_recovery(
            route.node,
            source_epoch,
            route.pg,
        )?;
        if !self.config.admits_peering_restart_source(route.pg, report) {
            return Err(mismatch());
        }
        // Ordinary restart reads require the same full-map provenance as
        // retirement reads. A persisted route config alone is insufficient.
        let selected_projection = if retirement || handoff.is_some() || !candidate_enabled {
            let current = self
                .runtime_route_source
                .try_read()
                .map_err(|_| mismatch())?;
            let projection = current
                .peering_selection_route
                .as_ref()
                .ok_or_else(mismatch)?;
            let configured = self
                .config
                .pg_routes
                .iter()
                .find(|entry| entry.pg_id == route.pg.get())
                .ok_or_else(mismatch)?;
            let cohort = projection.require_cohort(configured, report);
            if !Arc::ptr_eq(&current.config, &self.config)
                || current.route_map_lease != self.route_map_lease
                || cohort.is_none()
                || current.process_incarnation.is_none()
                || handoff.is_some_and(|handoff| {
                    cohort != Some((handoff.authority, handoff.cohort))
                        || projection.raft_term() != Some(handoff.term.get())
                        || current.process_incarnation != Some(handoff.process.get())
                })
            {
                return Err(mismatch());
            }
            Some((
                Arc::clone(projection),
                current.route_map_lease,
                current.process_incarnation,
            ))
        } else {
            None
        };

        let configured = self.bounded_historical_metadata_command_fence(route.epoch, route.pg)?;
        let cutoff = route.deadline.portable_wall_valid_until_ms;
        // This is already a conservative wire cutoff. Keep the local map
        // bound, but do not deduct the skew allowance again when forwarding
        // the request to the replica cohort.
        let fence = configured
            .intersect_effect_fence(AdmittedRouteEffectFence::unbounded(route.epoch))
            .and_then(|fence| {
                let local = fence
                    .deadline()
                    .ok_or(StoreError::OperationDeadlineExceeded { context: OPERATION })?;
                fence.constrain_forwarded_cutoff(cutoff, local.local_valid_until_monotonic_ms())
            })
            .map_err(store_error_response)?;
        let now = Instant::now();
        let local_cutoff = fence
            .deadline()
            .ok_or_else(mismatch)?
            .local_valid_until_monotonic_ms();
        let deadline = now
            .checked_add(Duration::from_millis(
                local_cutoff.saturating_sub(crate::clock::monotonic_time_millis()),
            ))
            .unwrap_or(now)
            .min(
                now.checked_add(storage_node_rpc_io_timeout(self.rpc_auth.as_deref()))
                    .unwrap_or(now),
            );
        #[cfg(test)]
        let deadline = issuer_deadline.map_or(deadline, |issuer| deadline.min(issuer));
        let require_live = || {
            fence.require_valid_for(route.epoch)?;
            if Instant::now() >= deadline {
                return Err(StoreError::OperationDeadlineExceeded { context: OPERATION });
            }
            Ok(())
        };
        require_live().map_err(store_error_response)?;
        let section = self
            .metadata_command_pg_guard_until(session, route.pg, Some(deadline))?
            .ok_or_else(mismatch)?;
        let pg = self
            .node
            .get_pg_until(route.pg.get(), deadline)
            .map_err(store_error_response)?;
        let pinned_route = if let Some((projection, lease, process)) = selected_projection {
            let current = self
                .runtime_route_source
                .try_read()
                .map_err(|_| mismatch())?;
            if !Arc::ptr_eq(&current.config, &self.config)
                || current.route_map_lease != lease
                || current.process_incarnation != process
                || current
                    .peering_selection_route
                    .as_ref()
                    .is_none_or(|installed| !Arc::ptr_eq(installed, &projection))
            {
                return Err(mismatch());
            }
            Some(current)
        } else {
            None
        };
        if let Some(request) = handoff {
            let admitted = AdmittedSuccessorRead {
                handler: self,
                admission,
                section: &section,
                pg: &pg,
                runtime: pinned_route.ok_or_else(successor_scope_mismatch)?,
                request,
                fence,
                deadline,
            };
            #[cfg(test)]
            if let Some(preparation) = finalizer_preparation {
                return admitted.prepare_remote_finalizer(preparation);
            }
            #[cfg(test)]
            if let Some(retirement) = finalizer_retirement {
                if authorization.is_some() {
                    if admitted.request != retirement.preparation.applied {
                        return Err(successor_scope_mismatch());
                    }
                    let authority = AdmittedRemoteFinalizerRetirement {
                        scope: admitted,
                        request: retirement,
                    };
                    let reply = retirement
                        .encode_confirmation()
                        .map_err(|_| successor_scope_mismatch())?;
                    pg.apply_admitted_remote_finalizer_retirement(&authority)
                        .map_err(|error| match error {
                            CompletePendingInspectionError::Store(
                                StoreError::RouteCapabilitySubjectMismatch { .. },
                            ) => successor_scope_mismatch(),
                            error => inspection_error(error),
                        })?;
                    authority.sql_subject(&pg).map_err(store_error_response)?;
                    return Ok(reply);
                }
                return admitted.inspect_remote_finalizer_retirement(retirement);
            }
            return admitted.confirm(kind);
        }
        require_live().map_err(store_error_response)?;
        #[cfg(test)]
        if retirement {
            let receipt = pg
                .inspect_peering_retirement(
                    route.node,
                    topology,
                    report,
                    route.epoch,
                    deadline,
                    fence,
                )
                .map_err(inspection_error)?;
            let response =
                crate::storage_rpc::complete_peering_retirement::Request::from_restart(request)
                    .respond(receipt)
                    .map_err(|error| StorageRpcErrorResponse {
                        code: StorageRpcErrorCode::Internal,
                        message: error.to_string(),
                    })?;
            require_live().map_err(store_error_response)?;
            return Ok(response);
        }
        let observed = pg
            .inspect_peering_abandonment_restart(
                route.node,
                topology,
                report,
                route.epoch,
                deadline,
                fence,
            )
            .map_err(inspection_error)?;
        let response =
            wire::encode_response(request, observed).map_err(|error| StorageRpcErrorResponse {
                code: StorageRpcErrorCode::Internal,
                message: error.to_string(),
            })?;
        require_live().map_err(store_error_response)?;
        Ok(response)
    }
}
