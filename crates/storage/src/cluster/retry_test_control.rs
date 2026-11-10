// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::sync::OnceLock;

mod pending;
pub(super) use pending::observe_pending_put;
pub(crate) use pending::ObservedPendingPut;

/// Local work-counter controls only. They cannot supply an error, publication
/// knowledge, HTTP identity or operation/stage authority.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum DirectPutRetryWorkTestPoint {
    Observation,
    PendingDrain,
    PendingInstall,
    AbandonmentObservation,
    Contention,
    LoopCheck,
}
type Action = Arc<dyn Fn() + Send + Sync>;
type Controls = HashMap<(usize, DirectPutRetryWorkTestPoint), Option<Action>>;
static CONTROLS: OnceLock<Mutex<Controls>> = OnceLock::new();

pub struct DirectPutRetryWorkTestGuard {
    scope: usize,
    point: DirectPutRetryWorkTestPoint,
}
impl Drop for DirectPutRetryWorkTestGuard {
    fn drop(&mut self) {
        let removed = CONTROLS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&(self.scope, self.point));
        drop(removed);
    }
}
impl StorageCluster {
    pub(crate) fn reject_next_direct_put_pending_insert(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<(), ObjectPgActionError> {
        let pg_id = self.object_metadata_pg(bucket, key).pg_id();
        let primary = self
            .local_map
            .metadata_pg_primary_node(self.operation_epoch(), pg_id)?;
        primary
            .test_node()
            .get_pg(pg_id.get())?
            .test_reject_next_pending_insert_before_commit();
        Ok(())
    }

    #[must_use]
    pub fn test_limit_direct_put_retry_work(
        &self,
        point: DirectPutRetryWorkTestPoint,
    ) -> DirectPutRetryWorkTestGuard {
        self.install_retry_work_control(point, None)
    }
    #[must_use]
    pub fn test_limit_direct_put_retry_work_with_action(
        &self,
        point: DirectPutRetryWorkTestPoint,
        action: Action,
    ) -> DirectPutRetryWorkTestGuard {
        self.install_retry_work_control(point, Some(action))
    }
    fn install_retry_work_control(
        &self,
        point: DirectPutRetryWorkTestPoint,
        action: Option<Action>,
    ) -> DirectPutRetryWorkTestGuard {
        let scope = self.metadata_command_apply_test_hook_scope_id();
        let removed = CONTROLS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert((scope, point), action);
        assert!(removed.is_none(), "duplicate retry-work control");
        DirectPutRetryWorkTestGuard { scope, point }
    }
}

pub(super) fn limit_direct_put_retry_work(
    cluster: &StorageCluster,
    point: DirectPutRetryWorkTestPoint,
    budget: &mut RequestWorkBudget,
) {
    let action = CONTROLS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&(cluster.metadata_command_apply_test_hook_scope_id(), point))
        .cloned();
    if let Some(action) = action {
        budget.max_attempts = Some(budget.attempts);
        if let Some(action) = action {
            action();
        }
    }
}

/// Counter/deadline and barrier controls at actual write-workflow seams. A
/// callback sees no snapshot, semantic cause, publication token or HTTP context.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum PutWorkflowTestPoint {
    DirectBeforeBuild,
    DirectSnapshotLoaded,
    StreamBeforeBuild,
    StreamSnapshotLoaded,
    ObjectBeforeApply,
    ObjectBeforeConfirmation,
    ObjectBeforeAbandon,
    AbandonmentClassified,
}
pub(super) fn put_command_work_action(
    cluster: &StorageCluster,
    command: &MetadataCommandEnvelope,
    point: PutWorkflowTestPoint,
) -> bool {
    if !matches!(
        command.payload(),
        MetadataCommandPayload::CommitDirectPutObject(_)
    ) {
        return false;
    }
    put_workflow_action(cluster, point)
}

type WorkflowAction = Arc<dyn Fn() -> bool + Send + Sync>;
type WorkflowControls = HashMap<(usize, PutWorkflowTestPoint), WorkflowAction>;
static WORKFLOW_CONTROLS: OnceLock<Mutex<WorkflowControls>> = OnceLock::new();
pub struct PutWorkflowTestGuard {
    scope: usize,
    point: PutWorkflowTestPoint,
}
impl Drop for PutWorkflowTestGuard {
    fn drop(&mut self) {
        let removed = WORKFLOW_CONTROLS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&(self.scope, self.point));
        drop(removed);
    }
}
impl StorageCluster {
    #[must_use]
    pub fn test_put_workflow_action(
        &self,
        point: PutWorkflowTestPoint,
        action: WorkflowAction,
    ) -> PutWorkflowTestGuard {
        let scope = self.metadata_command_apply_test_hook_scope_id();
        let removed = WORKFLOW_CONTROLS
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert((scope, point), action);
        assert!(removed.is_none(), "duplicate write-workflow control");
        PutWorkflowTestGuard { scope, point }
    }
}
pub(super) fn put_workflow_action(cluster: &StorageCluster, point: PutWorkflowTestPoint) -> bool {
    let action = WORKFLOW_CONTROLS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&(cluster.metadata_command_apply_test_hook_scope_id(), point))
        .cloned();
    action.is_some_and(|action| action())
}

#[derive(Clone)]
struct ObservedCandidate {
    payload: crate::TestObjectPayloadSnapshot,
    reservation: SessionId,
}
struct CandidateObservation {
    bucket: BucketName,
    key: ObjectKey,
    candidate: Option<ObservedCandidate>,
}
type CandidateControls = HashMap<usize, std::sync::Weak<Mutex<CandidateObservation>>>;
static CANDIDATES: OnceLock<Mutex<CandidateControls>> = OnceLock::new();

/// Read-only receipt for an actual candidate. It retains copied identities,
/// never a request, publication/recovery grant, write reservation or admission.
pub(crate) struct ObservedDirectPutAttempt {
    cluster: Arc<StorageCluster>,
    scope: usize,
    observation: Arc<Mutex<CandidateObservation>>,
}
impl Drop for ObservedDirectPutAttempt {
    fn drop(&mut self) {
        let removed = CANDIDATES
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.scope);
        drop(removed);
    }
}
impl ObservedDirectPutAttempt {
    pub(crate) fn new(cluster: Arc<StorageCluster>, bucket: BucketName, key: ObjectKey) -> Self {
        let scope = cluster.metadata_command_apply_test_hook_scope_id();
        let observation = Arc::new(Mutex::new(CandidateObservation {
            bucket,
            key,
            candidate: None,
        }));
        let removed = CANDIDATES
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(scope, Arc::downgrade(&observation));
        assert!(
            removed.is_none(),
            "duplicate direct PUT candidate observation"
        );
        Self {
            cluster,
            scope,
            observation,
        }
    }
    fn candidate(&self) -> Result<(BucketName, ObjectKey, ObservedCandidate), ObjectPgActionError> {
        let observation = self.observation.lock().unwrap_or_else(|p| p.into_inner());
        observation
            .candidate
            .clone()
            .map(|candidate| {
                (
                    observation.bucket.clone(),
                    observation.key.clone(),
                    candidate,
                )
            })
            .ok_or_else(|| ObjectPgActionError::InvalidRequest {
                reason: "no actual direct PUT candidate observed".to_string(),
            })
    }
    pub(crate) fn staging_observed(&self) -> Result<bool, ObjectPgActionError> {
        let (_, _, candidate) = self.candidate()?;
        Ok(!self
            .cluster
            .test_object_payload_snapshot_is_fully_absent(&candidate.payload)?)
    }
    pub(crate) fn caller_resources_cleaned(&self) -> Result<bool, ObjectPgActionError> {
        let (bucket, key, candidate) = self.candidate()?;
        if !self
            .cluster
            .test_object_payload_snapshot_is_fully_absent(&candidate.payload)?
        {
            return Ok(false);
        }
        let object_pg_id = self.cluster.object_metadata_pg(&bucket, &key).pg_id();
        for node in self
            .cluster
            .local_map
            .metadata_pg_acting_nodes(self.cluster.operation_epoch(), object_pg_id)?
        {
            let pg = node.test_node().get_pg(object_pg_id.get())?;
            match crate::traits::PgMetadataStore::get_object_generation_reservation(
                &*pg,
                &bucket,
                &key,
                &candidate.reservation,
            ) {
                Err(MetadataError::ObjectGenerationReservationNotFound { .. }) => {}
                Ok(_) => return Ok(false),
                Err(error) => return Err(error.into()),
            }
        }
        let bucket_pg_id = self.cluster.bucket_metadata_pg(&bucket).pg_id();
        for node in self
            .cluster
            .local_map
            .metadata_pg_acting_nodes(self.cluster.operation_epoch(), bucket_pg_id)?
        {
            let pg = node.test_node().get_pg(bucket_pg_id.get())?;
            if !crate::traits::PgMetadataStore::durable_bucket_write_reservations(&*pg, &bucket)?
                .is_empty()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}
pub(super) fn observe_direct_put_candidate(
    cluster: &StorageCluster,
    req: &CommitDirectPutObjectReq,
    version_id: VersionId,
) {
    let observation = CANDIDATES
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(&cluster.metadata_command_apply_test_hook_scope_id())
        .cloned();
    let Some(observation) = observation.and_then(|observation| observation.upgrade()) else {
        return;
    };
    let mut observation = observation.lock().unwrap_or_else(|p| p.into_inner());
    if observation.bucket != req.bucket
        || observation.key != req.key
        || observation.candidate.is_some()
    {
        return;
    }
    let segment = ObjectSegmentRecord {
        bucket: req.bucket.clone(),
        key: req.key.clone(),
        version_id,
        segment_index: req.segment_index,
        size: req.size,
        segment_crc64: req.segment_crc64,
        segment_okh: req.segment_okh,
        segment_vid: req.segment_vid,
        data_pg_id: req.data_pg_id,
        placement_cluster_epoch: cluster.operation_epoch(),
        ec_k: req.ec.k,
        ec_m: req.ec.m,
        shard_integrity: None,
    };
    observation.candidate = Some(ObservedCandidate {
        payload: crate::TestObjectPayloadSnapshot::new(
            vec![segment],
            req.encryption.payload_codec(),
            Some(req.generation_id),
        ),
        reservation: req.generation_reservation_id.clone(),
    });
}

/// Only an actually observed terminal command is retained. Logical test callers
/// cannot provide or manufacture an envelope, recovery grant or physical ID.
pub(crate) struct HeldDirectPutTerminal {
    cluster: Arc<StorageCluster>,
    hook: Option<request_ops::MetadataCommandTerminalSlotRemovalTestHookGuard>,
    command: Arc<Mutex<Option<MetadataCommandEnvelope>>>,
}
impl HeldDirectPutTerminal {
    pub(crate) fn new(cluster: Arc<StorageCluster>, bucket: BucketName, key: ObjectKey) -> Self {
        let command = Arc::new(Mutex::new(None));
        let observed = Arc::clone(&command);
        let hook = cluster.test_install_scoped_metadata_command_terminal_slot_removal_hook(Arc::new(move |candidate| {
            if !matches!(candidate.payload(), MetadataCommandPayload::CommitDirectPutObject(commit) if commit.object.bucket == bucket && commit.object.key == key) { return false; }
            let mut observed = observed.lock().unwrap_or_else(|p| p.into_inner());
            if observed.is_none() { *observed = Some(candidate.clone()); }
            true
        }));
        Self {
            cluster,
            hook: Some(hook),
            command,
        }
    }
    pub(crate) fn settle(mut self) -> Result<(), ObjectPgActionError> {
        drop(self.hook.take());
        let command = self
            .command
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .ok_or_else(|| ObjectPgActionError::InvalidRequest {
                reason: "terminal control did not observe a command".to_string(),
            })?;
        match self
            .cluster
            .drain_pending_metadata_command_with_authorized_recovery_source(
                command.id().pg_id(),
                &command,
                &command,
                &self.cluster,
            )? {
            PendingMetadataCommandOutcome::Applied => Ok(()),
            _ => Err(ObjectPgActionError::InvalidRequest {
                reason: "observed terminal command did not settle".to_string(),
            }),
        }
    }
}
