// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

/// Keep failed rollback of an acknowledged prefix distinct until its owner
/// decides whether releasing the generation is safe. `Write` does not prove
/// absence of delayed/ambiguous writes; durable write windows remain separate.
#[derive(Debug)]
enum PayloadShardWriteError<E> {
    Write(E),
    CleanupIncomplete(E),
}

impl<E> PayloadShardWriteError<E> {
    fn map<F>(self, map: impl FnOnce(E) -> F) -> PayloadShardWriteError<F> {
        match self {
            Self::Write(error) => PayloadShardWriteError::Write(map(error)),
            Self::CleanupIncomplete(error) => PayloadShardWriteError::CleanupIncomplete(map(error)),
        }
    }

    fn into_source(self) -> E {
        match self {
            Self::Write(error) | Self::CleanupIncomplete(error) => error,
        }
    }
}

impl<E: From<StoreError>> From<StoreError> for PayloadShardWriteError<E> {
    fn from(error: StoreError) -> Self {
        Self::Write(E::from(error))
    }
}

fn object_version_allocator_command_contention(error: &ObjectPgActionError) -> bool {
    matches!(
        error,
        ObjectPgActionError::Store(error)
            if request_ops::store_error_is_command_contention_or_deadline(error)
    )
}

fn direct_put_uninstalled_pending_drain_error(
    error: ObjectPgActionError,
) -> ObjectPgActionError {
    pending_object_metadata_convergence_as_contention(
        error,
        "direct PUT blocked by pending command convergence",
    )
}

fn unrelated_pending_object_metadata_drain_error(
    error: ObjectPgActionError,
) -> ObjectPgActionError {
    pending_object_metadata_convergence_as_contention(
        error,
        "request blocked by unrelated object metadata command convergence",
    )
}

fn pending_object_metadata_convergence_as_contention(
    error: ObjectPgActionError,
    context: &'static str,
) -> ObjectPgActionError {
    match error {
        ObjectPgActionError::Store(
            StoreError::MetadataCommandOutcomeUnconfirmed { .. }
            | StoreError::MetadataCommandIrrevocableConvergencePending { .. }
            | StoreError::MetadataCommandDependencyConvergencePending { .. },
        ) => ObjectPgActionError::Store(StoreError::MetadataCommandContention { context }),
        error => error,
    }
}

fn metadata_command_irreversible_resolution(
    error: &ObjectPgActionError,
) -> Option<MetadataCommandRecoveryResolution> {
    match error {
        ObjectPgActionError::Store(StoreError::MetadataCommandOutcomeUnconfirmed { .. }) => {
            Some(MetadataCommandRecoveryResolution::OutcomeUnconfirmed)
        }
        ObjectPgActionError::Store(
            StoreError::MetadataCommandIrrevocableConvergencePending { .. },
        ) => Some(MetadataCommandRecoveryResolution::IrrevocableConvergencePending),
        _ => None,
    }
}

fn metadata_command_recovery_resolution_error(
    command: &MetadataCommandEnvelope,
    resolution: MetadataCommandRecoveryResolution,
) -> Option<ObjectPgActionError> {
    let id = command.id();
    let error = match resolution {
        MetadataCommandRecoveryResolution::Outcome(_) => return None,
        MetadataCommandRecoveryResolution::OutcomeUnconfirmed => {
            StoreError::MetadataCommandOutcomeUnconfirmed {
                pg_id: id.pg_id().get(),
                cluster_epoch: id.cluster_epoch(),
                log_index: id.log_index().get(),
            }
        }
        MetadataCommandRecoveryResolution::IrrevocableConvergencePending => {
            StoreError::MetadataCommandIrrevocableConvergencePending {
                pg_id: id.pg_id().get(),
                cluster_epoch: id.cluster_epoch(),
                log_index: id.log_index().get(),
            }
        }
    };
    Some(ObjectPgActionError::Store(error))
}

#[derive(Debug)]
enum PendingObjectMetadataCommandCompletion {
    Applied,
    PublishedPendingRecovery,
    Abandoned,
    TerminalCleanupPending { applied: bool },
    RetryPartialExactConflict(Box<MetadataCommandEnvelope>),
}

impl PendingObjectMetadataCommandCompletion {
    fn into_outcome(self) -> PendingMetadataCommandOutcome {
        match self {
            Self::Applied => PendingMetadataCommandOutcome::Applied,
            Self::PublishedPendingRecovery => {
                PendingMetadataCommandOutcome::PublishedPendingRecovery
            }
            Self::Abandoned => PendingMetadataCommandOutcome::Abandoned,
            Self::TerminalCleanupPending { applied } => {
                PendingMetadataCommandOutcome::TerminalCleanupPending { applied }
            }
            Self::RetryPartialExactConflict(_) => {
                PendingMetadataCommandOutcome::RetryPartialExactConflict
            }
        }
    }
}

fn metadata_command_apply_failure_is_definitive_terminal_stream_outcome(
    command: &MetadataCommandEnvelope,
    failure: &request_ops::MetadataCommandApplyFailure,
) -> bool {
    if !failure.progress.is_abortable()
        || failure.applied_nodes != 0
        || failure.may_have_applied
    {
        return false;
    }
    match &failure.source {
        BucketSnapshotLoadError::Metadata(MetadataError::NoSuchUpload { upload_id }) => command
            .payload()
            .stream_upload_no_such_upload_subject()
            .is_some_and(|(_, expected_upload_id)| expected_upload_id.as_str() == upload_id),
        BucketSnapshotLoadError::Metadata(MetadataError::StreamSessionNotFound {
            session_id,
        }) => command
            .payload()
            .stream_upload_terminal_session_subject()
            .is_some_and(|(expected_session_id, _)| expected_session_id.as_str() == session_id),
        BucketSnapshotLoadError::Metadata(MetadataError::StreamSessionNotInProgress { .. }) => {
            command
                .payload()
                .stream_upload_terminal_session_subject()
                .is_some()
        }
        _ => false,
    }
}

#[cfg(test)]
pub(in crate::cluster) type TerminalStreamApplyFailureTestHook = Arc<
    dyn Fn(&MetadataCommandEnvelope, &mut request_ops::MetadataCommandApplyFailure) + Send + Sync,
>;

#[cfg(test)]
static TERMINAL_STREAM_APPLY_FAILURE_TEST_HOOKS: std::sync::OnceLock<
    Mutex<HashMap<usize, TerminalStreamApplyFailureTestHook>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
pub(in crate::cluster) struct TerminalStreamApplyFailureTestHookGuard {
    scope_id: usize,
}

#[cfg(test)]
impl Drop for TerminalStreamApplyFailureTestHookGuard {
    fn drop(&mut self) {
        TERMINAL_STREAM_APPLY_FAILURE_TEST_HOOKS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.scope_id);
    }
}

#[cfg(test)]
fn maybe_run_terminal_stream_apply_failure_test_hook(
    scope_id: usize,
    command: &MetadataCommandEnvelope,
    failure: &mut request_ops::MetadataCommandApplyFailure,
) {
    let hook = TERMINAL_STREAM_APPLY_FAILURE_TEST_HOOKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .get(&scope_id)
        .cloned();
    if let Some(hook) = hook {
        hook(command, failure);
    }
}

enum CollectedPendingObjectMetadataCommands {
    Drained(Vec<MetadataCommandEnvelope>),
    PendingRecovery(Vec<MetadataCommandEnvelope>),
}

#[derive(Clone, Copy)]
struct PendingMetadataCommandDrainContext<'a> {
    route_mode: MetadataCommandRouteMode,
    recovery_authorized_source: Option<&'a MetadataCommandEnvelope>,
    convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
    admission_policy: PendingMetadataCommandDrainAdmissionPolicy,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingMetadataCommandDrainAdmissionPolicy {
    ExactCommandOwner,
    UnrelatedDrainer,
    UnrelatedDrainerProjectOutcome,
}

impl PendingMetadataCommandDrainAdmissionPolicy {
    fn requests_authorized_recovery_handoff(self) -> bool {
        !matches!(self, Self::ExactCommandOwner)
    }

    fn projects_retained_outcome(self) -> bool {
        !matches!(self, Self::UnrelatedDrainer)
    }
}

fn observed_pending_metadata_command_outcome_for_drain_policy(
    outcome: PendingMetadataCommandOutcome,
    admission_policy: PendingMetadataCommandDrainAdmissionPolicy,
) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
    if outcome.retains_pending_slot() && !admission_policy.projects_retained_outcome() {
        Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery)
    } else {
        Ok(outcome)
    }
}

fn relinquished_pending_metadata_command_outcome_for_drain_policy(
    outcome: PendingMetadataCommandOutcome,
    admission_policy: PendingMetadataCommandDrainAdmissionPolicy,
) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
    if outcome.retains_pending_slot() && !admission_policy.projects_retained_outcome() {
        Err(ObjectPgActionError::MetadataCommandRecoveryTransferred)
    } else {
        Ok(outcome)
    }
}

impl<'a> PendingMetadataCommandDrainContext<'a> {
    fn unrelated(
        convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
        admission_policy: PendingMetadataCommandDrainAdmissionPolicy,
    ) -> Self {
        debug_assert!(admission_policy.requests_authorized_recovery_handoff());
        Self {
            route_mode: MetadataCommandRouteMode::Normal,
            recovery_authorized_source: None,
            convergence_requirement,
            admission_policy,
        }
    }

    fn exact(
        convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
    ) -> Self {
        Self {
            route_mode: MetadataCommandRouteMode::Normal,
            recovery_authorized_source: None,
            convergence_requirement,
            admission_policy: PendingMetadataCommandDrainAdmissionPolicy::ExactCommandOwner,
        }
    }

    fn recovery(
        recovery_authorized_source: Option<&'a MetadataCommandEnvelope>,
        convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
    ) -> Self {
        Self {
            route_mode: MetadataCommandRouteMode::Recovery,
            recovery_authorized_source,
            convergence_requirement,
            admission_policy: PendingMetadataCommandDrainAdmissionPolicy::ExactCommandOwner,
        }
    }
}

impl CollectedPendingObjectMetadataCommands {
    fn empty_drained() -> Self {
        Self::Drained(Vec::new())
    }

    fn commands(&self) -> &[MetadataCommandEnvelope] {
        match self {
            Self::Drained(commands) | Self::PendingRecovery(commands) => commands,
        }
    }

    fn require_drained_for_unmatched_request(&self) -> Result<(), ObjectPgActionError> {
        let Self::PendingRecovery(_) = self else {
            return Ok(());
        };
        Err(ObjectPgActionError::Store(
            StoreError::MetadataCommandContention {
                context: "unrelated terminal metadata command awaiting recovery cleanup",
            },
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExactPendingObjectMetadataCommandOutcome {
    Applied,
    Reinspect,
}

#[derive(Clone, Copy)]
enum ObjectPendingCommandFinishPolicy {
    Standard,
    AbandonZeroApplyStaleReservation,
    AllocatorReinspectContention,
}

struct ObjectPendingCommandFinishContext<'a> {
    execution_route: MetadataCommandExecutionRoute<'a>,
    recovery_guard: Option<&'a MetadataCommandRecoveryGuard>,
    finish_policy: ObjectPendingCommandFinishPolicy,
    convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
}

#[derive(Clone, Copy)]
struct ObjectPendingCommandCleanupContext<'a> {
    execution_route: MetadataCommandExecutionRoute<'a>,
    recovery_guard: Option<&'a MetadataCommandRecoveryGuard>,
    convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
}

impl ObjectPendingCommandFinishPolicy {
    fn abandons_zero_apply_stale_reservation(self) -> bool {
        matches!(self, Self::AbandonZeroApplyStaleReservation)
    }

    fn returns_metadata_command_contention(self) -> bool {
        matches!(self, Self::AllocatorReinspectContention)
    }
}

impl StorageCluster {
    #[cfg(test)]
    pub(in crate::cluster) fn test_install_terminal_stream_apply_failure_hook(
        &self,
        hook: TerminalStreamApplyFailureTestHook,
    ) -> TerminalStreamApplyFailureTestHookGuard {
        let scope_id = self.metadata_command_apply_test_hook_scope_id();
        TERMINAL_STREAM_APPLY_FAILURE_TEST_HOOKS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(scope_id, hook);
        TerminalStreamApplyFailureTestHookGuard { scope_id }
    }

    pub(crate) fn place_payload_shards(
        &self,
        data_pg_id: DataPgId,
        ec_shape: EcShape,
        stable_placement_key: &[u8],
    ) -> Result<Vec<ShardLocation>, ClusterBuildError> {
        self.local_map.place_payload_shards(
            self.operation_epoch(),
            data_pg_id,
            ec_shape,
            stable_placement_key,
        )
    }

    pub(crate) fn place_payload_shards_for_pg_route(
        &self,
        cluster_epoch: ClusterEpoch,
        data_pg_id: DataPgId,
        ec_shape: EcShape,
        stable_placement_key: &[u8],
        acting_set: &[NodeId],
    ) -> Result<Vec<ShardLocation>, ClusterBuildError> {
        crate::node_runtime::payload_placement::place_payload_shards_for_pg_route(
            cluster_epoch,
            data_pg_id,
            ec_shape,
            stable_placement_key,
            acting_set,
        )
    }

    pub(crate) fn place_payload_shards_for_pg_route_snapshot(
        &self,
        route: &PgRouteSnapshot,
        data_pg_id: DataPgId,
        ec_shape: EcShape,
        stable_placement_key: &[u8],
    ) -> Result<Vec<ShardLocation>, ClusterBuildError> {
        if route.pg_id() != data_pg_id.pg_id() {
            return Err(ClusterBuildError::InvalidLocalPlacement {
                reason: format!(
                    "route PG {} does not match data PG {}",
                    route.pg_id().get(),
                    data_pg_id.pg_id().get()
                ),
            });
        }
        self.place_payload_shards_for_pg_route(
            route.cluster_epoch(),
            data_pg_id,
            ec_shape,
            stable_placement_key,
            route.acting_set(),
        )
    }

    pub(crate) fn write_payload_shard(
        &self,
        location: ShardLocation,
        key: &ShardKey,
        data: &[u8],
    ) -> Result<WriteAck, ShardIoError> {
        self.maybe_run_before_placed_payload_shard_write_hook(location, key)?;
        self.local_map
            .write_payload_shard(self.operation_epoch(), location, key, data)
    }

    fn write_payload_shard_with_effect_fence(
        &self,
        location: ShardLocation,
        key: &ShardKey,
        data: &[u8],
        effect_fence: AdmittedRouteEffectFence,
    ) -> Result<WriteAck, ShardIoError> {
        self.maybe_run_before_placed_payload_shard_write_hook(location, key)?;
        self.local_map.write_payload_shard_with_effect_fence(
            self.operation_epoch(),
            location,
            key,
            data,
            effect_fence,
        )
    }

    pub(crate) fn repair_payload_shard(
        &self,
        location: ShardLocation,
        key: &ShardKey,
        data: &[u8],
    ) -> Result<WriteAck, ShardIoError> {
        self.local_map
            .repair_payload_shard(self.operation_epoch(), location, key, data)
    }

    #[cfg(test)]
    pub(crate) fn read_payload_shard(
        &self,
        location: ShardLocation,
        key: &ShardKey,
        expected: WriteAck,
    ) -> Result<Vec<u8>, ShardIoError> {
        self.local_map
            .test_read_payload_shard(self.operation_epoch(), location, key, expected)
    }

    fn read_payload_shard_for_historical_inspection_self_validating(
        &self,
        location: ShardLocation,
        key: &ShardKey,
    ) -> Result<(Vec<u8>, WriteAck), ShardIoError> {
        self.local_map
            .read_payload_shard_for_historical_inspection(location, key)
    }

    fn read_payload_shard_for_historical_inspection_self_validating_into(
        &self,
        location: ShardLocation,
        key: &ShardKey,
        dst: &mut [u8],
    ) -> Result<WriteAck, ShardIoError> {
        self.local_map
            .read_payload_shard_for_historical_inspection_into(location, key, dst)
    }

    fn read_payload_shard_for_historical_inspection(
        &self,
        location: ShardLocation,
        key: &ShardKey,
        expected: WriteAck,
    ) -> Result<Vec<u8>, ShardIoError> {
        let (payload, actual) =
            self.read_payload_shard_for_historical_inspection_self_validating(location, key)?;
        if actual != expected {
            return Err(ShardIoError::Store {
                node_id: location.node_id().as_u32(),
                pg_id: location.data_pg_id().get(),
                cluster_epoch: location.cluster_epoch(),
                source: StoreError::ShardAckMismatch {
                    shard: key.clone(),
                    expected_size: expected.stored_size,
                    expected_crc: expected.crc64,
                    actual_size: actual.stored_size,
                    actual_crc: actual.crc64,
                },
            });
        }
        Ok(payload)
    }

    #[cfg(test)]
    pub(crate) fn read_payload_shard_into(
        &self,
        location: ShardLocation,
        key: &ShardKey,
        expected: WriteAck,
        dst: &mut [u8],
    ) -> Result<(), ShardIoError> {
        self.local_map
            .read_payload_shard_into(self.operation_epoch(), location, key, expected, dst)
    }

    #[cfg(test)]
    pub(crate) fn delete_payload_shard(
        &self,
        location: ShardLocation,
        key: &ShardKey,
    ) -> Result<(), ShardIoError> {
        self.local_map
            .delete_payload_shard(self.operation_epoch(), location, key)
    }

    #[cfg(test)]
    pub(crate) fn write_direct_put_segment_payload_shards(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        generation_id: GenerationId,
        segment_index: u32,
        segment_okh: &[u8; 16],
        data: &[u8],
    ) -> Result<DirectPutWrittenSegment, StoreError> {
        self.write_direct_put_segment_payload_shards_with_route_validation(
            PutObjectMutationEffectRoute {
                bucket_pg_id: self.bucket_metadata_pg(bucket),
                object_pg_id: self.object_metadata_pg(bucket, key),
                bucket,
                key,
                effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            },
            generation_id,
            segment_index,
            segment_okh,
            data,
            || Ok(()),
        )
        .map_err(PayloadShardWriteError::into_source)
    }

    #[cfg(test)]
    #[doc(hidden)]
    pub(crate) fn test_write_direct_put_segment_payload_shards(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        generation_id: GenerationId,
        segment_index: u32,
        segment_okh: &[u8; 16],
        data: &[u8],
    ) -> Result<TestDirectPutWrittenSegment, StoreError> {
        let written = self.write_direct_put_segment_payload_shards(
            bucket,
            key,
            generation_id,
            segment_index,
            segment_okh,
            data,
        )?;
        Ok(TestDirectPutWrittenSegment {
            data_pg_id: written.data_pg_id,
            ec: written.ec,
            written_shards: written.written_shards,
        })
    }

    fn write_direct_put_segment_payload_shards_with_route_validation(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        generation_id: GenerationId,
        segment_index: u32,
        segment_okh: &[u8; 16],
        data: &[u8],
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<DirectPutWrittenSegment, PayloadShardWriteError<StoreError>> {
        let PutObjectMutationEffectRoute {
            bucket,
            key,
            object_pg_id,
            effect_fence,
            ..
        } = route;
        debug_assert_eq!(object_pg_id, self.object_metadata_pg(bucket, key));
        require_valid_route()?;
        let ec = self.default_payload_ec_shape();
        let data_pg_id = self
            .local_map
            .object_generation_segment_data_pg(bucket, key, generation_id, segment_index)
            .get();
        let data_pg = self.validated_data_pg(PgId::new(data_pg_id))?;
        let segment_vid = generation_id;
        let written_shards = self.write_placed_segment_payload_shards_with_route_validation(
            data_pg,
            ec,
            PlacedSegmentPayloadWrite {
                segment_okh,
                segment_vid,
                data,
            },
            Some(effect_fence),
            &mut require_valid_route,
            &mut || Ok::<(), StoreError>(()),
        )?;

        Ok(DirectPutWrittenSegment {
            data_pg_id,
            ec,
            written_shards,
        })
    }

    #[cfg(test)]
    fn write_placed_segment_payload_shards(
        &self,
        data_pg: DataPgId,
        ec: EcShape,
        segment_okh: &[u8; 16],
        segment_vid: GenerationId,
        data: &[u8],
    ) -> Result<Vec<WrittenShardAck>, StoreError> {
        self.write_placed_segment_payload_shards_with_route_validation(
            data_pg,
            ec,
            PlacedSegmentPayloadWrite {
                segment_okh,
                segment_vid,
                data,
            },
            None,
            &mut || Ok(()),
            &mut || Ok(()),
        )
        .map_err(PayloadShardWriteError::into_source)
    }

    fn write_placed_segment_payload_shards_with_route_validation<E>(
        &self,
        data_pg: DataPgId,
        ec: EcShape,
        write: PlacedSegmentPayloadWrite<'_>,
        effect_fence: Option<AdmittedRouteEffectFence>,
        require_valid_route: &mut impl FnMut() -> Result<(), StoreError>,
        maintain_lease: &mut impl FnMut() -> Result<(), E>,
    ) -> Result<Vec<WrittenShardAck>, PayloadShardWriteError<E>>
    where
        E: From<StoreError>,
    {
        let PlacedSegmentPayloadWrite {
            segment_okh,
            segment_vid,
            data,
        } = write;
        require_valid_route()?;
        let placement_key = segment_payload_placement_key(segment_okh, segment_vid);
        let locations = self
            .place_payload_shards(data_pg, ec, &placement_key)
            .map_err(cluster_build_error_to_store)?;
        self.local_map.write_erasure_coded_segment_shards_with(
            segment_okh,
            segment_vid,
            data,
            ec,
            |shard_batch| {
                let rollback = |written: &[WrittenShardAck], error: E| {
                    if written.is_empty() {
                        return PayloadShardWriteError::Write(error);
                    }
                    match self.try_delete_payload_shard_keys_at_epoch(
                        self.operation_epoch(),
                        data_pg.get(),
                        ec,
                        segment_okh,
                        segment_vid,
                        written.iter().map(|written| written.key.clone()),
                    ) {
                        Ok(()) => PayloadShardWriteError::Write(error),
                        Err(cleanup_error) => PayloadShardWriteError::CleanupIncomplete(E::from(cleanup_error)),
                    }
                };
                let mut written_acks = Vec::with_capacity(shard_batch.len());
                let mut written_for_cleanup: Vec<WrittenShardAck> =
                    Vec::with_capacity(shard_batch.len());
                for (location, (shard_key, shard_payload)) in
                    locations.iter().zip(shard_batch.iter())
                {
                    if let Err(error) = maintain_lease() {
                        return Err(rollback(&written_for_cleanup, error));
                    }
                    if let Err(error) = require_valid_route() {
                        return Err(rollback(&written_for_cleanup, E::from(error)));
                    }
                    let write_result = effect_fence.map_or_else(
                        || self.write_payload_shard(*location, shard_key, shard_payload),
                        |effect_fence| {
                            self.write_payload_shard_with_effect_fence(
                                *location,
                                shard_key,
                                shard_payload,
                                effect_fence,
                            )
                        },
                    );
                    match write_result {
                        Ok(ack) => {
                            written_acks.push((shard_key.clone(), ack));
                            written_for_cleanup.push(WrittenShardAck {
                                key: shard_key.clone(),
                                ack,
                            });
                        }
                        Err(error) => {
                            return Err(rollback(&written_for_cleanup, E::from(shard_io_error_to_store(error))));
                        }
                    }
                }
                Ok(written_acks)
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn reserve_put_object_generation(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
    ) -> Result<GenerationId, ObjectPgActionError> {
        // Owner-local allocator/replica fixtures do not load a bucket snapshot.
        // Supply structural proof input only; production callers pass their
        // already validated durable reservation through ActivePutObjectRoute.
        let proof = BucketWriteReservationProof {
            bucket: bucket.clone(),
            reservation_id: reservation_id.as_str().into(),
            owner_token: "generation-fixture".into(),
            cluster_epoch: self.operation_epoch(),
            bucket_execution_generation: 1,
            bucket_incarnation_generation: 1,
            operation_kind: PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND.into(),
            target_context: Some(key.as_str().into()),
            created_at: 1,
            lease_deadline: 2,
        };
        self.reserve_put_object_generation_with_route_validation(
            PutObjectMutationEffectRoute {
                bucket_pg_id: self.bucket_metadata_pg(bucket),
                object_pg_id: self.object_metadata_pg(bucket, key),
                bucket,
                key,
                effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            },
            reservation_id,
            &proof,
            || Ok(()),
        )
    }

    #[cfg(test)]
    pub(crate) fn test_object_generation_reservation(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
    ) -> Result<GenerationId, ObjectPgActionError> {
        let object_pg_id = self.object_metadata_pg(bucket, key);
        self.object_generation_metadata_primary_client(bucket, key)?
            .open_object_generation_metadata_route(
                self.operation_epoch(),
                object_pg_id,
                bucket,
                key,
            )?
            .object_generation_reservation(reservation_id)
    }

    fn reserve_put_object_generation_with_route_validation(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        reservation_id: &SessionId,
        bucket_write_reservation: &BucketWriteReservationProof,
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<GenerationId, ObjectPgActionError> {
        let publisher =
            crate::metadata_command::metadata_command_publisher!(ReservePutObjectGeneration);
        let PutObjectMutationEffectRoute {
            object_pg_id,
            bucket,
            key,
            effect_fence,
            ..
        } = route;
        let pg_id = object_pg_id.pg_id();
        let mut work_budget =
            RequestWorkBudget::new(OBJECT_GENERATION_RESERVATION_RETRY_BUDGET, None)
                .for_operation("reserve_object_generation")
                .for_pg(pg_id);
        let placement = PayloadPlacementInput::from_local_map(&self.local_map);
        loop {
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            effect_fence.require_valid_for(self.operation_epoch())?;
            work_budget
                .check("object generation reservation retry budget exhausted")
                .map_err(ObjectPgActionError::Store)?;
            if let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? {
                match command.payload() {
                    MetadataCommandPayload::ReserveObjectGeneration(reservation)
                        if reservation.matches_request(bucket, key, reservation_id) =>
                    {
                        if effect_fence.deadline().is_some()
                            && !reservation
                                .direct_put_staging
                                .as_ref()
                                .is_some_and(|staging| {
                                    staging.bucket_write_reservation == *bucket_write_reservation
                                })
                        {
                            return Err(StoreError::RouteCapabilitySubjectMismatch {
                                operation: "resume direct PUT generation reservation",
                            }
                            .into());
                        }
                        let generation_id = reservation.generation_id;
                        let exact =
                            ExactPendingObjectMetadataCommand::for_checked_request(&command);
                        match self.finish_exact_pending_object_metadata_command(pg_id, exact)? {
                            PendingMetadataCommandOutcome::Applied
                            | PendingMetadataCommandOutcome::PublishedPendingRecovery
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: true,
                            } => {
                                return Ok(generation_id);
                            }
                            PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                                return Err(conflicting_pending_object_metadata_command(
                                    "retryable partial pending generation reservation command",
                                ));
                            }
                            PendingMetadataCommandOutcome::Abandoned
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: false,
                            } => {
                                work_budget
                                    .sleep_after_contention(
                                        "object generation reservation abandoned pending retry budget exhausted",
                                    )
                                    .map_err(ObjectPgActionError::Store)?;
                                continue;
                            }
                        }
                    }
                    _ => {}
                }
                #[cfg(test)]
                request_ops::maybe_run_object_generation_pending_drain_hook(
                    self.metadata_command_apply_test_hook_scope_id(),
                    &command,
                    &mut work_budget,
                );
                match self
                    .drain_pending_object_metadata_command_with_work_budget(
                        publisher,
                        pg_id,
                        &command,
                        &mut work_budget,
                    )
                    .map(|_| ())
                {
                    Ok(()) => {}
                    Err(ObjectPgActionError::MetadataCommandRecoveryTransferred) => {
                        // This request selected the recovery flight and then relinquished it.
                        // Do not rejoin the drain, but do wait for authorized recovery to
                        // advance that exact command before reobserving generation state.
                        self.wait_for_transferred_metadata_command_with_work_budget(
                            pg_id,
                            &command,
                            &mut work_budget,
                        )?;
                        continue;
                    }
                    Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery) => {
                        #[cfg(test)]
                        request_ops::maybe_run_pending_object_metadata_command_recovery_transferred_hook(
                            self.metadata_command_apply_test_hook_scope_id(),
                            &command,
                        );
                        // Another frontend can clear the slot without retiring our
                        // local handoff. Keep the exact command for application proof.
                        self.wait_for_transferred_metadata_command_with_work_budget(
                            pg_id,
                            &command,
                            &mut work_budget,
                        )?;
                        continue;
                    }
                    Err(error) => return Err(error),
                }
                work_budget
                    .sleep_after_contention(
                        "object generation reservation pending drain retry budget exhausted",
                    )
                    .map_err(ObjectPgActionError::Store)?;
                continue;
            }

            let generation_client = self.object_generation_metadata_primary_client(bucket, key)?;
            let generation_route = generation_client.open_object_generation_metadata_route(
                self.operation_epoch(),
                object_pg_id,
                bucket,
                key,
            )?;
            match generation_route.object_generation_reservation_snapshot(reservation_id) {
                Ok(snapshot) => {
                    if effect_fence.deadline().is_some()
                        && !snapshot.staging.is_some_and(|staging| {
                            staging.bucket_write_reservation == *bucket_write_reservation
                        })
                    {
                        return Err(StoreError::RouteCapabilitySubjectMismatch {
                            operation: "resume direct PUT generation reservation",
                        }
                        .into());
                    }
                    return Ok(snapshot.generation_id);
                }
                Err(ObjectPgActionError::Metadata(
                    MetadataError::ObjectGenerationReservationNotFound { .. },
                )) => {}
                Err(error) => return Err(error),
            }
            let generation_id = generation_route.next_object_generation_id()?;
            self.maybe_run_before_object_generation_command_id_hook();
            if generation_route.next_object_generation_id()? != generation_id {
                work_budget
                    .sleep_after_contention(
                        "object generation reservation stale generation retry budget exhausted",
                    )
                    .map_err(ObjectPgActionError::Store)?;
                continue;
            }
            // Validate only fresh issuance. An exact already-pending command
            // must still converge even when its data route is no longer active.
            // This is captured-map preflight, not durable cleanup ownership or
            // permission to write shards after reservation/publication.
            let data_pg = self.local_map.object_generation_segment_data_pg(
                bucket, key, generation_id, 0,
            );
            placement.require_segment_placement(
                self.operation_epoch(), data_pg.get(), self.default_payload_ec_shape(),
                &crate::direct_put_segment_key_hash(reservation_id, 0), generation_id,
            )?;
            self.maybe_run_before_metadata_command_pending_install_hook();
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            work_budget.admit_fresh_command(&self.local_map.runtime_state(), pg_id);
            let install = match self.install_allocator_cleanup_built_metadata_command(
                publisher,
                pg_id,
                bucket,
                Some(effect_fence),
                &mut work_budget,
                || generation_route.build_reserve_put_object_generation_command(
                    reservation_id, generation_id, bucket_write_reservation, placement, effect_fence,
                ),
            ) {
                Ok(install) => install,
                Err(ObjectPgActionError::StaleObjectReadSubject) => {
                    work_budget.sleep_after_contention(
                        "object generation reservation primary revalidation retry budget exhausted",
                    ).map_err(ObjectPgActionError::Store)?;
                    continue;
                },
                Err(error) => return Err(error),
            };
            let command = match install {
                AllocatorCleanupFreshInstallOutcome::Installed(command) => *command,
                AllocatorCleanupFreshInstallOutcome::PendingContenderDrained => {
                    work_budget
                        .sleep_after_contention(
                            "object generation reservation pending install retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                AllocatorCleanupFreshInstallOutcome::PendingContenderAwaitingRecovery {
                    command,
                } => {
                    self.wait_for_transferred_metadata_command_with_work_budget(
                        pg_id,
                        &command,
                        &mut work_budget,
                    )?;
                    continue;
                }
                AllocatorCleanupFreshInstallOutcome::LogConflictHandled => {
                    work_budget
                        .sleep_after_contention(
                            "object generation reservation log conflict retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
            };
            let mut command = command;
            loop {
                let apply = self.apply_metadata_command_to_acting_set(&command);
                if apply.is_err() {
                    work_budget.release_fresh_turn();
                }
                match apply {
                    Ok(outcome) => {
                        if outcome == request_ops::MetadataCommandApplyOutcome::Converged {
                            self.remove_pending_metadata_command_for_bucket(
                                pg_id, bucket, &command,
                            )
                            .map_err(ObjectPgActionError::from)?;
                        }
                        match command.payload() {
                            MetadataCommandPayload::ReserveObjectGeneration(reservation) => {
                                return Ok(reservation.generation_id);
                            }
                            _ => {
                                unreachable!(
                                    "reserve object generation pending command kind changed"
                                )
                            }
                        }
                    }
                    Err(error)
                        if matches!(
                            self.retryable_partial_exact_metadata_command_conflict_applied_on_all_nodes(
                                pg_id,
                                &command,
                                error.applied_nodes,
                                &error.source,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?,
                            Some(true)
                        ) =>
                    {
                        self.remove_pending_metadata_command_for_bucket(pg_id, bucket, &command)
                            .map_err(ObjectPgActionError::from)?;
                        match command.payload() {
                            MetadataCommandPayload::ReserveObjectGeneration(reservation) => {
                                return Ok(reservation.generation_id);
                            }
                            _ => {
                                unreachable!(
                                    "reserve object generation pending command kind changed"
                                )
                            }
                        }
                    }
                    Err(error)
                        if matches!(
                            self.retryable_partial_exact_metadata_command_conflict_applied_on_all_nodes(
                                pg_id,
                                &command,
                                error.applied_nodes,
                                &error.source,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?,
                            Some(false)
                        ) =>
                    {
                        return Err(conflicting_pending_object_metadata_command(
                            "retryable partial reserve object generation command conflict",
                        ));
                    }
                    Err(error)
                        if error.progress.is_abortable()
                            && error.applied_nodes == 0
                            && Self::reserve_object_generation_conflict_matches(
                                &command,
                                &error.source,
                            ) =>
                    {
                        if let Err(abandon_error) =
                            self.record_abandoned_metadata_command_to_acting_set(&command)
                        {
                            if !Self::metadata_command_log_conflict_matches(
                                &command,
                                &abandon_error.source,
                            ) {
                                return Err(bucket_snapshot_error_to_object_pg_action_error(
                                    abandon_error.source,
                                ));
                            }
                        }
                        self.remove_pending_metadata_command_for_bucket(pg_id, bucket, &command)
                            .map_err(ObjectPgActionError::from)?;
                        work_budget
                            .sleep_after_contention(
                                "object generation reservation conflict cleanup retry budget exhausted",
                            )
                            .map_err(ObjectPgActionError::Store)?;
                        continue;
                    }
                    Err(error)
                        if error.progress.is_abortable()
                            && error.applied_nodes == 0
                            && Self::metadata_command_log_conflict_matches(
                                &command,
                                &error.source,
                            ) =>
                    {
                        let reissued = match self.reissue_pending_metadata_command_until(
                            pg_id,
                            &command,
                            work_budget.deadline(),
                        ) {
                            Ok(Some(reissued)) => reissued,
                            Ok(None) => break,
                            Err(BucketSnapshotLoadError::Store(
                                StoreError::MetadataCommandLogConflict { .. },
                            )) => {
                                return Err(conflicting_pending_object_metadata_command(
                                    "retryable generation reservation reissue conflict",
                                ));
                            }
                            Err(error) => {
                                return Err(bucket_snapshot_error_to_object_pg_action_error(error));
                            }
                        };
                        command = reissued;
                        if let Err(error) = work_budget.sleep_after_contention(
                            "object generation reservation reissue retry budget exhausted",
                        ) {
                            self.record_abandoned_metadata_command_to_acting_set(&command)
                                .map_err(|error| {
                                    bucket_snapshot_error_to_object_pg_action_error(error.source)
                                })?;
                            self.remove_pending_metadata_command_for_bucket(
                                pg_id, bucket, &command,
                            )
                            .map_err(ObjectPgActionError::from)?;
                            return Err(ObjectPgActionError::Store(error));
                        }
                    }
                    Err(error) => {
                        if error.progress.is_abortable() && error.applied_nodes == 0 {
                            self.record_abandoned_metadata_command_to_acting_set(&command)
                                .map_err(|error| {
                                    bucket_snapshot_error_to_object_pg_action_error(error.source)
                                })?;
                            self.remove_pending_metadata_command_for_bucket(
                                pg_id, bucket, &command,
                            )
                            .map_err(ObjectPgActionError::from)?;
                        }
                        return Err(bucket_snapshot_error_to_object_pg_action_error(
                            error.source,
                        ));
                    }
                }
            }
        }
    }

    fn reserve_next_object_version(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<VersionId, ObjectPgActionError> {
        self.reserve_next_object_version_with_completion_admission(
            pg_id,
            bucket,
            key,
            false,
            None,
            || Ok(()),
        )
    }

    fn reserve_next_object_version_with_effect_fence(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        key: &ObjectKey,
        effect_fence: AdmittedRouteEffectFence,
        require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<VersionId, ObjectPgActionError> {
        self.reserve_next_object_version_with_completion_admission(
            pg_id,
            bucket,
            key,
            false,
            Some(effect_fence),
            require_valid_route,
        )
    }

    fn reserve_next_object_version_for_completion_with_effect_fence(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        key: &ObjectKey,
        effect_fence: AdmittedRouteEffectFence,
        require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<VersionId, ObjectPgActionError> {
        self.reserve_next_object_version_with_completion_admission(
            pg_id,
            bucket,
            key,
            true,
            Some(effect_fence),
            require_valid_route,
        )
    }

    fn reserve_next_object_version_with_completion_admission(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        key: &ObjectKey,
        completion_admission: bool,
        effect_fence: Option<AdmittedRouteEffectFence>,
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<VersionId, ObjectPgActionError> {
        let publisher =
            crate::metadata_command::metadata_command_publisher!(ReserveNextObjectVersion);
        let mut work_budget = RequestWorkBudget::new(OBJECT_VERSION_RESERVATION_RETRY_BUDGET, None)
            .for_operation("reserve_object_version")
            .for_pg(pg_id);
        loop {
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            work_budget
                .check("object version reservation retry budget exhausted")
                .map_err(ObjectPgActionError::Store)?;
            if let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? {
                if let MetadataCommandPayload::ReserveObjectVersion(reservation) = command.payload()
                {
                    let reserved_version_id = reservation.version_id;
                    let exact = ExactPendingObjectMetadataCommand::for_checked_request(&command);
                    require_valid_route().map_err(ObjectPgActionError::Store)?;
                    let outcome = match self
                        .finish_exact_pending_object_metadata_command_for_allocator(
                            pg_id,
                            exact,
                            &mut work_budget,
                        )
                    {
                        Ok(outcome) => outcome,
                        Err(ObjectPgActionError::Metadata(
                            MetadataError::ObjectVersionReservationConflict { version_id },
                        )) if version_id == reserved_version_id => {
                            self.record_abandoned_metadata_command_to_acting_set(&command)
                                .map_err(|error| {
                                    bucket_snapshot_error_to_object_pg_action_error(error.source)
                                })?;
                            let pending =
                                self.pending_metadata_command_for_bucket(pg_id, bucket)?;
                            if pending.as_ref() == Some(&command) {
                                self.remove_pending_metadata_command_for_bucket(
                                    pg_id, bucket, &command,
                                )
                                .map_err(ObjectPgActionError::from)?;
                            }
                            // Another helper may already have removed or replaced the abandoned
                            // allocator command. In either case the current slot, not this stale
                            // observation, determines the next version allocation attempt.
                            work_budget
                                .sleep_after_contention(
                                    "object version reservation stale cleanup retry budget exhausted",
                                )
                                .map_err(ObjectPgActionError::Store)?;
                            continue;
                        }
                        Err(error) if object_version_allocator_command_contention(&error) => {
                            // A concurrent helper can abandon or replace this identity-less
                            // allocator command between observation and recovery reissue. The
                            // changed slot is the authoritative state; inspect it again instead
                            // of exposing the internal recovery race to the S3 operation.
                            work_budget
                                .sleep_after_contention(
                                    "object version reservation recovery race retry budget exhausted",
                                )
                                .map_err(ObjectPgActionError::Store)?;
                            continue;
                        }
                        Err(error) => return Err(error),
                    };
                    match outcome {
                        PendingMetadataCommandOutcome::Applied
                        | PendingMetadataCommandOutcome::PublishedPendingRecovery
                        | PendingMetadataCommandOutcome::Abandoned
                        | PendingMetadataCommandOutcome::TerminalCleanupPending { .. }
                        | PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                            // A version reservation has no caller identity. Even when it targets
                            // the same key, it may belong to a concurrent write. A partial retry
                            // can also mean another helper displaced the allocator command while
                            // reissuing it. Reinspect the slot and allocate a fresh version instead
                            // of adopting its result or exposing internal command contention.
                            work_budget
                                .sleep_after_contention(
                                    "object version reservation pending completion retry budget exhausted",
                                )
                                .map_err(ObjectPgActionError::Store)?;
                            continue;
                        }
                    }
                }
                // A preceding allocator or object mutation may have published successfully
                // while its retained terminal slot awaits authorized recovery. Version
                // allocation is internal to the enclosing write, so wait for that recovery to
                // advance the slot and then allocate from the newly observed object state.
                let _ = self
                    .drain_pending_object_metadata_command_outcome_or_wait_with_work_budget(
                        publisher,
                        pg_id,
                        &command,
                        &mut work_budget,
                    )?;
                work_budget
                    .sleep_after_contention(
                        "object version reservation unrelated pending retry budget exhausted",
                    )
                    .map_err(ObjectPgActionError::Store)?;
                continue;
            }

            require_valid_route().map_err(ObjectPgActionError::Store)?;
            let version_id = self.max_next_object_version_id_on_acting_set(
                self.object_metadata_pg(bucket, key),
                bucket,
                key,
                completion_admission,
            )?;
            self.maybe_run_before_object_version_command_id_hook();
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            let install = match self.install_allocator_cleanup_metadata_command_with_fresh_id(
                publisher,
                pg_id,
                bucket,
                AllocatorCleanupFreshInstallAdmission {
                    completion_admission,
                    effect_fence,
                },
                &mut work_budget,
                |command_id| {
                    MetadataCommandEnvelope::new(
                        command_id,
                        MetadataCommandPayload::ReserveObjectVersion(
                            ReserveObjectVersionCommand::new(
                                bucket.clone(),
                                key.clone(),
                                version_id,
                            ),
                        ),
                    )
                },
            ) {
                Ok(install) => install,
                Err(error) if object_version_allocator_command_contention(&error) => {
                    work_budget
                        .sleep_after_contention(
                            "object version reservation install race retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let command = match install {
                AllocatorCleanupFreshInstallOutcome::Installed(command) => *command,
                AllocatorCleanupFreshInstallOutcome::PendingContenderDrained => {
                    work_budget
                        .sleep_after_contention(
                            "object version reservation pending install retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                AllocatorCleanupFreshInstallOutcome::PendingContenderAwaitingRecovery {
                    command,
                    ..
                } => {
                    self.wait_for_transferred_metadata_command_with_work_budget(
                        pg_id,
                        &command,
                        &mut work_budget,
                    )?;
                    continue;
                }
                AllocatorCleanupFreshInstallOutcome::LogConflictHandled => {
                    work_budget
                        .sleep_after_contention(
                            "object version reservation log conflict retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
            };
            match self.apply_new_object_metadata_command_for_bucket_allocator(
                pg_id,
                bucket,
                &command,
                &mut work_budget,
            ) {
                Ok(()) => {}
                Err(ObjectPgActionError::Metadata(
                    MetadataError::ObjectVersionReservationConflict {
                        version_id: stale_version,
                    },
                )) if stale_version == version_id => {
                    work_budget
                        .sleep_after_contention(
                            "object version reservation stale version retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                Err(error) if object_version_allocator_command_contention(&error) => {
                    // The command remains recoverable from the pending slot when apply loses a
                    // concurrent command-log race. Reinspect it instead of leaking that internal
                    // allocator contention through the enclosing object mutation.
                    work_budget
                        .sleep_after_contention(
                            "object version reservation apply race retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                Err(error) => return Err(error),
            }
            return Ok(version_id);
        }
    }

    fn max_next_object_version_id_on_acting_set(
        &self,
        object_pg_id: ObjectMetadataPgId,
        bucket: &BucketName,
        key: &ObjectKey,
        completion_admission: bool,
    ) -> Result<VersionId, ObjectPgActionError> {
        let mut version_id = VersionId::from_u64(1);
        for node in self
            .local_map
            .metadata_pg_acting_nodes(self.operation_epoch(), object_pg_id.pg_id())?
        {
            let object_version_client = node.object_version_metadata_client();
            let object_version_route = object_version_client.open_object_version_metadata_route(
                self.operation_epoch(),
                object_pg_id,
                bucket,
                key,
            )?;
            let candidate = if completion_admission {
                object_version_route.next_completion_object_version_id()?
            } else {
                object_version_route.next_object_version_id()?
            };
            if candidate.to_u64() > version_id.to_u64() {
                version_id = candidate;
            }
        }
        Ok(version_id)
    }

    fn finish_exact_pending_object_metadata_command(
        &self,
        pg_id: PgId,
        command: ExactPendingObjectMetadataCommand<'_>,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(
            Duration::from_millis(request_ops::METADATA_COMMAND_APPLY_RETRY_BUDGET_MILLIS),
            None,
        )
        .for_operation("exact_pending_object_metadata_command_apply")
        .for_pg(pg_id);
        self.finish_exact_pending_object_metadata_command_with_work_budget(
            pg_id,
            command,
            &mut work_budget,
        )
        .map(PendingObjectMetadataCommandCompletion::into_outcome)
    }

    fn finish_exact_pending_object_metadata_command_with_work_budget(
        &self,
        pg_id: PgId,
        command: ExactPendingObjectMetadataCommand<'_>,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingObjectMetadataCommandCompletion, ObjectPgActionError> {
        self.finish_object_pg_pending_slot_inner(
            pg_id,
            command.command,
            work_budget,
            self,
            ObjectPendingCommandFinishContext {
                execution_route: MetadataCommandExecutionRoute::normal(),
                recovery_guard: None,
                finish_policy: ObjectPendingCommandFinishPolicy::Standard,
                convergence_requirement:
                    request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
            },
        )
    }

    fn finish_exact_pending_object_metadata_command_for_allocator(
        &self,
        pg_id: PgId,
        command: ExactPendingObjectMetadataCommand<'_>,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        self.finish_object_pg_pending_slot_inner(
            pg_id,
            command.command,
            work_budget,
            self,
            ObjectPendingCommandFinishContext {
                execution_route: MetadataCommandExecutionRoute::normal(),
                recovery_guard: None,
                finish_policy: ObjectPendingCommandFinishPolicy::AllocatorReinspectContention,
                convergence_requirement:
                    request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
            },
        )
        .map(PendingObjectMetadataCommandCompletion::into_outcome)
    }

    #[cfg(test)]
    pub(crate) fn test_reserve_next_object_version(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        key: &ObjectKey,
    ) -> Result<VersionId, ObjectPgActionError> {
        self.reserve_next_object_version(pg_id, bucket, key)
    }

    fn apply_exact_pending_object_metadata_command(
        &self,
        pg_id: PgId,
        command: ExactPendingObjectMetadataCommand<'_>,
    ) -> Result<(), ObjectPgActionError> {
        match self.apply_exact_pending_object_metadata_command_or_reinspect(pg_id, command)? {
            ExactPendingObjectMetadataCommandOutcome::Applied => Ok(()),
            ExactPendingObjectMetadataCommandOutcome::Reinspect => {
                Err(conflicting_pending_object_metadata_command(
                "abandoned pending object metadata command",
                ))
            }
        }
    }

    fn apply_exact_pending_object_metadata_command_or_reinspect(
        &self,
        pg_id: PgId,
        command: ExactPendingObjectMetadataCommand<'_>,
    ) -> Result<ExactPendingObjectMetadataCommandOutcome, ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(
            Duration::from_millis(request_ops::METADATA_COMMAND_APPLY_RETRY_BUDGET_MILLIS),
            None,
        )
        .for_operation("exact_pending_object_metadata_command_apply")
        .for_pg(pg_id);
        self.apply_exact_pending_object_metadata_command_or_reinspect_with_work_budget(
            pg_id,
            command,
            &mut work_budget,
        )
    }

    pub(super) fn apply_exact_pending_object_metadata_command_or_reinspect_with_work_budget(
        &self,
        pg_id: PgId,
        command: ExactPendingObjectMetadataCommand<'_>,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<ExactPendingObjectMetadataCommandOutcome, ObjectPgActionError> {
        let mut command = command.command.clone();
        loop {
            match self.finish_exact_pending_object_metadata_command_with_work_budget(
                pg_id,
                ExactPendingObjectMetadataCommand::for_checked_request(&command),
                work_budget,
            )? {
                PendingObjectMetadataCommandCompletion::PublishedPendingRecovery
                | PendingObjectMetadataCommandCompletion::TerminalCleanupPending { applied: true }
                    if matches!(command.payload(), MetadataCommandPayload::AbortMultipartUpload(abort)
                        if abort.cleanup.revokes_stream_shard_writes()) =>
                {
                    return Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery);
                }
                PendingObjectMetadataCommandCompletion::Applied
                | PendingObjectMetadataCommandCompletion::PublishedPendingRecovery
                | PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                    applied: true,
                } => {
                    return Ok(ExactPendingObjectMetadataCommandOutcome::Applied);
                }
                PendingObjectMetadataCommandCompletion::RetryPartialExactConflict(
                    current_command,
                ) => {
                    command = *current_command;
                    if let Err(error) = work_budget.sleep_after_contention(
                        "exact pending object metadata convergence budget exhausted",
                    ) {
                        match self.classify_pending_metadata_command_budget_exhaustion(
                            pg_id,
                            &command,
                            MetadataCommandRouteMode::Normal,
                            error,
                        )? {
                            request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                                return Ok(ExactPendingObjectMetadataCommandOutcome::Applied);
                            }
                            request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                                return Err(ObjectPgActionError::Store(error));
                            }
                        }
                    }
                }
                PendingObjectMetadataCommandCompletion::Abandoned
                | PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                    applied: false,
                } => {
                    return Ok(ExactPendingObjectMetadataCommandOutcome::Reinspect);
                }
            }
        }
    }

    fn drain_pending_object_metadata_command(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
    ) -> Result<(), ObjectPgActionError> {
        self.drain_pending_object_metadata_command_outcome(publisher, pg_id, command)
            .map(|_| ())
    }

    fn drain_pending_object_metadata_command_outcome_or_wait_with_work_budget(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        loop {
            match self.drain_pending_object_metadata_command_with_work_budget(
                publisher,
                pg_id,
                command,
                work_budget,
            ) {
                Ok(outcome) => return Ok(outcome),
                Err(
                    ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                    | ObjectPgActionError::MetadataCommandRecoveryTransferred,
                ) => match self.wait_for_metadata_command_recovery_resolution_with_work_budget(
                    pg_id,
                    command,
                    work_budget,
                )? {
                    MetadataCommandRecoveryWaiterOutcome::Applied => continue,
                    MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
                    | MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => {
                        return Ok(PendingMetadataCommandOutcome::Abandoned);
                    }
                    MetadataCommandRecoveryWaiterOutcome::StillPending => {
                        unreachable!(
                            "non-owning recovery wait must return only after the slot advances"
                        )
                    }
                },
                Err(error) => return Err(error),
            }
        }
    }

    fn drain_pending_object_metadata_command_outcome(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("metadata_command_publisher_drain")
            .for_pg(pg_id);
        self.drain_pending_object_metadata_command_with_work_budget(
            publisher,
            pg_id,
            command,
            &mut work_budget,
        )
    }

    fn drain_pending_object_metadata_command_with_work_budget(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        loop {
            #[cfg(test)]
            let force_partial_conflict =
                request_ops::maybe_force_pending_object_metadata_partial_conflict_hook(
                    self.metadata_command_apply_test_hook_scope_id(),
                    command,
                );
            #[cfg(not(test))]
            let force_partial_conflict = false;
            let outcome = if force_partial_conflict {
                #[cfg(test)]
                work_budget.expire_for_test();
                PendingMetadataCommandOutcome::RetryPartialExactConflict
            } else {
                self.drain_pending_object_metadata_command_outcome_with_work_budget(
                    publisher,
                    pg_id,
                    command,
                    work_budget,
                )?
            };
            match outcome {
                PendingMetadataCommandOutcome::Applied
                | PendingMetadataCommandOutcome::PublishedPendingRecovery
                | PendingMetadataCommandOutcome::Abandoned
                | PendingMetadataCommandOutcome::TerminalCleanupPending { .. } => {
                    return Ok(outcome);
                }
                PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                    // The exact command has crossed its publication boundary. A helper for a
                    // later request must keep converging that command rather than exposing its
                    // internal log race as contention on the later S3 operation.
                    if let Err(error) = work_budget.sleep_after_contention(
                        "partial pending object metadata convergence budget exhausted",
                    ) {
                        return Err(unrelated_pending_object_metadata_drain_error(match error {
                            StoreError::MetadataCommandContention { .. } | StoreError::MetadataCommandRetryWorkExhausted { .. } => {
                                let id = command.id();
                                ObjectPgActionError::Store(
                                    StoreError::MetadataCommandIrrevocableConvergencePending {
                                        pg_id: id.pg_id().get(),
                                        cluster_epoch: id.cluster_epoch(),
                                        log_index: id.log_index().get(),
                                    },
                                )
                            }
                            error => ObjectPgActionError::Store(error),
                        }));
                    }
                }
            }
        }
    }

    fn drain_pending_object_metadata_command_outcome_with_work_budget(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        self.drain_pending_object_metadata_command_outcome_with_work_budget_and_policy(
            publisher,
            pg_id,
            command,
            work_budget,
            PendingMetadataCommandDrainAdmissionPolicy::UnrelatedDrainer,
        )
    }

    fn drain_pending_object_metadata_command_outcome_for_semantic_projection_with_work_budget(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        self.drain_pending_object_metadata_command_outcome_with_work_budget_and_policy(
            publisher,
            pg_id,
            command,
            work_budget,
            PendingMetadataCommandDrainAdmissionPolicy::UnrelatedDrainerProjectOutcome,
        )
    }

    fn drain_pending_object_metadata_command_outcome_with_work_budget_and_policy(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
        admission_policy: PendingMetadataCommandDrainAdmissionPolicy,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut authority = MetadataCommandDrainAuthority::for_publisher(publisher, work_budget);
        let context = match admission_policy {
            PendingMetadataCommandDrainAdmissionPolicy::ExactCommandOwner => {
                PendingMetadataCommandDrainContext::exact(
                    request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
                )
            }
            PendingMetadataCommandDrainAdmissionPolicy::UnrelatedDrainer
            | PendingMetadataCommandDrainAdmissionPolicy::UnrelatedDrainerProjectOutcome => {
                PendingMetadataCommandDrainContext::unrelated(
                    request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
                    admission_policy,
                )
            }
        };
        let outcome = self.drain_pending_metadata_command_with_authority_inner(
            pg_id,
            command,
            &mut authority,
            self,
            context,
        )
        .map_err(unrelated_pending_object_metadata_drain_error)?;
        self.maybe_run_after_metadata_command_drain_hook();
        Ok(outcome)
    }

    #[cfg(test)]
    fn drain_pending_metadata_command_with_recovery_gate(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("metadata_command_test_recovery")
            .for_pg(pg_id);
        self.drain_pending_metadata_command_with_recovery_gate_and_work_budget(
            pg_id,
            command,
            &mut work_budget,
        )
    }

    #[cfg(test)]
    fn drain_pending_metadata_command_with_recovery_gate_and_work_budget(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut recovery_authority = MetadataCommandRecoveryDrainAuthority::new(work_budget);
        let mut authority = MetadataCommandDrainAuthority::for_recovery(&mut recovery_authority);
        let outcome = self.drain_pending_metadata_command_with_authority_inner(
            pg_id,
            command,
            &mut authority,
            self,
            PendingMetadataCommandDrainContext::exact(
                request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
            ),
        )?;
        self.maybe_run_after_metadata_command_drain_hook();
        Ok(outcome)
    }

    fn drain_pending_metadata_command_with_recovery_authority(
        &self,
        authority: &mut MetadataCommandRecoveryDrainAuthority<'_>,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        self.drain_pending_metadata_command_with_recovery_authority_and_requirement(
            authority,
            pg_id,
            command,
            request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
        )
    }

    fn drain_pending_metadata_command_with_recovery_authority_and_requirement(
        &self,
        authority: &mut MetadataCommandRecoveryDrainAuthority<'_>,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut drain_authority = MetadataCommandDrainAuthority::for_recovery(authority);
        let outcome = self.drain_pending_metadata_command_with_authority_inner(
            pg_id,
            command,
            &mut drain_authority,
            self,
            PendingMetadataCommandDrainContext::exact(convergence_requirement),
        )?;
        self.maybe_run_after_metadata_command_drain_hook();
        Ok(outcome)
    }

    fn drain_pending_metadata_command_with_local_recovery_route(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("metadata_command_local_recovery")
            .for_pg(pg_id);
        let mut recovery_authority =
            MetadataCommandRecoveryDrainAuthority::new(&mut work_budget);
        let mut authority = MetadataCommandDrainAuthority::for_recovery(&mut recovery_authority);
        self.drain_pending_metadata_command_with_authority_inner(
            pg_id,
            command,
            &mut authority,
            self,
            PendingMetadataCommandDrainContext::recovery(
                None,
                request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
            ),
        )
    }

    fn drain_pending_metadata_command_with_static_recovery_route(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        if !self.has_static_route_authority() {
            return Err(ObjectPgActionError::Store(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "static pending metadata command recovery",
                },
            ));
        }
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("metadata_command_static_recovery")
            .for_pg(pg_id);
        let mut recovery_authority =
            MetadataCommandRecoveryDrainAuthority::new(&mut work_budget);
        let mut authority = MetadataCommandDrainAuthority::for_recovery(&mut recovery_authority);
        self.drain_pending_metadata_command_with_authority_inner(
            pg_id,
            command,
            &mut authority,
            self,
            // A static route map has no external recovery authority. Its
            // storage-owned worker loaded this exact durable envelope from
            // the trusted primary, which is the authority needed to take over
            // a detached foreground flight.
            PendingMetadataCommandDrainContext::recovery(
                Some(command),
                request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
            ),
        )
    }

    #[cfg(test)]
    fn drain_pending_metadata_command_with_authorized_recovery_route(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        reservation_authority: &StorageCluster,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("metadata_command_authorized_recovery")
            .for_pg(pg_id);
        self.drain_pending_metadata_command_with_authorized_recovery_source_and_work_budget(
            pg_id,
            command,
            command,
            reservation_authority,
            &mut work_budget,
        )
    }

    fn drain_pending_metadata_command_with_authorized_recovery_source(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        authorized_source: &MetadataCommandEnvelope,
        reservation_authority: &StorageCluster,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("metadata_command_authorized_recovery")
            .for_pg(pg_id);
        self.drain_pending_metadata_command_with_authorized_recovery_source_and_work_budget(
            pg_id,
            command,
            authorized_source,
            reservation_authority,
            &mut work_budget,
        )
    }

    fn drain_pending_metadata_command_with_authorized_recovery_source_and_work_budget(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        authorized_source: &MetadataCommandEnvelope,
        reservation_authority: &StorageCluster,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let mut recovery_authority = MetadataCommandRecoveryDrainAuthority::new(work_budget);
        let mut authority = MetadataCommandDrainAuthority::for_recovery(&mut recovery_authority);
        self.drain_pending_metadata_command_with_authority_inner(
            pg_id,
            command,
            &mut authority,
            reservation_authority,
            PendingMetadataCommandDrainContext::recovery(
                Some(authorized_source),
                request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
            ),
        )
    }

    fn drain_pending_metadata_command_with_authority_inner(
        &self,
        pg_id: PgId,
        initial_command: &MetadataCommandEnvelope,
        authority: &mut MetadataCommandDrainAuthority<'_>,
        reservation_authority: &StorageCluster,
        context: PendingMetadataCommandDrainContext<'_>,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let route_mode = context.route_mode;
        let convergence_requirement = context.convergence_requirement;
        let admission_policy = context.admission_policy;
        let recovery_authorized_source = context.recovery_authorized_source.cloned();
        let mut command = initial_command.clone();
        loop {
            let runtime_state = self.local_map.runtime_state();
            let recovery = match (route_mode, recovery_authorized_source.as_ref()) {
                (MetadataCommandRouteMode::Recovery, Some(authorized_source)) => runtime_state
                    .join_authorized_metadata_command_recovery_until(
                        pg_id,
                        &command,
                        authorized_source,
                        authority.work_budget().deadline(),
                    ),
                (MetadataCommandRouteMode::Normal, _)
                    if admission_policy.requests_authorized_recovery_handoff() =>
                {
                    runtime_state.join_metadata_command_recovery_as_unrelated_drainer_until(
                        pg_id,
                        &command,
                        authority.work_budget().deadline(),
                    )
                }
                _ => runtime_state.join_metadata_command_recovery_until(
                    pg_id,
                    &command,
                    authority.work_budget().deadline(),
                ),
            };
            let recovery_guard = match recovery {
                MetadataCommandRecoveryAdmission::Leader(guard) => {
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::Leader,
                        0,
                    );
                    guard
                }
                MetadataCommandRecoveryAdmission::AwaitingAuthorizedRecovery {
                    wait_us,
                    lineage_tip,
                    resolution,
                    ..
                } => {
                    command = lineage_tip;
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::Waited,
                        wait_us,
                    );
                    self.emit_pending_slot_action_for_command(
                        pg_id,
                        &command,
                        "drain_awaiting_authorized_recovery",
                    );
                    if admission_policy.projects_retained_outcome() {
                        if let Some(MetadataCommandRecoveryResolution::Outcome(outcome)) =
                            resolution
                        {
                            return observed_pending_metadata_command_outcome_for_drain_policy(
                                outcome,
                                admission_policy,
                            );
                        }
                    }
                    return Err(
                        ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery,
                    );
                }
                MetadataCommandRecoveryAdmission::Waited {
                    wait_us,
                    lineage_tip,
                    resolution,
                    ..
                } => {
                    command = lineage_tip;
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::Waited,
                        wait_us,
                    );
                    self.emit_pending_slot_action_for_command(pg_id, &command, "drain_wait");
                    if let Some(resolution) = resolution {
                        if let MetadataCommandRecoveryResolution::Outcome(outcome) = resolution {
                            return observed_pending_metadata_command_outcome_for_drain_policy(
                                outcome,
                                admission_policy,
                            );
                        }
                        return Err(metadata_command_recovery_resolution_error(
                            &command,
                            resolution,
                        )
                        .expect("irreversible recovery resolution must produce an error"));
                    }
                    if let Err(error) = authority
                        .work_budget()
                        .check("pending command recovery wait budget exhausted")
                    {
                        match self.classify_pending_metadata_command_budget_exhaustion_with_requirement(
                            pg_id,
                            &command,
                            route_mode,
                            convergence_requirement,
                            error,
                        )? {
                            request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                                return observed_pending_metadata_command_outcome_for_drain_policy(
                                    PendingMetadataCommandOutcome::PublishedPendingRecovery,
                                    admission_policy,
                                );
                            }
                            request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                                return Err(ObjectPgActionError::Store(error));
                            }
                        }
                    }
                    let waiter_outcome = loop {
                        match self.pending_command_recovery_waiter_outcome_with_route_mode_until(
                            pg_id,
                            &command,
                            route_mode,
                            authority.work_budget().deadline(),
                        ) {
                            Ok(outcome) => break outcome,
                            Err(waiter_error) => {
                                if let Err(error) = authority
                                    .work_budget()
                                    .check("pending command recovery wait budget exhausted")
                                {
                                    match self
                                        .classify_pending_metadata_command_budget_exhaustion_with_requirement(
                                            pg_id,
                                            &command,
                                            route_mode,
                                            convergence_requirement,
                                            error,
                                        )?
                                    {
                                        request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                                            return observed_pending_metadata_command_outcome_for_drain_policy(
                                                PendingMetadataCommandOutcome::PublishedPendingRecovery,
                                                admission_policy,
                                            );
                                        }
                                        request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                                            return Err(ObjectPgActionError::Store(error));
                                        }
                                    }
                                }
                                if request_ops::object_pg_action_error_is_retryable_command_observation(
                                    &waiter_error,
                                ) {
                                    if let Err(error) = authority
                                        .work_budget()
                                        .sleep_after_contention(
                                            "pending command recovery waiter observation budget exhausted",
                                        )
                                    {
                                        match self
                                            .classify_pending_metadata_command_budget_exhaustion_with_requirement(
                                                pg_id,
                                                &command,
                                                route_mode,
                                                convergence_requirement,
                                                error,
                                            )?
                                        {
                                            request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                                                return observed_pending_metadata_command_outcome_for_drain_policy(
                                                    PendingMetadataCommandOutcome::PublishedPendingRecovery,
                                                    admission_policy,
                                                );
                                            }
                                            request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                                                return Err(ObjectPgActionError::Store(error));
                                            }
                                        }
                                    }
                                    continue;
                                }
                                return Err(waiter_error);
                            }
                        }
                    };
                    self.emit_metadata_command_recovery_outcome_for_command(
                        pg_id,
                        &command,
                        waiter_outcome.metric_label(),
                    );
                    match waiter_outcome {
                        MetadataCommandRecoveryWaiterOutcome::StillPending => continue,
                        MetadataCommandRecoveryWaiterOutcome::Applied => {
                            return Ok(PendingMetadataCommandOutcome::Applied);
                        }
                        MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
                        | MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => {
                            return Ok(PendingMetadataCommandOutcome::Abandoned);
                        }
                    }
                }
                MetadataCommandRecoveryAdmission::TimedOut {
                    wait_us,
                    lineage_tip,
                    resolution,
                    ..
                } => {
                    command = lineage_tip;
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::TimedOut,
                        wait_us,
                    );
                    self.emit_metadata_command_recovery_outcome_for_command(
                        pg_id,
                        &command,
                        "timed_out",
                    );
                    self.emit_pending_slot_action_for_command(pg_id, &command, "drain_timeout");
                    #[cfg(test)]
                    request_ops::maybe_run_pending_command_recovery_timeout_hook(
                        self.metadata_command_apply_test_hook_scope_id(),
                        &command,
                        authority.work_budget(),
                    );
                    if let Some(resolution) = resolution {
                        if let MetadataCommandRecoveryResolution::Outcome(outcome) = resolution {
                            return observed_pending_metadata_command_outcome_for_drain_policy(
                                outcome,
                                admission_policy,
                            );
                        }
                        let error = metadata_command_recovery_resolution_error(
                            &command,
                            resolution,
                        )
                        .expect("irreversible recovery resolution must produce an error");
                        if authority
                            .work_budget()
                            .sleep_after_contention(
                                "authorized metadata command recovery handoff budget exhausted",
                            )
                            .is_ok()
                        {
                            continue;
                        }
                        return Err(error);
                    }
                    if let Err(error) = authority
                        .work_budget()
                        .sleep_after_contention("pending command recovery retry budget exhausted")
                    {
                        match self.classify_pending_metadata_command_budget_exhaustion_with_requirement(
                            pg_id,
                            &command,
                            route_mode,
                            convergence_requirement,
                            error,
                        )? {
                            request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                                return observed_pending_metadata_command_outcome_for_drain_policy(
                                    PendingMetadataCommandOutcome::PublishedPendingRecovery,
                                    admission_policy,
                                );
                            }
                            request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                                return Err(ObjectPgActionError::Store(error));
                            }
                        }
                    }
                    continue;
                }
            };
            self.emit_pending_slot_action_for_command(pg_id, &command, "drain_attempt");
            #[cfg(test)]
            request_ops::maybe_run_pending_object_metadata_command_drain_attempt_hook(
                self.metadata_command_apply_test_hook_scope_id(),
                &command,
                authority.work_budget(),
            )?;
            let mut leader = authority
                .admit_leader(recovery_guard, pg_id, &command)
                .map_err(ObjectPgActionError::Store)?;
            let finish_context = match route_mode {
                MetadataCommandRouteMode::Normal => PendingMetadataCommandDrainContext {
                    route_mode,
                    recovery_authorized_source: None,
                    convergence_requirement,
                    admission_policy,
                },
                MetadataCommandRouteMode::Recovery => PendingMetadataCommandDrainContext::recovery(
                    recovery_authorized_source.as_ref(),
                    convergence_requirement,
                ),
            };
            let outcome = self.finish_pending_metadata_command_with_recovery_leader(
                pg_id,
                &command,
                &mut leader,
                reservation_authority,
                finish_context,
            );
            match outcome {
                Ok(outcome) => {
                    self.emit_metadata_command_recovery_outcome_for_command(
                        pg_id,
                        &command,
                        outcome.metric_label(),
                    );
                    let relinquished =
                        self.complete_metadata_command_recovery_leader(leader, outcome);
                    if outcome.retains_pending_slot()
                        && admission_policy.requests_authorized_recovery_handoff()
                    {
                        debug_assert!(
                            relinquished,
                            "unrelated nonterminal object command must retain its recovery flight"
                        );
                    }
                    return relinquished_pending_metadata_command_outcome_for_drain_policy(
                        outcome,
                        admission_policy,
                    );
                }
                Err(error)
                    if matches!(route_mode, MetadataCommandRouteMode::Normal)
                        && metadata_command_irreversible_resolution(&error).is_some() =>
                {
                    // A publisher draining someone else's command cannot claim its exact
                    // outcome. Preserve the flight for authority-backed recovery and let the
                    // publisher boundary expose ordinary retryable contention.
                    leader.mark_irreversible_handoff(
                        metadata_command_irreversible_resolution(&error)
                            .expect("guard requires typed irreversible uncertainty"),
                    );
                    self.relinquish_metadata_command_recovery_leader(leader);
                    return Err(ObjectPgActionError::MetadataCommandRecoveryTransferred);
                }
                Err(error) if leader.lineage_advanced_from(&command) => {
                    self.relinquish_metadata_command_recovery_leader(leader);
                    return Err(error);
                }
                Err(error)
                    if matches!(route_mode, MetadataCommandRouteMode::Normal)
                        && request_ops::object_pg_action_error_requires_metadata_command_recovery_route(
                            &error,
                        ) =>
                {
                    self.relinquish_metadata_command_recovery_leader(leader);
                    return Err(ObjectPgActionError::MetadataCommandRecoveryTransferred);
                }
                Err(error)
                    if matches!(route_mode, MetadataCommandRouteMode::Recovery)
                        && recovery_authorized_source.is_some()
                        && (request_ops::object_pg_action_error_is_retryable_command_observation(
                            &error,
                        ) || metadata_command_irreversible_resolution(&error).is_some()) =>
                {
                    self.relinquish_metadata_command_recovery_leader(leader);
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn classify_pending_metadata_command_budget_exhaustion(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        route_mode: MetadataCommandRouteMode,
        budget_error: StoreError,
    ) -> Result<request_ops::MetadataCommandBudgetExhaustionOutcome, ObjectPgActionError> {
        self.classify_pending_metadata_command_budget_exhaustion_with_requirement(
            pg_id,
            command,
            route_mode,
            request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
            budget_error,
        )
    }

    fn classify_pending_metadata_command_budget_exhaustion_with_requirement(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        route_mode: MetadataCommandRouteMode,
        convergence_requirement: request_ops::MetadataCommandConvergenceRequirement,
        budget_error: StoreError,
    ) -> Result<request_ops::MetadataCommandBudgetExhaustionOutcome, ObjectPgActionError> {
        self.classify_metadata_command_budget_exhaustion_with_route_mode(
            pg_id,
            command,
            route_mode,
            convergence_requirement,
            budget_error,
        )
        .map_err(bucket_snapshot_error_to_object_pg_action_error)
    }

    fn finish_direct_put_after_pending_command_uncertainty(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        command: &MetadataCommandEnvelope,
        fallback_error: ObjectPgActionError,
    ) -> Result<request_ops::NewObjectMetadataCommandApplyOutcome, ObjectPgActionError> {
        self.finish_new_object_metadata_command_after_uncertainty(
            pg_id,
            bucket,
            command,
            fallback_error,
            None,
        )
    }

    // An initial positive observation is sufficient. A negative observation
    // cannot transfer cleanup authority across the gap before reading the slot.
    fn observe_put_pending_install_until(
        &self,
        command: &mut MetadataCommandEnvelope,
        install_deadline: Instant,
        confirmation_deadline: Instant,
    ) -> Result<PutInstallObservation, ObjectPgActionError> {
        let pg_id = command.id().pg_id();
        let mut observation_retries = 0;
        let publication = loop {
            let publication = match self.metadata_command_publication_state_on_acting_set_until(
                pg_id,
                command,
                MetadataCommandRouteMode::Normal,
                confirmation_deadline,
            ) {
                Ok(publication) => publication,
                Err(error) => {
                    return Err(Self::put_pending_install_confirmation_error(
                        command,
                        bucket_snapshot_error_to_object_pg_action_error(error),
                    ));
                }
            };
            if publication != MetadataCommandPublicationState::IrrevocableUnconfirmed {
                break publication;
            }
            if !sleep_after_metadata_contention_retry_until(
                "confirm_put_pending_install",
                Some(pg_id),
                "PUT pending install publication observation blocked",
                &mut observation_retries,
                confirmation_deadline,
            ) {
                return Err(Self::object_metadata_command_outcome_unconfirmed_error(
                    command,
                ));
            }
        };
        match publication {
            MetadataCommandPublicationState::Published => Ok(PutInstallObservation::Published),
            MetadataCommandPublicationState::PublicationStarted
            | MetadataCommandPublicationState::Witnessed
            | MetadataCommandPublicationState::PublicationUnconfirmed => {
                Err(Self::object_metadata_command_irrevocable_error(command))
            }
            MetadataCommandPublicationState::IrrevocableUnconfirmed => Err(
                Self::object_metadata_command_outcome_unconfirmed_error(command),
            ),
            MetadataCommandPublicationState::NotPublished => {
                #[cfg(any(test, feature = "test-hooks"))]
                let _ = retry_test_control::put_command_work_action(
                    self,
                    command,
                    PutWorkflowTestPoint::PutAfterUnpublishedObservation,
                );
                self.resolve_put_install_under_primary_lock(
                    command,
                    install_deadline,
                    confirmation_deadline,
                )
                .map_err(|error| Self::put_pending_install_confirmation_error(command, error))
            }
        }
    }

    fn resolve_put_install_under_primary_lock(
        &self,
        command: &mut MetadataCommandEnvelope,
        install_deadline: Instant,
        deadline: Instant,
    ) -> Result<PutInstallObservation, ObjectPgActionError> {
        let pg_id = command.id().pg_id();
        let epoch = command.id().cluster_epoch();
        let pg_lock = self
            .local_map
            .runtime_state()
            .metadata_command_pg_lock(pg_id);
        let install_expired = Instant::now() >= install_deadline;
        let current = {
            let _guard = lock_metadata_command_pg_until(&pg_lock, deadline)
                .ok_or_else(|| Self::object_metadata_command_outcome_unconfirmed_error(command))?;
            let primary = self.local_map.metadata_pg_primary_node(epoch, pg_id)?;
            let section = primary
                .metadata_command_recovery_client()
                .open_metadata_command_recovery_critical_section_until(pg_id, epoch, deadline)?;
            let pending = section.pending_metadata_command_envelope_until(deadline)?;
            if pending.as_ref() == Some(command) {
                // Resume the exact owner. Any subsequent abandonment must
                // still fence publication and durably record its tombstone.
                return Ok(PutInstallObservation::ExactPending);
            }

            // The primary section excludes publication, abandonment, replacement
            // and slot removal across both observations, including other frontends.
            let state = self
                .reconstruct_metadata_command_publication_state_with_held_primary_until(
                    pg_id,
                    command,
                    MetadataCommandRouteMode::Normal,
                    HeldPrimaryMetadataCommandObservation {
                        node_id: primary.node_id(),
                        result: section
                            .applied_metadata_command_log_entry_hashes_until(command, deadline),
                        abandonment: section
                            .metadata_command_abandon_acceptance_until(command, deadline),
                        publication_started: section
                            .pending_metadata_command_publication_started_until(command, deadline),
                    },
                    deadline,
                )
                .map_err(bucket_snapshot_error_to_object_pg_action_error)?;
            match state {
                MetadataCommandPublicationState::Published => {
                    return Ok(PutInstallObservation::Published)
                }
                MetadataCommandPublicationState::PublicationStarted
                | MetadataCommandPublicationState::Witnessed
                | MetadataCommandPublicationState::PublicationUnconfirmed => {
                    return Err(Self::object_metadata_command_irrevocable_error(command));
                }
                MetadataCommandPublicationState::IrrevocableUnconfirmed => {
                    return Err(Self::object_metadata_command_outcome_unconfirmed_error(
                        command,
                    ));
                }
                MetadataCommandPublicationState::NotPublished => {}
            }
            // A command can leave its slot only after a terminal record or
            // reissue. The primary watermark includes checkpointed entries.
            // An empty slot also needs the original dispatch deadline to
            // have expired before this section was acquired, so a delayed
            // insertion cannot succeed after we release it.
            let installation_blocked = match &pending {
                None => install_expired,
                // An unrelated owner of this same index fences it until a
                // durable terminal entry does. A later slot proves nothing.
                Some(current) => {
                    current.id() == command.id()
                        && Self::put_contender_has_disjoint_ownership(command, current)
                }
            };
            if installation_blocked
                && section.max_metadata_command_log_index_until(deadline)?
                    < command.id().log_index().get()
            {
                return Ok(PutInstallObservation::InstallationExcluded);
            }
            pending
                .ok_or_else(|| Self::object_metadata_command_outcome_unconfirmed_error(command))?
        };
        // Certification performs its own RPCs outside the critical section.
        // It may only retain command ownership, never hand it to the caller.
        if !self
            .pending_metadata_command_is_certified_reissue_until(pg_id, command, &current, deadline)
            .map_err(bucket_snapshot_error_to_object_pg_action_error)?
        {
            return Err(Self::object_metadata_command_outcome_unconfirmed_error(
                command,
            ));
        }
        *command = current;
        Ok(PutInstallObservation::ExactPending)
    }

    fn put_contender_has_disjoint_ownership(
        command: &MetadataCommandEnvelope,
        other: &MetadataCommandEnvelope,
    ) -> bool {
        let MetadataCommandPayload::CommitDirectPutObject(put) = command.payload() else {
            return false;
        };
        if other
            .payload()
            .bucket_write_reservation_route_dependencies()
            .any(|proof| proof.reservation_id == put.bucket_write_reservation.reservation_id)
        {
            return false;
        }
        // Only a buffered PUT can reclaim a single staged payload here.
        let [segment] = put.segments.as_slice() else {
            return false;
        };
        match other.payload() {
            MetadataCommandPayload::ReserveObjectGeneration(reserve) => {
                reserve.reservation_id != put.generation_reservation_id
            }
            MetadataCommandPayload::ReleaseObjectGeneration(release) => {
                release.reservation_id != put.generation_reservation_id
            }
            MetadataCommandPayload::CommitDirectPutObject(contender) => {
                contender.generation_reservation_id != put.generation_reservation_id
                    && !contender.segments.iter().any(|other| {
                        segment.data_pg_id == other.data_pg_id
                            && segment.segment_okh == other.segment_okh
                            && segment.segment_vid == other.segment_vid
                    })
            }
            _ => true,
        }
    }

    fn put_pending_install_confirmation_error(
        command: &MetadataCommandEnvelope,
        error: ObjectPgActionError,
    ) -> ObjectPgActionError {
        if !request_ops::object_pg_action_error_is_retryable_command_observation(&error) {
            return error;
        }
        Self::object_metadata_command_outcome_unconfirmed_error(command)
    }

    fn finish_pending_metadata_command_with_recovery_leader(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        leader: &mut MetadataCommandRecoveryLeader<'_>,
        reservation_authority: &StorageCluster,
        context: PendingMetadataCommandDrainContext<'_>,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        let PendingMetadataCommandDrainContext {
            route_mode,
            recovery_authorized_source,
            convergence_requirement,
            admission_policy: _,
        } = context;
        let abandoned_predecessor = leader.abandoned_predecessor();
        let root_is_abandoned = leader.root_is_abandoned();
        if Self::metadata_command_is_bucket_pg_command(command) {
            let outcome = match route_mode {
                    MetadataCommandRouteMode::Normal => self
                        .finish_pending_metadata_command_to_acting_set_under_recovery_leader_with_work_budget(
                            pg_id,
                            command,
                            false,
                            leader,
                            convergence_requirement,
                        ),
                    MetadataCommandRouteMode::Recovery => {
                        self.finish_pending_metadata_command_to_acting_set_for_recovery_with_work_budget(
                            pg_id,
                            command,
                            false,
                            recovery_authorized_source,
                            leader,
                            convergence_requirement,
                        )
                    }
                }
                .map_err(bucket_snapshot_error_to_object_pg_action_error)?;
            Ok(match outcome {
                request_ops::FinishPendingMetadataCommandResult::Applied => {
                    PendingMetadataCommandOutcome::Applied
                }
                request_ops::FinishPendingMetadataCommandResult::PublishedPendingRecovery => {
                    PendingMetadataCommandOutcome::PublishedPendingRecovery
                }
                request_ops::FinishPendingMetadataCommandResult::Abandoned => {
                    PendingMetadataCommandOutcome::Abandoned
                }
                request_ops::FinishPendingMetadataCommandResult::TerminalCleanupPending {
                    applied,
                } => PendingMetadataCommandOutcome::TerminalCleanupPending { applied },
                request_ops::FinishPendingMetadataCommandResult::RetryPartialExactConflict => {
                    PendingMetadataCommandOutcome::RetryPartialExactConflict
                }
            })
        } else {
            #[cfg(feature = "test-publication-handoff")]
            if route_mode == MetadataCommandRouteMode::Recovery {
                crate::publication_request::handoff::hold_before_apply(command);
            }
            let (work_budget, proof, recovery_guard) = leader.parts_with_guard();
            let completion = self.finish_object_pg_pending_slot_inner(
                pg_id,
                command,
                work_budget,
                reservation_authority,
                ObjectPendingCommandFinishContext {
                    execution_route: match route_mode {
                        MetadataCommandRouteMode::Normal => {
                            MetadataCommandExecutionRoute::normal()
                        }
                        MetadataCommandRouteMode::Recovery => {
                            MetadataCommandExecutionRoute::recovery(
                                proof,
                                recovery_authorized_source,
                                abandoned_predecessor.as_ref(),
                            )
                        }
                    },
                    recovery_guard: Some(recovery_guard),
                    finish_policy:
                        ObjectPendingCommandFinishPolicy::AbandonZeroApplyStaleReservation,
                    convergence_requirement,
                },
            )?;
            if root_is_abandoned {
                let predecessor = abandoned_predecessor.as_ref().ok_or({
                    ObjectPgActionError::Store(StoreError::RouteCapabilitySubjectMismatch {
                        operation: "metadata-command-recovery-abandoned-root-context",
                    })
                })?;
                return match completion {
                    PendingObjectMetadataCommandCompletion::Applied => {
                        self.after_object_metadata_command_abandoned_payload_cleanup(predecessor)?;
                        Ok(PendingMetadataCommandOutcome::Abandoned)
                    }
                    PendingObjectMetadataCommandCompletion::PublishedPendingRecovery
                    | PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                        applied: true,
                    } => {
                        self.after_object_metadata_command_abandoned_payload_cleanup(predecessor)?;
                        Ok(PendingMetadataCommandOutcome::TerminalCleanupPending {
                            applied: false,
                        })
                    }
                    PendingObjectMetadataCommandCompletion::Abandoned
                    | PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                        applied: false,
                    }
                    | PendingObjectMetadataCommandCompletion::RetryPartialExactConflict(_) => {
                        Err(conflicting_pending_object_metadata_command(
                            "certified abandoned-command cleanup did not apply",
                        ))
                    }
                };
            }
            #[cfg(feature = "test-publication-handoff")]
            if route_mode == MetadataCommandRouteMode::Recovery
                && matches!(completion, PendingObjectMetadataCommandCompletion::Applied)
            {
                crate::publication_request::handoff::record(command, "applied");
            }
            Ok(completion.into_outcome())
        }
    }

    #[cfg(test)]
    fn pending_command_recovery_waiter_outcome(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
    ) -> Result<MetadataCommandRecoveryWaiterOutcome, ObjectPgActionError> {
        self.pending_command_recovery_waiter_outcome_with_route_mode(
            pg_id,
            command,
            MetadataCommandRouteMode::Normal,
        )
    }

    #[cfg(test)]
    fn pending_command_recovery_waiter_outcome_with_route_mode(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        route_mode: MetadataCommandRouteMode,
    ) -> Result<MetadataCommandRecoveryWaiterOutcome, ObjectPgActionError> {
        let deadline = Instant::now()
            .checked_add(request_ops::METADATA_COMMAND_PUBLICATION_CONFIRM_BUDGET)
            .unwrap_or_else(Instant::now);
        self.pending_command_recovery_waiter_outcome_with_route_mode_until(
            pg_id, command, route_mode, deadline,
        )
    }

    fn pending_command_recovery_waiter_outcome_with_route_mode_until(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        route_mode: MetadataCommandRouteMode,
        deadline: Instant,
    ) -> Result<MetadataCommandRecoveryWaiterOutcome, ObjectPgActionError> {
        let runtime = self.local_map.runtime_state();
        let complete_handoff = runtime.pending_handoff_completion(pg_id, command);
        let pending = self.pending_metadata_command_for_bucket_with_route_mode_until(
            pg_id,
            command.bucket_name(),
            route_mode,
            command.id().cluster_epoch(),
            deadline,
        )?;
        if pending.as_ref() == Some(command) {
            return Ok(MetadataCommandRecoveryWaiterOutcome::StillPending);
        }
        let proof = self.metadata_command_terminal_proof_after_slot_change(
            command, route_mode, deadline, complete_handoff.is_some(),
        )?;
        let applied = matches!(proof, Some(local::HandoffTipProof::Applied));
        if let (Some(complete), Some(proof)) = (complete_handoff, proof) {
            complete(proof);
        }
        if applied {
            return Ok(MetadataCommandRecoveryWaiterOutcome::Applied);
        }
        if pending.is_some() {
            Ok(MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied)
        } else {
            Ok(MetadataCommandRecoveryWaiterOutcome::MissingNotApplied)
        }
    }

    fn metadata_command_terminal_proof_after_slot_change(
        &self,
        command: &MetadataCommandEnvelope,
        route_mode: MetadataCommandRouteMode,
        deadline: Instant,
        check_abandonment: bool,
    ) -> Result<Option<local::HandoffTipProof>, ObjectPgActionError> {
        let pg_id = command.id().pg_id();
        if self
            .metadata_command_is_applied_on_all_acting_nodes_with_route_mode_and_deadline(
                pg_id,
                command,
                route_mode,
                Some(deadline),
            )
            .map_err(bucket_snapshot_error_to_object_pg_action_error)?
        {
            return Ok(Some(local::HandoffTipProof::Applied));
        }
        if check_abandonment
            && self.metadata_command_abandoned_on_all_acting_nodes_until(
                pg_id, command, route_mode, deadline,
            )?
        {
            return Ok(Some(local::HandoffTipProof::Abandoned));
        }
        Ok(None)
    }

    pub(super) fn wait_for_transferred_metadata_command_with_work_budget(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        self.wait_for_metadata_command_recovery_resolution_with_work_budget(
            pg_id,
            command,
            work_budget,
        )
        .map(|_| ())
    }

    fn wait_for_same_object_direct_put_recovery_with_work_budget(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<bool, ObjectPgActionError> {
        match self.wait_for_metadata_command_recovery_resolution_with_work_budget(
            pg_id,
            command,
            work_budget,
        )? {
            MetadataCommandRecoveryWaiterOutcome::Applied => Ok(true),
            MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
            | MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => Ok(false),
            MetadataCommandRecoveryWaiterOutcome::StillPending => {
                unreachable!("non-owning recovery wait must return only after the slot advances")
            }
        }
    }

    fn wait_for_metadata_command_recovery_resolution_with_work_budget(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<MetadataCommandRecoveryWaiterOutcome, ObjectPgActionError> {
        loop {
            work_budget
                .check("transferred metadata command recovery wait budget exhausted")
                .map_err(ObjectPgActionError::Store)?;
            let outcome = match self
                .pending_command_recovery_waiter_outcome_with_route_mode_until(
                    pg_id,
                    command,
                    MetadataCommandRouteMode::Normal,
                    work_budget.deadline(),
                ) {
                Ok(outcome) => outcome,
                Err(error)
                    if request_ops::object_pg_action_error_is_retryable_command_observation(
                        &error,
                    ) =>
                {
                    work_budget
                        .sleep_after_contention(
                            "transferred metadata command recovery observation budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            self.emit_metadata_command_recovery_outcome_for_command(
                pg_id,
                command,
                outcome.metric_label(),
            );
            match outcome {
                MetadataCommandRecoveryWaiterOutcome::StillPending => {
                    work_budget
                        .sleep_after_contention(
                            "transferred metadata command recovery wait budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                }
                MetadataCommandRecoveryWaiterOutcome::Applied
                | MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
                | MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => {
                    return Ok(outcome);
                }
            }
        }
    }

    fn metadata_command_recovery_applied_collectable_object_command(
        command: &MetadataCommandEnvelope,
        outcome: PendingMetadataCommandOutcome,
    ) -> bool {
        outcome.is_logically_applied() && !Self::metadata_command_is_bucket_pg_command(command)
    }

    fn finish_object_pg_pending_slot_requiring_convergence_with_work_budget(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<PendingMetadataCommandOutcome, ObjectPgActionError> {
        self.finish_object_pg_pending_slot_inner(
            pg_id,
            command,
            work_budget,
            self,
            ObjectPendingCommandFinishContext {
                execution_route: MetadataCommandExecutionRoute::normal(),
                recovery_guard: None,
                finish_policy: ObjectPendingCommandFinishPolicy::Standard,
                convergence_requirement:
                    request_ops::MetadataCommandConvergenceRequirement::RequireAllReplicas,
            },
        )
        .map(PendingObjectMetadataCommandCompletion::into_outcome)
    }

    fn finish_object_pg_pending_slot_inner(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
        reservation_authority: &StorageCluster,
        finish_context: ObjectPendingCommandFinishContext<'_>,
    ) -> Result<PendingObjectMetadataCommandCompletion, ObjectPgActionError> {
        let ObjectPendingCommandFinishContext {
            mut execution_route,
            recovery_guard,
            finish_policy,
            convergence_requirement,
        } = finish_context;
        execution_route
            .require_command(pg_id, command)
            .map_err(ObjectPgActionError::Store)?;
        let route_mode = execution_route.mode;
        let recovery_authorized_source = execution_route.recovery_authorized_source.cloned();
        let recovery_abandoned_source = execution_route.recovery_abandoned_source.cloned();
        let mut command = command.clone();
        let mut apply_progress = request_ops::MetadataCommandApplyProgress::Abortable;
        loop {
            command.payload().validate_terminal_generation_owner()
                .map_err(ObjectPgActionError::Store)?;
            if let Err(error) =
                work_budget.check("object metadata pending command apply budget exhausted")
            {
                match self.classify_pending_metadata_command_budget_exhaustion_with_requirement(
                    pg_id,
                    &command,
                    route_mode,
                    convergence_requirement,
                    error,
                )? {
                    request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                        return Ok(
                            PendingObjectMetadataCommandCompletion::PublishedPendingRecovery,
                        );
                    }
                    request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                        return Err(ObjectPgActionError::Store(error));
                    }
                }
            }
            let command_bucket = command.bucket_name();
            let abandoned_on_acting_set = if apply_progress.is_abortable() {
                match route_mode {
                    MetadataCommandRouteMode::Normal => {
                        self.metadata_command_has_abandoned_log_on_acting_set_until(
                            &command,
                            work_budget.deadline(),
                        )
                    }
                    MetadataCommandRouteMode::Recovery => self
                        .metadata_command_has_abandoned_log_on_acting_set_for_recovery_until(
                            execution_route.recovery_proof(),
                            &command,
                            recovery_authorized_source.as_ref(),
                            recovery_abandoned_source.as_ref(),
                            work_budget.deadline(),
                        ),
                }
            } else {
                Ok(false)
            };
            let abandoned_on_acting_set = match self
                .resolve_metadata_command_abandonment_observation(
                    pg_id,
                    &command,
                    route_mode,
                    convergence_requirement,
                    abandoned_on_acting_set,
                    work_budget,
                )
                .map_err(bucket_snapshot_error_to_object_pg_action_error)?
            {
                request_ops::MetadataCommandAbandonmentObservation::Observed(abandoned) => {
                    abandoned
                }
                request_ops::MetadataCommandAbandonmentObservation::Retry => continue,
                request_ops::MetadataCommandAbandonmentObservation::PublishedPendingRecovery => {
                    return Ok(
                        PendingObjectMetadataCommandCompletion::PublishedPendingRecovery,
                    );
                }
            };
            if abandoned_on_acting_set {
                let record_result = match route_mode {
                    MetadataCommandRouteMode::Normal => self
                        .record_abandoned_metadata_command_to_acting_set_until(
                            &command,
                            work_budget.deadline(),
                        ),
                    MetadataCommandRouteMode::Recovery => self
                        .record_abandoned_metadata_command_to_acting_set_for_recovery_until(
                            execution_route.recovery_proof(),
                            &command,
                            recovery_authorized_source.as_ref(),
                            recovery_abandoned_source.as_ref(),
                            work_budget.deadline(),
                        ),
                };
                record_result.map_err(|error| {
                    bucket_snapshot_error_to_object_pg_action_error(error.source)
                })?;
                let cleanup = self.complete_abandoned_object_metadata_command(
                    pg_id,
                    &command,
                    reservation_authority,
                    work_budget,
                    ObjectPendingCommandCleanupContext {
                        execution_route,
                        recovery_guard,
                        convergence_requirement,
                    },
                )?;
                return Ok(if cleanup == request_ops::PendingMetadataCommandTerminalCleanup::Deferred {
                    PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                        applied: false,
                    }
                } else {
                    PendingObjectMetadataCommandCompletion::Abandoned
                });
            }
            let apply_result = self.apply_metadata_command_to_acting_set_with_route_mode_until(
                &command,
                execution_route,
                reservation_authority,
                apply_progress,
                work_budget.deadline(),
            );
            if let Err(error) = &apply_result {
                apply_progress = apply_progress.merge(error.progress);
            }
            match apply_result {
                Ok(outcome) => {
                    if outcome == request_ops::MetadataCommandApplyOutcome::PublishedPendingRecovery
                        && convergence_requirement
                            == request_ops::MetadataCommandConvergenceRequirement::RequireAllReplicas
                    {
                        let id = command.id();
                        return Err(ObjectPgActionError::Store(
                            StoreError::MetadataCommandDependencyConvergencePending {
                                pg_id: id.pg_id().get(),
                                cluster_epoch: id.cluster_epoch(),
                                log_index: id.log_index().get(),
                            },
                        ));
                    }
                    if outcome == request_ops::MetadataCommandApplyOutcome::Converged {
                        if let Some(recovery_guard) = recovery_guard {
                            recovery_guard.record_outcome(
                                PendingMetadataCommandOutcome::TerminalCleanupPending {
                                    applied: true,
                                },
                            );
                        }
                        if !self
                            .complete_applied_metadata_command_terminal_cleanup(
                                pg_id, &command, reservation_authority,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?
                        {
                            self.after_object_metadata_command_applied(&command);
                            return Ok(
                                PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                                    applied: true,
                                },
                            );
                        }
                        let cleanup = match route_mode {
                                MetadataCommandRouteMode::Normal => self
                                    .remove_pending_metadata_command_for_bucket(
                                        pg_id,
                                        command_bucket,
                                        &command,
                                    ),
                                MetadataCommandRouteMode::Recovery => self
                                    .remove_pending_metadata_command_for_bucket_recovery(
                                        execution_route,
                                        pg_id,
                                        command_bucket,
                                        &command,
                                        work_budget,
                                    ),
                        }
                        .map_err(ObjectPgActionError::from)?;
                        if cleanup == request_ops::PendingMetadataCommandTerminalCleanup::Deferred {
                            self.after_object_metadata_command_applied(&command);
                            return Ok(
                                PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                                    applied: true,
                                },
                            );
                        }
                        self.after_object_metadata_command_applied(&command);
                        return Ok(PendingObjectMetadataCommandCompletion::Applied);
                    }
                    return Ok(
                        PendingObjectMetadataCommandCompletion::PublishedPendingRecovery,
                    );
                }
                Err(error)
                    if error.progress.is_abortable()
                        && finish_policy.returns_metadata_command_contention()
                        && request_ops::metadata_command_apply_error_is_contention(
                            &error.source,
                        ) =>
                {
                    return Err(bucket_snapshot_error_to_object_pg_action_error(
                        error.source,
                    ));
                }
                Err(error)
                    if error.progress.is_abortable()
                        && (request_ops::metadata_command_apply_transport_error_is_retryable(
                            &error.source,
                        ) || request_ops::metadata_command_apply_error_is_contention(
                            &error.source,
                        )) =>
                {
                    if let Err(error) = work_budget.sleep_after_contention(
                        "pending metadata command transport retry budget exhausted",
                    ) {
                        match self.classify_pending_metadata_command_budget_exhaustion_with_requirement(
                            pg_id,
                            &command,
                            route_mode,
                            convergence_requirement,
                            error,
                        )? {
                            request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                                return Ok(
                                    PendingObjectMetadataCommandCompletion::PublishedPendingRecovery,
                                );
                            }
                            request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                                return Err(ObjectPgActionError::Store(error));
                            }
                        }
                    }
                    continue;
                }
                Err(error)
                    if error.progress.is_abortable()
                        && Self::metadata_command_log_conflict_matches(&command, &error.source)
                        && self
                            .metadata_command_log_conflict_actor_has_exact_abandonment(
                                pg_id,
                                &command,
                                &error.source,
                                route_mode,
                                work_budget.deadline(),
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)? =>
                {
                    let cleanup = self.propagate_and_complete_abandoned_object_metadata_command(
                        pg_id,
                        &command,
                        reservation_authority,
                        work_budget,
                        ObjectPendingCommandCleanupContext {
                            execution_route,
                            recovery_guard,
                            convergence_requirement,
                        },
                    )?;
                    return Ok(if cleanup == request_ops::PendingMetadataCommandTerminalCleanup::Deferred {
                        PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                            applied: false,
                        }
                    } else {
                        PendingObjectMetadataCommandCompletion::Abandoned
                    });
                }
                Err(error)
                    if Self::metadata_command_log_conflict_matches(&command, &error.source)
                        && (self
                            .metadata_command_is_applied_on_all_acting_nodes_with_route_mode(
                                pg_id, &command, route_mode,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?
                            || self
                                .metadata_command_log_conflict_actor_has_exact_entry(
                                    pg_id,
                                    &command,
                                    &error.source,
                                    route_mode,
                                    Some(work_budget.deadline()),
                                )
                                .map_err(bucket_snapshot_error_to_object_pg_action_error)?
                            || (!error.progress.is_abortable()
                                && self
                                    .partial_exact_metadata_command_conflict_is_retryable_with_route_mode(
                                pg_id,
                                &command,
                                error.applied_nodes,
                                &error.source,
                                route_mode,
                                    )
                                    .map_err(bucket_snapshot_error_to_object_pg_action_error)?)) =>
                {
                    if self
                        .metadata_command_is_applied_on_all_acting_nodes_with_route_mode(
                            pg_id, &command, route_mode,
                        )
                        .map_err(bucket_snapshot_error_to_object_pg_action_error)?
                    {
                        if let Some(recovery_guard) = recovery_guard {
                            recovery_guard.record_outcome(
                                PendingMetadataCommandOutcome::TerminalCleanupPending {
                                    applied: true,
                                },
                            );
                        }
                        if !self
                            .complete_applied_metadata_command_terminal_cleanup(
                                pg_id, &command, reservation_authority,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?
                        {
                            self.after_object_metadata_command_applied(&command);
                            return Ok(
                                PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                                    applied: true,
                                },
                            );
                        }
                        let cleanup = match route_mode {
                                MetadataCommandRouteMode::Normal => self
                                    .remove_pending_metadata_command_for_bucket(
                                        pg_id,
                                        command_bucket,
                                        &command,
                                    ),
                                MetadataCommandRouteMode::Recovery => self
                                    .remove_pending_metadata_command_for_bucket_recovery(
                                        execution_route,
                                        pg_id,
                                        command_bucket,
                                        &command,
                                        work_budget,
                                    ),
                        }
                        .map_err(ObjectPgActionError::from)?;
                        if cleanup == request_ops::PendingMetadataCommandTerminalCleanup::Deferred {
                            self.after_object_metadata_command_applied(&command);
                            return Ok(
                                PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                                    applied: true,
                                },
                            );
                        }
                        self.after_object_metadata_command_applied(&command);
                        return Ok(PendingObjectMetadataCommandCompletion::Applied);
                    }
                    apply_progress = apply_progress
                        .merge(request_ops::MetadataCommandApplyProgress::PublicationUnconfirmed);
                    #[cfg(test)]
                    if request_ops::maybe_force_pending_object_metadata_partial_conflict_hook(
                        self.metadata_command_apply_test_hook_scope_id(),
                        &command,
                    ) {
                        work_budget.expire_for_test();
                    }
                    if let Err(error) = work_budget.sleep_after_contention(
                        "partial pending object metadata convergence budget exhausted",
                    ) {
                        match self.classify_pending_metadata_command_budget_exhaustion_with_requirement(
                            pg_id,
                            &command,
                            route_mode,
                            convergence_requirement,
                            error,
                        )? {
                            request_ops::MetadataCommandBudgetExhaustionOutcome::PublishedPendingRecovery => {
                                return Ok(
                                    PendingObjectMetadataCommandCompletion::PublishedPendingRecovery,
                                );
                            }
                            request_ops::MetadataCommandBudgetExhaustionOutcome::Error(error) => {
                                return Err(ObjectPgActionError::Store(error));
                            }
                        }
                    }
                    continue;
                }
                Err(error)
                    if error.progress.is_abortable()
                        && error.applied_nodes == 0
                        && Self::metadata_command_log_conflict_matches(&command, &error.source) =>
                {
                    let reissued = match self
                        .reissue_pending_metadata_command_outcome_with_route_mode_until(
                            pg_id,
                            &command,
                            execution_route,
                            command.payload(),
                            recovery_guard,
                            work_budget.deadline(),
                        ) {
                        Ok(ReissuePendingMetadataCommandOutcome::Reissued(reissued)
                        | ReissuePendingMetadataCommandOutcome::MatchingCurrent(reissued)) => {
                            reissued
                        }
                        Ok(ReissuePendingMetadataCommandOutcome::Missing) => {
                            return Ok(PendingObjectMetadataCommandCompletion::Abandoned);
                        }
                        Ok(ReissuePendingMetadataCommandOutcome::MatchingCurrentConflict {
                            command: current,
                            ..
                        }) => {
                            if finish_policy.abandons_zero_apply_stale_reservation() {
                                return Err(conflicting_pending_object_metadata_command(
                                    "retryable partial pending object metadata drain",
                                ));
                            }
                            #[cfg(test)]
                            if request_ops::maybe_force_pending_object_metadata_partial_conflict_hook(
                                self.metadata_command_apply_test_hook_scope_id(),
                                &current,
                            ) {
                                work_budget.expire_for_test();
                            }
                            return Ok(
                                PendingObjectMetadataCommandCompletion::RetryPartialExactConflict(
                                    Box::new(current),
                                ),
                            );
                        }
                        Err(BucketSnapshotLoadError::Store(
                            StoreError::MetadataCommandLogConflict { .. },
                        )) => {
                            if finish_policy.abandons_zero_apply_stale_reservation() {
                                return Err(conflicting_pending_object_metadata_command(
                                    "retryable partial pending object metadata drain",
                                ));
                            }
                            return Ok(
                                PendingObjectMetadataCommandCompletion::RetryPartialExactConflict(
                                    Box::new(command),
                                ),
                            );
                        }
                        Err(error) => {
                            return Err(bucket_snapshot_error_to_object_pg_action_error(error));
                        }
                    };
                    execution_route = execution_route
                        .for_reissued_command(pg_id, &command, &reissued)
                        .map_err(ObjectPgActionError::Store)?;
                    command = reissued;
                    apply_progress = request_ops::MetadataCommandApplyProgress::Abortable;
                    #[cfg(test)]
                    if request_ops::maybe_force_pending_object_metadata_partial_conflict_hook(
                        self.metadata_command_apply_test_hook_scope_id(),
                        &command,
                    ) {
                        work_budget.expire_for_test();
                    }
                }
                Err(error)
                    if finish_policy.abandons_zero_apply_stale_reservation()
                        && error.progress.is_abortable()
                        && error.applied_nodes == 0
                        && (Self::reserve_object_generation_conflict_matches(
                            &command,
                            &error.source,
                        ) || Self::reserve_object_version_conflict_matches(
                            &command,
                            &error.source,
                        ) || Self::bucket_write_reservation_rejection_matches(
                            &command,
                            &error.source,
                        )) =>
                {
                    match route_mode {
                        MetadataCommandRouteMode::Normal => self
                            .record_abandoned_metadata_command_to_acting_set_until(
                                &command,
                                work_budget.deadline(),
                            ),
                        MetadataCommandRouteMode::Recovery => self
                            .record_abandoned_metadata_command_to_acting_set_for_recovery_until(
                                execution_route.recovery_proof(),
                                &command,
                                recovery_authorized_source.as_ref(),
                                recovery_abandoned_source.as_ref(),
                                work_budget.deadline(),
                            ),
                    }
                    .map_err(|error| {
                        bucket_snapshot_error_to_object_pg_action_error(error.source)
                    })?;
                    let cleanup = self.complete_abandoned_object_metadata_command(
                        pg_id,
                        &command,
                        reservation_authority,
                        work_budget,
                        ObjectPendingCommandCleanupContext {
                            execution_route,
                            recovery_guard,
                            convergence_requirement,
                        },
                    )?;
                    return Ok(if cleanup == request_ops::PendingMetadataCommandTerminalCleanup::Deferred {
                        PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                            applied: false,
                        }
                    } else {
                        PendingObjectMetadataCommandCompletion::Abandoned
                    });
                }
                Err(error) => {
                    #[cfg(test)]
                    let error = {
                        let mut error = error;
                        maybe_run_terminal_stream_apply_failure_test_hook(
                            self.metadata_command_apply_test_hook_scope_id(),
                            &command,
                            &mut error,
                        );
                        error
                    };
                    if metadata_command_apply_failure_is_definitive_terminal_stream_outcome(
                        &command, &error,
                    ) {
                        let cleanup =
                            self.propagate_and_complete_abandoned_object_metadata_command(
                                pg_id,
                                &command,
                                reservation_authority,
                                work_budget,
                                ObjectPendingCommandCleanupContext {
                                    execution_route,
                                    recovery_guard,
                                    convergence_requirement,
                                },
                            )?;
                        return Ok(if cleanup
                            == request_ops::PendingMetadataCommandTerminalCleanup::Deferred
                        {
                            PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                                applied: false,
                            }
                        } else {
                            PendingObjectMetadataCommandCompletion::Abandoned
                        });
                    }
                    return Err(bucket_snapshot_error_to_object_pg_action_error(
                        error.source,
                    ));
                }
            }
        }
    }

    fn propagate_and_complete_abandoned_object_metadata_command(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        reservation_authority: &StorageCluster,
        work_budget: &mut RequestWorkBudget,
        cleanup_context: ObjectPendingCommandCleanupContext<'_>,
    ) -> Result<request_ops::PendingMetadataCommandTerminalCleanup, ObjectPgActionError> {
        let execution_route = cleanup_context.execution_route;
        let record_result = match execution_route.mode {
            MetadataCommandRouteMode::Normal => self
                .record_abandoned_metadata_command_to_acting_set_until(
                    command,
                    work_budget.deadline(),
                ),
            MetadataCommandRouteMode::Recovery => self
                .record_abandoned_metadata_command_to_acting_set_for_recovery_until(
                    execution_route.recovery_proof(),
                    command,
                    execution_route.recovery_authorized_source,
                    execution_route.recovery_abandoned_source,
                    work_budget.deadline(),
                ),
        };
        record_result
            .map_err(|error| bucket_snapshot_error_to_object_pg_action_error(error.source))?;
        self.complete_abandoned_object_metadata_command(
            pg_id,
            command,
            reservation_authority,
            work_budget,
            cleanup_context,
        )
    }

    fn complete_abandoned_object_metadata_command(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        reservation_authority: &StorageCluster,
        work_budget: &mut RequestWorkBudget,
        cleanup_context: ObjectPendingCommandCleanupContext<'_>,
    ) -> Result<request_ops::PendingMetadataCommandTerminalCleanup, ObjectPgActionError> {
        let follow_up_payload = command.payload().abandoned_recovery_follow_up()
            .map_err(ObjectPgActionError::Store)?;
        let ObjectPendingCommandCleanupContext {
            execution_route,
            recovery_guard,
            convergence_requirement,
        } = cleanup_context;
        if let Some(recovery_guard) = recovery_guard {
            recovery_guard.record_outcome(
                PendingMetadataCommandOutcome::TerminalCleanupPending { applied: false },
            );
        }
        reservation_authority
            .release_metadata_command_bucket_write_reservation(command)
            .map_err(bucket_snapshot_error_to_object_pg_action_error)?;

        if let (
            MetadataCommandRouteMode::Recovery,
            Some(authorized_source),
            Some(follow_up_payload),
        ) = (
            execution_route.mode,
            execution_route.recovery_authorized_source,
            follow_up_payload,
        ) {
            let Some(follow_up) = self
                .reissue_pending_metadata_command_with_route_mode_and_recovery_guard_until(
                    pg_id,
                    command,
                    MetadataCommandExecutionRoute::recovery(
                        execution_route.recovery_proof(),
                        Some(authorized_source),
                        Some(command),
                    ),
                    &follow_up_payload,
                    recovery_guard,
                    work_budget.deadline(),
                )
                .map_err(bucket_snapshot_error_to_object_pg_action_error)?
            else {
                return Err(conflicting_pending_object_metadata_command(
                    "abandoned recovery command was displaced before generation cleanup",
                ));
            };
            let follow_up_route = MetadataCommandExecutionRoute::recovery(
                execution_route.recovery_proof(),
                Some(authorized_source),
                Some(command),
            )
            .for_reissued_command(pg_id, command, &follow_up)
            .map_err(ObjectPgActionError::Store)?;
            match self.finish_object_pg_pending_slot_inner(
                pg_id,
                &follow_up,
                work_budget,
                reservation_authority,
                ObjectPendingCommandFinishContext {
                    execution_route: follow_up_route,
                    recovery_guard,
                    finish_policy: ObjectPendingCommandFinishPolicy::Standard,
                    convergence_requirement,
                },
            )? {
                PendingObjectMetadataCommandCompletion::Applied => {
                    self.after_object_metadata_command_abandoned_payload_cleanup(command)?;
                    return Ok(request_ops::PendingMetadataCommandTerminalCleanup::Removed);
                }
                PendingObjectMetadataCommandCompletion::PublishedPendingRecovery
                | PendingObjectMetadataCommandCompletion::TerminalCleanupPending { .. } => {
                    self.after_object_metadata_command_abandoned_payload_cleanup(command)?;
                    return Ok(request_ops::PendingMetadataCommandTerminalCleanup::Deferred);
                }
                PendingObjectMetadataCommandCompletion::Abandoned
                | PendingObjectMetadataCommandCompletion::RetryPartialExactConflict(_) => {
                    return Err(conflicting_pending_object_metadata_command(
                        "certified generation cleanup did not apply",
                    ));
                }
            }
        }

        let command_bucket = command.bucket_name();
        let cleanup = match execution_route.mode {
            MetadataCommandRouteMode::Normal => self.remove_pending_metadata_command_for_bucket(
                pg_id,
                command_bucket,
                command,
            ),
            MetadataCommandRouteMode::Recovery => self
                .remove_pending_metadata_command_for_bucket_recovery(
                    execution_route,
                    pg_id,
                    command_bucket,
                    command,
                    work_budget,
                ),
        }
        .map_err(ObjectPgActionError::from)?;
        self.after_object_metadata_command_abandoned(command, reservation_authority)?;
        Ok(cleanup)
    }

    fn after_object_metadata_command_abandoned_payload_cleanup(
        &self,
        command: &MetadataCommandEnvelope,
    ) -> Result<(), ObjectPgActionError> {
        command.payload().validate_terminal_generation_owner()
            .map_err(ObjectPgActionError::Store)?;
        match command.payload() {
            MetadataCommandPayload::CommitDirectPutObject(commit) => {
                for segment in &commit.segments {
                    self.delete_object_segment_payload_shards_best_effort(segment);
                }
            }
            MetadataCommandPayload::AppendStreamSegment(append) => {
                self.delete_stream_segment_payload_shards_best_effort(&append.segment);
            }
            _ => {}
        }
        Ok(())
    }

    fn after_object_metadata_command_abandoned(
        &self,
        command: &MetadataCommandEnvelope,
        reservation_authority: &StorageCluster,
    ) -> Result<(), ObjectPgActionError> {
        match command.payload() {
            MetadataCommandPayload::CommitDirectPutObject(commit) if commit.generation_owner()
                .map_err(ObjectPgActionError::Store)? == crate::metadata_command::PutObjectGenerationOwner::Standalone => {
                let release_result = reservation_authority
                    .release_object_generation_reservation_command_required(
                        command.id().pg_id(),
                        &commit.object.bucket,
                        &commit.object.key,
                        &commit.generation_reservation_id,
                    );
                self.after_object_metadata_command_abandoned_payload_cleanup(command)?;
                release_result?;
            }
            MetadataCommandPayload::CommitDirectPutObject(_)
            | MetadataCommandPayload::AppendStreamSegment(_) => {
                self.after_object_metadata_command_abandoned_payload_cleanup(command)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn release_object_generation_reservation_command_required(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
    ) -> Result<(), ObjectPgActionError> {
        let publisher = crate::metadata_command::metadata_command_publisher!(
            ReleaseObjectGenerationReservationCommandRequired
        );
        let mut work_budget =
            RequestWorkBudget::new(OBJECT_GENERATION_RESERVATION_RETRY_BUDGET, None)
                .for_operation("release_object_generation")
                .for_pg(pg_id);
        loop {
            work_budget
                .check("object generation release retry budget exhausted")
                .map_err(ObjectPgActionError::Store)?;
            if let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? {
                match command.payload() {
                    MetadataCommandPayload::ReleaseObjectGeneration(reservation)
                        if reservation.matches_request(bucket, key, reservation_id) =>
                    {
                        let exact =
                            ExactPendingObjectMetadataCommand::for_checked_request(&command);
                        match self.finish_exact_pending_object_metadata_command(pg_id, exact)? {
                            PendingMetadataCommandOutcome::Applied => return Ok(()),
                            PendingMetadataCommandOutcome::PublishedPendingRecovery
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: true,
                            } => {
                                if reservation.staging.is_some() {
                                    return Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery);
                                }
                                return Ok(());
                            }
                            PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                                work_budget
                                    .sleep_after_contention(
                                        "object generation release partial pending retry budget exhausted",
                                    )
                                    .map_err(ObjectPgActionError::Store)?;
                                continue;
                            }
                            PendingMetadataCommandOutcome::Abandoned
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: false,
                            } => {
                                work_budget
                                    .sleep_after_contention(
                                        "object generation release abandoned pending retry budget exhausted",
                                    )
                                    .map_err(ObjectPgActionError::Store)?;
                                continue;
                            }
                        }
                    }
                    _ => {
                        self.drain_pending_object_metadata_command(publisher, pg_id, &command)?;
                        work_budget
                            .sleep_after_contention(
                                "object generation release pending drain retry budget exhausted",
                            )
                            .map_err(ObjectPgActionError::Store)?;
                        continue;
                    }
                }
            }

            let release = self
                .load_object_generation_release(bucket, key, reservation_id)?
                .unwrap_or_else(|| ReleaseObjectGenerationCommand::new(bucket.clone(), key.clone(), reservation_id.clone()));
            let command = match self.install_allocator_cleanup_metadata_command_with_fresh_id(
                publisher,
                pg_id,
                bucket,
                AllocatorCleanupFreshInstallAdmission {
                    completion_admission: false,
                    effect_fence: None,
                },
                &mut work_budget,
                |command_id| {
                    MetadataCommandEnvelope::new(
                        command_id,
                        MetadataCommandPayload::ReleaseObjectGeneration(release.clone()),
                    )
                },
            )? {
                AllocatorCleanupFreshInstallOutcome::Installed(command) => *command,
                AllocatorCleanupFreshInstallOutcome::PendingContenderDrained => {
                    work_budget
                        .sleep_after_contention(
                            "object generation release pending install retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                AllocatorCleanupFreshInstallOutcome::PendingContenderAwaitingRecovery {
                    command,
                    ..
                } => {
                    self.wait_for_transferred_metadata_command_with_work_budget(
                        pg_id,
                        &command,
                        &mut work_budget,
                    )?;
                    continue;
                }
                AllocatorCleanupFreshInstallOutcome::LogConflictHandled => {
                    work_budget
                        .sleep_after_contention(
                            "object generation release log conflict retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
            };
            let mut command = command;
            loop {
                match self.apply_metadata_command_to_acting_set(&command) {
                    Ok(outcome) => {
                        if outcome == request_ops::MetadataCommandApplyOutcome::Converged {
                            return self.finish_applied_object_generation_release(pg_id, bucket, &command);
                        }
                        if command.payload().has_applied_payload_cleanup() {
                            return Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery);
                        }
                        return Ok(());
                    }
                    Err(error)
                        if matches!(
                            self.retryable_partial_exact_metadata_command_conflict_applied_on_all_nodes(
                                pg_id,
                                &command,
                                error.applied_nodes,
                                &error.source,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?,
                            Some(true)
                        ) =>
                    {
                        return self.finish_applied_object_generation_release(pg_id, bucket, &command);
                    }
                    Err(error)
                        if matches!(
                            self.retryable_partial_exact_metadata_command_conflict_applied_on_all_nodes(
                                pg_id,
                                &command,
                                error.applied_nodes,
                                &error.source,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?,
                            Some(false)
                        ) =>
                    {
                        return Err(conflicting_pending_object_metadata_command(
                            "retryable partial release object generation command conflict",
                        ));
                    }
                    Err(error)
                        if error.progress.is_abortable()
                            && error.applied_nodes == 0
                            && Self::metadata_command_log_conflict_matches(
                                &command,
                                &error.source,
                            ) =>
                    {
                        let Some(reissued) = self
                            .reissue_pending_metadata_command_until(
                                pg_id,
                                &command,
                                work_budget.deadline(),
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?
                        else {
                            break;
                        };
                        command = reissued;
                    }
                    Err(error) => {
                        if error.progress.is_abortable() && error.applied_nodes == 0 {
                            self.record_abandoned_metadata_command_to_acting_set(&command)
                                .map_err(|error| {
                                    bucket_snapshot_error_to_object_pg_action_error(error.source)
                                })?;
                            self.remove_pending_metadata_command_for_bucket(
                                pg_id, bucket, &command,
                            )
                            .map_err(ObjectPgActionError::from)?;
                            break;
                        }
                        return Err(bucket_snapshot_error_to_object_pg_action_error(
                            error.source,
                        ));
                    }
                }
            }
        }
    }

    #[cfg(test)]
    fn drain_pending_object_metadata_commands_for_bucket(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
    ) -> Result<(), ObjectPgActionError> {
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("test_metadata_command_recovery")
            .for_pg(pg_id);
        let mut authority = MetadataCommandRecoveryDrainAuthority::new(&mut work_budget);
        while let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? {
            match self.drain_pending_metadata_command_with_recovery_authority(
                &mut authority,
                pg_id,
                &command,
            )? {
                PendingMetadataCommandOutcome::Applied
                | PendingMetadataCommandOutcome::Abandoned => {}
                PendingMetadataCommandOutcome::PublishedPendingRecovery => return Ok(()),
                PendingMetadataCommandOutcome::TerminalCleanupPending { .. } => return Ok(()),
                PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                    return Err(conflicting_pending_object_metadata_command(
                        "retryable partial pending object metadata drain",
                    ));
                }
            }
        }
        Ok(())
    }

    fn drain_one_pending_object_metadata_command(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
    ) -> Result<(), ObjectPgActionError> {
        let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? else {
            return Ok(());
        };
        self.drain_pending_object_metadata_command(publisher, pg_id, &command)?;
        Ok(())
    }

    fn drain_one_pending_object_metadata_command_with_work_budget(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? else {
            return Ok(());
        };
        let _ = self.drain_pending_object_metadata_command_with_work_budget(
            publisher,
            pg_id,
            &command,
            work_budget,
        )?;
        Ok(())
    }

    #[cfg(test)]
    fn drain_pending_object_metadata_commands_for_publisher_collect(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
    ) -> Result<CollectedPendingObjectMetadataCommands, ObjectPgActionError> {
        let mut applied = Vec::new();
        let mut work_budget = RequestWorkBudget::new(BUCKET_WRITE_DRAIN_RETRY_BUDGET, None)
            .for_operation("metadata_command_publisher_collect")
            .for_pg(pg_id);
        while let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? {
            let outcome = self.drain_pending_object_metadata_command_with_work_budget(
                publisher,
                pg_id,
                &command,
                &mut work_budget,
            )?;
            if Self::metadata_command_recovery_applied_collectable_object_command(&command, outcome)
            {
                applied.push(command);
            }
            if outcome.retains_pending_slot() {
                return Ok(CollectedPendingObjectMetadataCommands::PendingRecovery(applied));
            }
        }
        Ok(CollectedPendingObjectMetadataCommands::Drained(applied))
    }

    fn drain_pending_object_metadata_commands_for_publisher_collect_waiting_for_recovery(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<CollectedPendingObjectMetadataCommands, ObjectPgActionError> {
        let mut applied = Vec::new();
        while let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? {
            let outcome = self
                .drain_pending_object_metadata_command_outcome_or_wait_with_work_budget(
                    publisher,
                    pg_id,
                    &command,
                    work_budget,
                )?;
            if Self::metadata_command_recovery_applied_collectable_object_command(&command, outcome)
            {
                applied.push(command);
            }
            if outcome.retains_pending_slot() {
                return Ok(CollectedPendingObjectMetadataCommands::PendingRecovery(
                    applied,
                ));
            }
        }
        Ok(CollectedPendingObjectMetadataCommands::Drained(applied))
    }

    fn drain_one_pending_object_metadata_command_waiting_for_recovery(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? else {
            return Ok(());
        };
        let _ = self.drain_pending_object_metadata_command_outcome_or_wait_with_work_budget(
            publisher,
            pg_id,
            &command,
            work_budget,
        )?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn install_snapshot_sensitive_metadata_command_or_wait_for_recovery(
        &self,
        publisher: impl crate::metadata_command::SnapshotSensitiveMetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
        command: &MetadataCommandEnvelope,
        effect_fence: Option<AdmittedRouteEffectFence>,
        work_budget: &mut RequestWorkBudget,
        evaluated_attempt: &mut SnapshotSensitiveEvaluatedAttempt<'_>,
    ) -> Result<SnapshotSensitiveInstallOutcome, ObjectPgActionError> {
        match self.install_snapshot_sensitive_metadata_command_or_drain_with_work_budget(
            publisher,
            pg_id,
            bucket,
            command,
            effect_fence,
            work_budget,
            evaluated_attempt,
        ) {
            Err(
                ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                | ObjectPgActionError::MetadataCommandRecoveryTransferred,
            ) => {
                let Some(contender) =
                    self.pending_metadata_command_for_bucket(pg_id, bucket)?
                else {
                    evaluated_attempt.require_snapshot_reinspection();
                    return Ok(SnapshotSensitiveInstallOutcome::ReinspectSnapshot);
                };
                let contender_is_candidate = contender == *command;
                match self.wait_for_metadata_command_recovery_resolution_with_work_budget(
                    pg_id,
                    &contender,
                    work_budget,
                )? {
                    MetadataCommandRecoveryWaiterOutcome::Applied if contender_is_candidate => {
                        Ok(SnapshotSensitiveInstallOutcome::Installed)
                    }
                    MetadataCommandRecoveryWaiterOutcome::Applied
                    | MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
                    | MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => {
                        evaluated_attempt.require_snapshot_reinspection();
                        Ok(SnapshotSensitiveInstallOutcome::ReinspectSnapshot)
                    }
                    MetadataCommandRecoveryWaiterOutcome::StillPending => {
                        unreachable!(
                            "non-owning recovery wait must return only after the slot advances"
                        )
                    }
                }
            }
            result => result,
        }
    }

    fn apply_new_snapshot_sensitive_metadata_command_or_wait_for_recovery(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<ExactPendingObjectMetadataCommandOutcome, ObjectPgActionError> {
        match self.apply_new_object_metadata_command_for_bucket(pg_id, bucket, command) {
            Ok(()) => Ok(ExactPendingObjectMetadataCommandOutcome::Applied),
            Err(
                ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                | ObjectPgActionError::MetadataCommandRecoveryTransferred,
            ) => match self.wait_for_metadata_command_recovery_resolution_with_work_budget(
                pg_id,
                command,
                work_budget,
            )? {
                MetadataCommandRecoveryWaiterOutcome::Applied => {
                    Ok(ExactPendingObjectMetadataCommandOutcome::Applied)
                }
                MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
                | MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => {
                    Ok(ExactPendingObjectMetadataCommandOutcome::Reinspect)
                }
                MetadataCommandRecoveryWaiterOutcome::StillPending => {
                    unreachable!(
                        "non-owning recovery wait must return only after the slot advances"
                    )
                }
            },
            Err(error) => Err(error),
        }
    }

    fn drain_pending_object_metadata_commands_for_exact_bucket_with_work_budget(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        self.drain_pending_object_metadata_commands_for_exact_bucket_inner(
            pg_id,
            bucket,
            work_budget,
        )
    }

    fn emit_exact_bucket_object_drain_step(
        bucket: &BucketName,
        pg_id: PgId,
        step: &'static str,
        detail: impl Into<String>,
    ) {
        let detail = detail.into();
        let suffix = if detail.is_empty() {
            String::new()
        } else {
            format!(" {detail}")
        };
        let _ = observability::emit_flight_event(
            TRACE_TARGET,
            "bucket_delete_exact_object_drain_step",
            format!(
                "bucket={:?} object_pg_id={} step={}{}",
                bucket,
                pg_id.get(),
                step,
                suffix
            ),
        );
    }

    fn drain_pending_object_metadata_commands_for_exact_bucket_inner(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        let mut recovery_authority = MetadataCommandRecoveryDrainAuthority::new(work_budget);
        let mut drain_iteration = 0u64;
        loop {
            drain_iteration += 1;
            Self::emit_exact_bucket_object_drain_step(
                bucket,
                pg_id,
                "pending_lookup_start",
                format!("iteration={drain_iteration}"),
            );
            let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? else {
                Self::emit_exact_bucket_object_drain_step(
                    bucket,
                    pg_id,
                    "pending_lookup_done",
                    format!("iteration={drain_iteration} has_pending=false"),
                );
                break;
            };
            Self::emit_exact_bucket_object_drain_step(
                bucket,
                pg_id,
                "pending_lookup_done",
                format!(
                    "iteration={} has_pending=true command_kind={} command_bucket={:?}",
                    drain_iteration,
                    command.payload().kind_name(),
                    command.bucket_name()
                ),
            );
            recovery_authority.check("exact bucket object command drain budget exhausted")?;
            if command.bucket_name() != bucket {
                Self::emit_exact_bucket_object_drain_step(
                    bucket,
                    pg_id,
                    "stop_foreign_bucket",
                    format!(
                        "iteration={} command_kind={} command_bucket={:?}",
                        drain_iteration,
                        command.payload().kind_name(),
                        command.bucket_name()
                    ),
                );
                return Ok(());
            }
            Self::emit_exact_bucket_object_drain_step(
                bucket,
                pg_id,
                "apply_start",
                format!(
                    "iteration={} command_kind={}",
                    drain_iteration,
                    command.payload().kind_name()
                ),
            );
            let outcome = match self
                .drain_pending_metadata_command_with_recovery_authority_and_requirement(
                    &mut recovery_authority,
                    pg_id,
                    &command,
                    request_ops::MetadataCommandConvergenceRequirement::RequireAllReplicas,
                ) {
                Ok(outcome) => outcome,
                Err(ObjectPgActionError::Store(
                    StoreError::MetadataCommandDependencyConvergencePending { .. }
                    | StoreError::MetadataCommandIrrevocableConvergencePending { .. },
                )) => {
                    recovery_authority.sleep_after_contention(
                        "exact bucket object command convergence budget exhausted",
                    )?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            Self::emit_exact_bucket_object_drain_step(
                bucket,
                pg_id,
                "apply_done",
                format!("iteration={} outcome={outcome:?}", drain_iteration),
            );
            match outcome {
                PendingMetadataCommandOutcome::Applied
                | PendingMetadataCommandOutcome::Abandoned => {}
                PendingMetadataCommandOutcome::PublishedPendingRecovery
                | PendingMetadataCommandOutcome::TerminalCleanupPending { .. } => {
                    recovery_authority.sleep_after_contention(
                        "exact bucket object command terminal cleanup budget exhausted",
                    )?;
                    continue;
                }
                PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                    return Err(conflicting_pending_object_metadata_command(
                        "retryable partial pending object metadata drain",
                    ));
                }
            }
        }
        Ok(())
    }

    fn pending_command_completes_stream_session(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
    ) -> Result<bool, ObjectPgActionError> {
        Ok(self
            .pending_metadata_command_for_bucket(pg_id, bucket)?
            .is_some_and(|command| {
                pending_command_completes_stream_session(&command, bucket, key, session_id)
            }))
    }

    fn next_object_metadata_command_id(
        &self,
        pg_id: PgId,
    ) -> Result<MetadataCommandId, ObjectPgActionError> {
        self.next_object_metadata_command_id_with_completion_admission(pg_id, false)
    }

    fn next_object_metadata_command_id_with_completion_admission(
        &self,
        pg_id: PgId,
        completion_admission: bool,
    ) -> Result<MetadataCommandId, ObjectPgActionError> {
        if completion_admission {
            return self
                .next_completion_metadata_command_id(pg_id)
                .map_err(ObjectPgActionError::from);
        }
        self.next_metadata_command_id(pg_id)
            .map_err(ObjectPgActionError::from)
    }

    fn next_object_metadata_command_id_or_drain(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
    ) -> Result<Option<MetadataCommandId>, ObjectPgActionError> {
        self.next_object_metadata_command_id_or_drain_with_completion_admission(
            publisher, pg_id, bucket, false,
        )
    }

    fn next_object_metadata_command_id_or_drain_with_completion_admission(
        &self,
        publisher: impl crate::metadata_command::MetadataCommandPublisher,
        pg_id: PgId,
        bucket: &BucketName,
        completion_admission: bool,
    ) -> Result<Option<MetadataCommandId>, ObjectPgActionError> {
        match self
            .next_object_metadata_command_id_with_completion_admission(pg_id, completion_admission)
        {
            Ok(command_id) => Ok(Some(command_id)),
            Err(ObjectPgActionError::Store(StoreError::MetadataCommandLogConflict { .. })) => {
                self.drain_one_pending_object_metadata_command(publisher, pg_id, bucket)?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    #[cfg(test)]
    fn next_object_metadata_command_id_from_locked_pg(
        &self,
        pg_id: PgId,
        pg: &crate::PgStore,
    ) -> Result<MetadataCommandId, ObjectPgActionError> {
        self.next_metadata_command_id_from_locked_pg(pg_id, pg)
            .map_err(ObjectPgActionError::from)
    }

    fn next_bucket_metadata_command_id(
        &self,
        pg_id: PgId,
    ) -> Result<MetadataCommandId, BucketSnapshotLoadError> {
        self.next_metadata_command_id(pg_id)
            .map_err(BucketSnapshotLoadError::from)
    }

    fn next_completion_bucket_metadata_command_id(
        &self,
        pg_id: PgId,
    ) -> Result<MetadataCommandId, BucketSnapshotLoadError> {
        self.next_completion_metadata_command_id(pg_id)
            .map_err(BucketSnapshotLoadError::from)
    }

    fn apply_new_stream_append_command(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        match self.apply_new_object_metadata_command_for_bucket_or_reinspect(
            pg_id,
            bucket,
            command,
            work_budget,
        )? {
            request_ops::NewObjectMetadataCommandApplyOutcome::Applied
            | request_ops::NewObjectMetadataCommandApplyOutcome::PublishedPendingRecovery
            | request_ops::NewObjectMetadataCommandApplyOutcome::TerminalCleanupPending => {
                Ok(())
            }
            // Reinspection is safe only after this command was proven
            // unapplied and abandoned. That abandonment makes its staged
            // payload eligible for authorized recovery cleanup, so this
            // commit cannot reuse the original shard acknowledgements. The
            // caller must restart append preparation and payload writes.
            request_ops::NewObjectMetadataCommandApplyOutcome::Reinspect(error)
            | request_ops::NewObjectMetadataCommandApplyOutcome::Abandoned(error) => Err(error),
        }
    }

    fn stream_append_command_matches_request(
        command: &MetadataCommandEnvelope,
        bucket: &BucketName,
        key: &ObjectKey,
        target: &StreamUploadTarget,
        segment_record: &StreamUploadSegmentRecord,
    ) -> bool {
        matches!(
            command.payload(),
            MetadataCommandPayload::AppendStreamSegment(append)
                if append.bucket == *bucket
                    && append.key == *key
                    && append.target == *target
                    && append.segment == *segment_record
        )
    }

    fn wait_for_stream_append_recovery_with_work_budget(
        &self,
        pg_id: PgId,
        command: &MetadataCommandEnvelope,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<StreamAppendRecoveryOutcome, ObjectPgActionError> {
        match self.wait_for_metadata_command_recovery_resolution_with_work_budget(
            pg_id,
            command,
            work_budget,
        )? {
            MetadataCommandRecoveryWaiterOutcome::Applied => {
                Ok(StreamAppendRecoveryOutcome::Applied)
            }
            MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
            | MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => {
                Ok(StreamAppendRecoveryOutcome::Abandoned)
            }
            MetadataCommandRecoveryWaiterOutcome::StillPending => {
                unreachable!("recovery resolution wait cannot return a pending outcome")
            }
        }
    }

    fn after_object_metadata_command_applied(&self, command: &MetadataCommandEnvelope) {
        match command.payload() {
            MetadataCommandPayload::CommitDirectPutObject(commit) => {
                if let Some(stale_generation_id) =
                    object_payload_reclaim_generation(&commit.stale_payload)
                {
                    self.enqueue_object_payload_reclaim(
                        &commit.object.bucket,
                        &commit.object.key,
                        stale_generation_id,
                    );
                }
            }
            MetadataCommandPayload::CommitMultipartObject(commit) => {
                if let Some(stale_generation_id) =
                    object_payload_reclaim_generation(&commit.stale_payload)
                {
                    self.enqueue_object_payload_reclaim(
                        &commit.object.bucket,
                        &commit.object.key,
                        stale_generation_id,
                    );
                }
            }
            MetadataCommandPayload::DeleteObjectVersion(delete) => {
                if let Some(reclaim_generation_id) =
                    delete_object_version_reclaim_generation(&delete.target)
                {
                    self.enqueue_object_payload_reclaim(
                        &delete.bucket,
                        &delete.key,
                        reclaim_generation_id,
                    );
                }
            }
            MetadataCommandPayload::InsertDeleteMarker(marker) => {
                if let Some(stale_generation_id) =
                    object_payload_reclaim_generation(&marker.stale_payload)
                {
                    self.enqueue_object_payload_reclaim(
                        &marker.bucket,
                        &marker.key,
                        stale_generation_id,
                    );
                }
            }
            // Applied abort and displaced-part cleanup must succeed before slot removal;
            // it is performed by complete_applied_metadata_command_terminal_cleanup.
            MetadataCommandPayload::CreateStreamUpload(_)
            | MetadataCommandPayload::AbortStreamUpload(_)
            | MetadataCommandPayload::AbortMultipartUpload(_)
            | MetadataCommandPayload::CommitStreamPart(_) => {}
            MetadataCommandPayload::DeleteObjectPayloadReclaim(delete) => {
                self.enqueue_bucket_delete_finalize(crate::BucketDeleteFinalizeRoot {
                    bucket: delete.bucket.clone(),
                    bucket_incarnation_generation: delete
                        .reclaim_claim
                        .bucket_incarnation_generation,
                });
            }
            _ => {}
        }
    }

    fn release_object_generation_reservation_after_snapshot_rejection(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        loop {
            match self.release_object_generation_reservation_with_work_budget(
                bucket,
                key,
                reservation_id,
                work_budget,
            ) {
                Ok(()) => return Ok(()),
                Err(error)
                    if matches!(
                        error,
                        ObjectPgActionError::MetadataCommandRecoveryTransferred
                    ) || request_ops::object_pg_action_error_is_retryable_pending_drain(&error) =>
                {
                    if work_budget
                        .sleep_after_contention(
                            "direct PUT rejected snapshot cleanup retry budget exhausted",
                        )
                        .is_ok()
                    {
                        continue;
                    }
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(crate) fn release_object_generation_reservation(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
    ) -> Result<(), ObjectPgActionError> {
        let pg_id = PgId::new(self.object_metadata_pg_id(bucket, key));
        let mut work_budget =
            RequestWorkBudget::new(OBJECT_GENERATION_RESERVATION_RETRY_BUDGET, None)
                .for_operation("release_object_generation")
                .for_pg(pg_id);
        self.release_object_generation_reservation_with_work_budget(
            bucket,
            key,
            reservation_id,
            &mut work_budget,
        )
    }

    fn load_object_generation_release(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
    ) -> Result<Option<ReleaseObjectGenerationCommand>, ObjectPgActionError> {
        let pg_id = self.object_metadata_pg(bucket, key);
        let client = self.object_generation_metadata_primary_client(bucket, key)?;
        let route = client.open_object_generation_metadata_route(
            self.operation_epoch(),
            pg_id,
            bucket,
            key,
        )?;
        match route.object_generation_reservation_snapshot(reservation_id) {
            Ok(snapshot) => {
                let mut release = ReleaseObjectGenerationCommand::new(
                    bucket.clone(), key.clone(), reservation_id.clone(),
                );
                release.staging = snapshot.staging.map(|staging| staging.placement);
                Ok(Some(release))
            }
            Err(ObjectPgActionError::Metadata(
                MetadataError::ObjectGenerationReservationNotFound { .. },
            )) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn finish_applied_object_generation_release(
        &self,
        pg_id: PgId,
        bucket: &BucketName,
        command: &MetadataCommandEnvelope,
    ) -> Result<(), ObjectPgActionError> {
        let cleanup_required = command.payload().has_applied_payload_cleanup();
        if cleanup_required
            && !self
                .complete_applied_metadata_command_terminal_cleanup(pg_id, command, self)
                .map_err(bucket_snapshot_error_to_object_pg_action_error)?
        {
            return Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery);
        }
        let cleanup = self
            .remove_pending_metadata_command_for_bucket(pg_id, bucket, command)
            .map_err(ObjectPgActionError::from)?;
        if cleanup_required
            && cleanup == request_ops::PendingMetadataCommandTerminalCleanup::Deferred
        {
            return Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery);
        }
        Ok(())
    }

    fn release_object_generation_reservation_with_work_budget(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        reservation_id: &SessionId,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        let publisher = crate::metadata_command::metadata_command_publisher!(
            ReleaseObjectGenerationReservation
        );
        let pg_id = PgId::new(self.object_metadata_pg_id(bucket, key));
        loop {
            work_budget
                .check("object generation release retry budget exhausted")
                .map_err(ObjectPgActionError::Store)?;
            if let Some(command) = self.pending_metadata_command_for_bucket(pg_id, bucket)? {
                match command.payload() {
                    MetadataCommandPayload::ReleaseObjectGeneration(reservation)
                        if reservation.matches_request(bucket, key, reservation_id) =>
                    {
                        let exact =
                            ExactPendingObjectMetadataCommand::for_checked_request(&command);
                        match self.finish_exact_pending_object_metadata_command(pg_id, exact)? {
                            PendingMetadataCommandOutcome::Applied => return Ok(()),
                            PendingMetadataCommandOutcome::PublishedPendingRecovery
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: true,
                            } => {
                                if reservation.staging.is_some() {
                                    return Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery);
                                }
                                return Ok(());
                            }
                            PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                                return Err(conflicting_pending_object_metadata_command(
                                    "retryable partial pending generation release command",
                                ));
                            }
                            PendingMetadataCommandOutcome::Abandoned
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: false,
                            } => {
                                work_budget
                                    .sleep_after_contention(
                                        "object generation release abandoned pending retry budget exhausted",
                                    )
                                    .map_err(ObjectPgActionError::Store)?;
                                continue;
                            }
                        }
                    }
                    _ => {
                        self.drain_pending_object_metadata_command(publisher, pg_id, &command)?;
                        work_budget
                            .sleep_after_contention(
                                "object generation release pending drain retry budget exhausted",
                            )
                            .map_err(ObjectPgActionError::Store)?;
                        continue;
                    }
                }
            }
            let Some(release) = self.load_object_generation_release(bucket, key, reservation_id)? else {
                // A concurrent release can delete the row before its physical
                // work completes. Recheck the pending slot in this order.
                if self.pending_metadata_command_for_bucket(pg_id, bucket)?.is_some_and(|command| {
                    matches!(command.payload(), MetadataCommandPayload::ReleaseObjectGeneration(release)
                        if release.matches_request(bucket, key, reservation_id))
                }) {
                    continue;
                }
                return Ok(());
            };
            let Some(command_id) =
                self.next_object_metadata_command_id_or_drain(publisher, pg_id, bucket)?
            else {
                work_budget
                    .sleep_after_contention(
                        "object generation release command id retry budget exhausted",
                    )
                    .map_err(ObjectPgActionError::Store)?;
                continue;
            };
            let command = MetadataCommandEnvelope::new(
                command_id,
                MetadataCommandPayload::ReleaseObjectGeneration(
                    release,
                ),
            );
            match self.install_allocator_cleanup_pending_command_or_drain(
                publisher, pg_id, bucket, &command, None,
            )? {
                AllocatorCleanupPendingInstallOutcome::Installed => {}
                AllocatorCleanupPendingInstallOutcome::RetryAfterContention => {
                    work_budget
                        .sleep_after_contention(
                            "object generation release pending install retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
            }
            let mut command = command;
            loop {
                match self.apply_metadata_command_to_acting_set(&command) {
                    Ok(outcome) => {
                        if outcome == request_ops::MetadataCommandApplyOutcome::Converged {
                            return self.finish_applied_object_generation_release(pg_id, bucket, &command);
                        }
                        if command.payload().has_applied_payload_cleanup() {
                            return Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery);
                        }
                        return Ok(());
                    }
                    Err(error)
                        if matches!(
                            self.retryable_partial_exact_metadata_command_conflict_applied_on_all_nodes(
                                pg_id,
                                &command,
                                error.applied_nodes,
                                &error.source,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?,
                            Some(true)
                        ) =>
                    {
                        return self.finish_applied_object_generation_release(pg_id, bucket, &command);
                    }
                    Err(error)
                        if matches!(
                            self.retryable_partial_exact_metadata_command_conflict_applied_on_all_nodes(
                                pg_id,
                                &command,
                                error.applied_nodes,
                                &error.source,
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?,
                            Some(false)
                        ) =>
                    {
                        return Err(conflicting_pending_object_metadata_command(
                            "retryable partial release object generation command conflict",
                        ));
                    }
                    Err(error)
                        if error.progress.is_abortable()
                            && error.applied_nodes == 0
                            && Self::metadata_command_log_conflict_matches(
                                &command,
                                &error.source,
                            ) =>
                    {
                        let Some(reissued) = self
                            .reissue_pending_metadata_command_until(
                                pg_id,
                                &command,
                                work_budget.deadline(),
                            )
                            .map_err(bucket_snapshot_error_to_object_pg_action_error)?
                        else {
                            break;
                        };
                        command = reissued;
                        if let Err(error) = work_budget.sleep_after_contention(
                            "object generation release reissue retry budget exhausted",
                        ) {
                            self.record_abandoned_metadata_command_to_acting_set(&command)
                                .map_err(|error| {
                                    bucket_snapshot_error_to_object_pg_action_error(error.source)
                                })?;
                            self.remove_pending_metadata_command_for_bucket(
                                pg_id, bucket, &command,
                            )
                            .map_err(ObjectPgActionError::from)?;
                            return Err(ObjectPgActionError::Store(error));
                        }
                    }
                    Err(error) => {
                        if error.progress.is_abortable() && error.applied_nodes == 0 {
                            self.record_abandoned_metadata_command_to_acting_set(&command)
                                .map_err(|error| {
                                    bucket_snapshot_error_to_object_pg_action_error(error.source)
                                })?;
                            self.remove_pending_metadata_command_for_bucket(
                                pg_id, bucket, &command,
                            )
                            .map_err(ObjectPgActionError::from)?;
                            work_budget
                                .sleep_after_contention(
                                    "object generation release abandoned command retry budget exhausted",
                                )
                                .map_err(ObjectPgActionError::Store)?;
                            break;
                        }
                        return Err(bucket_snapshot_error_to_object_pg_action_error(
                            error.source,
                        ));
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn commit_direct_put_object_from_payload_shards<E>(
        &self,
        req: &CommitDirectPutObjectReq,
        written_shards: &[WrittenShardAck],
        action: impl FnMut(DirectPutCommitSnapshot) -> Result<(), E>,
    ) -> Result<Result<FinalizeDirectPutObjectOutcome, E>, ObjectPgActionError> {
        self.commit_direct_put_object_from_payload_shards_with_route_validation(
            PutObjectMutationEffectRoute {
                bucket_pg_id: self.bucket_metadata_pg(&req.bucket),
                object_pg_id: self.object_metadata_pg(&req.bucket, &req.key),
                bucket: &req.bucket,
                key: &req.key,
                effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            },
            req,
            written_shards,
            || {},
            || Ok(()),
            action,
        )
    }

    fn commit_direct_put_object_from_payload_shards_with_route_validation<E>(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        req: &CommitDirectPutObjectReq,
        written_shards: &[WrittenShardAck],
        mut disarm_payload_cleanup: impl FnMut(),
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
        mut action: impl FnMut(DirectPutCommitSnapshot) -> Result<(), E>,
    ) -> Result<Result<FinalizeDirectPutObjectOutcome, E>, ObjectPgActionError> {
        #[cfg(any(test, feature = "test-hooks"))]
        let mut action = |snapshot| {
            let _ = retry_test_control::put_workflow_action(self, PutWorkflowTestPoint::DirectEvaluation);
            action(snapshot)
        };
        let publisher = crate::metadata_command::metadata_command_publisher!(
            CommitDirectPutObjectFromPayloadShards
        );
        let PutObjectMutationEffectRoute {
            object_pg_id,
            bucket,
            key,
            effect_fence,
            ..
        } = route;
        if &req.bucket != bucket || &req.key != key {
            return Err(ObjectPgActionError::InvalidRequest {
                reason: "direct PUT request does not match admitted object route".to_string(),
            });
        }
        let pg_id = object_pg_id.pg_id();
        let effective_bucket_write_reservation = req.bucket_write_reservation.clone();
        let mut bucket_write_proof_command_owned = false;
        #[derive(Clone, Copy)]
        enum DirectPutPayloadOwnership {
            Caller,
            DurableCommand,
        }
        let mut payload_ownership = DirectPutPayloadOwnership::Caller;
        let mut generation_reservation_released = false;
        let mut caller_payload_deleted = false;
        let mut previous_candidate_identity: Option<PutObjectMutationIdentity> = None;
        let mut mutation_conflict_seen = false;
        macro_rules! observe_direct_put_snapshot_mutation {
            ($snapshot:expr) => {{
                let identity = PutObjectMutationIdentity::from_object($snapshot.current.as_ref());
                let own_generation = matches!(identity, PutObjectMutationIdentity::Live(_, generation) if generation == req.generation_id);
                if !own_generation && previous_candidate_identity.is_some_and(|previous| previous != identity) {
                    mutation_conflict_seen = true;
                }
                identity
            }};
        }
        macro_rules! release_caller_bucket_write_proof_if_unowned {
            () => {{
                if !bucket_write_proof_command_owned {
                    self.release_bucket_write_reservation_proof(&effective_bucket_write_reservation)
                        .map_err(bucket_snapshot_error_to_object_pg_action_error)
                } else {
                    Ok(())
                }
            }};
        }
        macro_rules! delete_caller_payload_before_generation_release {
            () => {{
                if matches!(payload_ownership, DirectPutPayloadOwnership::Caller)
                    && !caller_payload_deleted
                {
                    self.try_delete_payload_shard_keys_at_epoch(
                        effective_bucket_write_reservation.cluster_epoch,
                        req.data_pg_id,
                        req.ec,
                        &req.segment_okh,
                        req.segment_vid,
                        written_shards.iter().map(|written| written.key.clone()),
                    )
                } else {
                    Ok(())
                }
            }};
        }
        macro_rules! cleanup_direct_put_attempt_before_command_ownership {
            () => {{
                let release_result = release_caller_bucket_write_proof_if_unowned!();
                match payload_ownership {
                    DirectPutPayloadOwnership::Caller => {
                        delete_caller_payload_before_generation_release!()?;
                        if !generation_reservation_released {
                            self.release_object_generation_reservation(
                                &req.bucket,
                                &req.key,
                                &req.generation_reservation_id,
                            )?;
                        }
                        // The workflow completed caller-owned cleanup. Do not
                        // let the admitted payload's Drop publish it again.
                        disarm_payload_cleanup();
                    }
                    DirectPutPayloadOwnership::DurableCommand => {}
                }
                release_result?;
            }};
        }
        let mut work_budget = RequestWorkBudget::new(DIRECT_PUT_METADATA_RETRY_BUDGET, None)
            .for_operation("commit_direct_put_metadata")
            .for_pg(pg_id);
        // Invoked only at the existing publication-excluded snapshot exits.
        // A deadline is pressure; a positively observed competing publication
        // survives failed reinspection. A bare optimistic miss proves neither.
        macro_rules! direct_put_snapshot_failure {
            () => {{
                let work_exhausted = work_budget.work_exhausted();
                if mutation_conflict_seen {
                    ObjectPgActionError::ObservedPutMutationConflict { work_exhausted }
                } else if work_exhausted {
                    ObjectPgActionError::Store(StoreError::MetadataCommandRetryWorkExhausted { context: "direct PUT snapshot reinspection work exhausted", publication: crate::PutPublicationKnowledge::PublicationExcluded, observed_put_mutation: false, observation: None })
                } else {
                    ObjectPgActionError::SnapshotReinspectionConflict
                }
            }};
        }
        // A generic work budget cannot know whose publication it waited for.
        // Only this owner may establish exclusion, after successful caller-owned
        // cleanup; never overwrite uncertainty or durable-command ownership.
        macro_rules! direct_put_prepublication_error {
            ($error:expr) => {{
                let mut error = $error;
                if matches!(payload_ownership, DirectPutPayloadOwnership::Caller) {
                    if let ObjectPgActionError::Store(StoreError::MetadataCommandRetryWorkExhausted { publication, observed_put_mutation, .. }) = &mut error {
                        if *publication == crate::PutPublicationKnowledge::Unspecified {
                            *publication = crate::PutPublicationKnowledge::PublicationExcluded;
                        }
                        if *publication == crate::PutPublicationKnowledge::PublicationExcluded {
                            *observed_put_mutation |= mutation_conflict_seen;
                        }
                    }
                }
                error
            }};
        }
        macro_rules! check_direct_put_work_before_command_ownership {
            ($context:literal) => {{
                #[cfg(any(test, feature = "test-hooks"))]
                retry_test_control::limit_direct_put_retry_work(self, DirectPutRetryWorkTestPoint::LoopCheck, &mut work_budget);
                if let Err(error) = work_budget.check($context) {
                    cleanup_direct_put_attempt_before_command_ownership!();
                    return Err(direct_put_prepublication_error!(ObjectPgActionError::Store(error)));
                }
            }};
        }
        macro_rules! reject_expired_direct_put_snapshot_before_command_ownership {
            () => {{
                if Instant::now() >= work_budget.deadline() {
                    cleanup_direct_put_attempt_before_command_ownership!();
                    return Err(direct_put_snapshot_failure!());
                }
            }};
        }
        macro_rules! sleep_direct_put_before_command_ownership_after_contention {
            ($context:literal) => { sleep_direct_put_before_command_ownership_after_contention!(None, $context); };
            ($observation:expr, $context:literal) => {{
                #[cfg(any(test, feature = "test-hooks"))]
                retry_test_control::limit_direct_put_retry_work(self, DirectPutRetryWorkTestPoint::Contention, &mut work_budget);
                if let Err(error) = work_budget.sleep_after_contention($context) {
                    cleanup_direct_put_attempt_before_command_ownership!();
                    let observation: Option<ObjectPgActionError> = $observation;
                    let error = if let Some(observation) = observation {
                        direct_put_exhausted_retry_with_observation!(error, observation)
                    } else {
                        direct_put_prepublication_error!(ObjectPgActionError::Store(error))
                    };
                    return Err(error);
                }
            }};
        }
        // Call only after owner cleanup. A contender's uncertain outcome is
        // diagnostic context, not knowledge about publication of our payload.
        macro_rules! direct_put_exhausted_retry_with_observation {
            ($exhausted:expr, $observation:expr) => {{
                let mut exhausted = $exhausted;
                if let StoreError::MetadataCommandRetryWorkExhausted { publication, observation, .. } = &mut exhausted {
                    *observation = Some(Box::new(crate::error::MetadataRetryObservation::new($observation)));
                    if matches!(payload_ownership, DirectPutPayloadOwnership::DurableCommand) && *publication == crate::PutPublicationKnowledge::Unspecified {
                        *publication = crate::PutPublicationKnowledge::RecoveryOwned;
                    }
                }
                direct_put_prepublication_error!(ObjectPgActionError::Store(exhausted))
            }};
        }
        macro_rules! retry_direct_put_observation_before_command_ownership {
            ($error:expr, $context:literal) => {{
                let error = $error;
                let pending_subject_conflict = matches!(
                    &error,
                    ObjectPgActionError::Store(StoreError::MetadataCommandPendingConflict { .. })
                );
                if !pending_subject_conflict
                    && request_ops::object_pg_action_error_is_retryable_command_observation(&error)
                {
                    #[cfg(any(test, feature = "test-hooks"))]
                    retry_test_control::limit_direct_put_retry_work(self, DirectPutRetryWorkTestPoint::Observation, &mut work_budget);
                    match work_budget.sleep_after_contention($context) {
                        Ok(()) => continue,
                        Err(exhausted) => {
                            cleanup_direct_put_attempt_before_command_ownership!();
                            return Err(direct_put_exhausted_retry_with_observation!(exhausted, error));
                        }
                    }
                }
                cleanup_direct_put_attempt_before_command_ownership!();
                return Err(direct_put_prepublication_error!(error));
            }};
        }
        macro_rules! retry_direct_put_pending_drain_error {
            ($error:ident, $context:literal) => {{
                #[cfg(any(test, feature = "test-hooks"))]
                retry_test_control::limit_direct_put_retry_work(self, DirectPutRetryWorkTestPoint::PendingDrain, &mut work_budget);
                if let Err(exhausted) = work_budget.sleep_after_contention($context) {
                    cleanup_direct_put_attempt_before_command_ownership!();
                    return Err(direct_put_exhausted_retry_with_observation!(exhausted, $error));
                }
                continue;
            }};
        }
        macro_rules! require_direct_put_route_before_command_ownership {
            () => {{
                if let Err(error) = require_valid_route() {
                    cleanup_direct_put_attempt_before_command_ownership!();
                    return Err(ObjectPgActionError::Store(error));
                }
            }};
        }
        let shard_batch: Vec<(&ShardKey, WriteAck)> = written_shards
            .iter()
            .map(|written| (&written.key, written.ack))
            .collect();
        require_direct_put_route_before_command_ownership!();
        let direct_put_metadata_client = match self.direct_put_metadata_primary_client(bucket, key)
        {
            Ok(client) => client,
            Err(error) => {
                cleanup_direct_put_attempt_before_command_ownership!();
                return Err(error.into());
            }
        };
        let direct_put_metadata_route = match direct_put_metadata_client
            .open_direct_put_metadata_route(self.operation_epoch(), object_pg_id, bucket, key)
        {
            Ok(route) => route,
            Err(error) => {
                cleanup_direct_put_attempt_before_command_ownership!();
                return Err(error);
            }
        };
        // Only after authoritative abandonment: pending/ambiguous publication
        // still owns these bytes and must never enter this foreground cleanup.
        // The abandonment path has settled the bucket proof. Complete physical
        // cleanup before this path releases the standalone generation, and do
        // not hide either failure behind the request's terminal diagnostic.
        macro_rules! cleanup_abandoned_direct_put_attempt {
            () => {{
                self.delete_direct_put_segment_payload_shards_at_epoch(
                    effective_bucket_write_reservation.cluster_epoch,
                    req.data_pg_id,
                    req.ec,
                    &req.segment_okh,
                    req.segment_vid,
                    written_shards,
                )?;
                self.release_object_generation_reservation(
                    &req.bucket,
                    &req.key,
                    &req.generation_reservation_id,
                )?;
            }};
        }
        macro_rules! finish_direct_put_after_safe_abandonment {
            () => {{
                #[cfg(test)]
                request_ops::maybe_run_snapshot_reinspection_hook(
                    self.metadata_command_apply_test_hook_scope_id(),
                    &mut work_budget,
                );
                let reinspection_deadline = work_budget.deadline();
                if work_budget
                    .check("direct PUT snapshot reinspection budget exhausted")
                    .is_err()
                {
                    cleanup_abandoned_direct_put_attempt!();
                    return Err(direct_put_snapshot_failure!());
                }
                let snapshot = match direct_put_metadata_route
                    .load_direct_put_commit_snapshot_until(
                        &req.generation_reservation_id,
                        req.generation_id,
                        reinspection_deadline,
                    ) {
                    Ok(snapshot) => snapshot,
                    Err(error) => {
                        cleanup_abandoned_direct_put_attempt!();
                        if error.is_operation_deadline_exhaustion() {
                            return Err(direct_put_snapshot_failure!());
                        }
                        return Err(error);
                    }
                };
                if let Some(outcome) = Self::committed_direct_put_retry_outcome(req, &snapshot)? {
                    return Ok(Ok(outcome));
                }
                observe_direct_put_snapshot_mutation!(&snapshot);
                #[cfg(test)]
                request_ops::maybe_run_before_snapshot_reinspection_action_hook(
                    self.metadata_command_apply_test_hook_scope_id(),
                );
                if Instant::now() >= reinspection_deadline {
                    cleanup_abandoned_direct_put_attempt!();
                    return Err(direct_put_snapshot_failure!());
                }
                let action_result = action(snapshot.auth_snapshot);
                cleanup_abandoned_direct_put_attempt!();
                match action_result {
                    Err(error) => return Ok(Err(error)),
                    Ok(()) => return Err(direct_put_snapshot_failure!()),
                }
            }};
        }
        macro_rules! finish_direct_put_after_pending_uncertainty {
            ($command:ident, $error:expr) => {{
                match self.finish_direct_put_after_pending_command_uncertainty(
                    pg_id,
                    &req.bucket,
                    &$command,
                    $error,
                )? {
                    request_ops::NewObjectMetadataCommandApplyOutcome::Applied
                    | request_ops::NewObjectMetadataCommandApplyOutcome::PublishedPendingRecovery
                    | request_ops::NewObjectMetadataCommandApplyOutcome::TerminalCleanupPending => break $command,
                    request_ops::NewObjectMetadataCommandApplyOutcome::Reinspect(_) => {
                        finish_direct_put_after_safe_abandonment!();
                    }
                    request_ops::NewObjectMetadataCommandApplyOutcome::Abandoned(error) => {
                        cleanup_abandoned_direct_put_attempt!();
                        return Err(error);
                    }
                }
            }};
        }

        let mut snapshot_retry_phase = SnapshotSensitiveRetryPhase::default();
        macro_rules! wait_for_same_object_direct_put_recovery {
            ($command:expr) => {{
                if let Err(error) = self
                    .wait_for_same_object_direct_put_recovery_with_work_budget(
                        pg_id,
                        $command,
                        &mut work_budget,
                    )
                {
                    cleanup_direct_put_attempt_before_command_ownership!();
                    return Err(direct_put_prepublication_error!(error));
                }
                snapshot_retry_phase.require_snapshot_reinspection();
            }};
        }
        macro_rules! wait_for_unrelated_metadata_recovery {
            ($command:expr) => {{
                if let Err(error) = self.wait_for_transferred_metadata_command_with_work_budget(
                    pg_id,
                    $command,
                    &mut work_budget,
                ) {
                    cleanup_direct_put_attempt_before_command_ownership!();
                    return Err(direct_put_prepublication_error!(error));
                }
            }};
        }
        macro_rules! wait_for_direct_put_contender_recovery {
            ($command:expr) => {{
                let contender = $command;
                #[cfg(test)]
                request_ops::maybe_run_direct_put_pending_drain_hook(
                    self.metadata_command_apply_test_hook_scope_id(),
                    &mut work_budget,
                );
                if matches!(
                    contender.payload(),
                    MetadataCommandPayload::CommitDirectPutObject(commit)
                        if commit.object.bucket == req.bucket && commit.object.key == req.key
                ) {
                    wait_for_same_object_direct_put_recovery!(contender);
                } else {
                    // An unrelated key or a cleanup derivative still occupies the
                    // slot needed by this PUT and by its cancellation cleanup.
                    // Wait for that exact lineage to advance, then rebuild from a fresh
                    // snapshot instead of exposing the internal handoff to the caller.
                    wait_for_unrelated_metadata_recovery!(contender);
                    snapshot_retry_phase.require_snapshot_reinspection();
                }
            }};
        }
        // A successful allocation belongs to this live attempt, not its snapshot.
        // Retain it across pre-publication retries so competing PUTs do not
        // repeatedly publish allocator commands that obstruct each other's commits.
        // Snapshots, authorization, and route authority are still revalidated below.
        let mut reserved_version_id = None;
        let validate_payload = || {
            self.validate_registered_payload_shard_acks(
                req.data_pg_id,
                req.ec,
                &req.segment_okh,
                req.segment_vid,
                &shard_batch,
            )
        };
        enum DirectPutPreparation<'attempt> {
            Fresh {
                evaluated_attempt: SnapshotSensitiveEvaluatedAttempt<'attempt>,
                first_insert: Result<bool, MetadataCommandPendingSlotInsertError>,
            },
            MatchingPending,
        }
        let matches_put = |commit: &crate::metadata_command::CommitDirectPutObjectCommand| {
            commit.matches_request(
                &req.bucket,
                &req.key,
                &req.generation_reservation_id,
                req.generation_id,
            ) && commit.bucket_write_reservation == effective_bucket_write_reservation
        };
        let (command, new_pending_command) = 'direct_put_metadata: loop {
            require_direct_put_route_before_command_ownership!();
            check_direct_put_work_before_command_ownership!(
                "direct PUT metadata retry budget exhausted"
            );
            let (mut command, preparation) = loop {
                require_direct_put_route_before_command_ownership!();
                check_direct_put_work_before_command_ownership!(
                    "direct PUT metadata pending retry budget exhausted"
                );
                let pending_command = if snapshot_retry_phase.pending_drain_allowed() {
                    match self.pending_metadata_command_for_bucket_until(
                        pg_id,
                        &req.bucket,
                        work_budget.deadline(),
                    ) {
                        Ok(command) => command,
                        Err(error) => {
                            retry_direct_put_observation_before_command_ownership!(
                                ObjectPgActionError::Store(error),
                                "direct PUT pending command observation retry budget exhausted"
                            );
                        }
                    }
                } else {
                    None
                };
                let Some(command) = pending_command
                else {
                    #[cfg(any(test, feature = "test-hooks"))]
                    if let Err(error) = request_ops::maybe_run_direct_put_snapshot_read_hook(
                        self.metadata_command_apply_test_hook_scope_id(),
                    ) {
                        retry_direct_put_observation_before_command_ownership!(
                            error,
                            "direct PUT commit snapshot retry budget exhausted"
                        );
                    }
                    let snapshot = match direct_put_metadata_route
                        .load_direct_put_commit_snapshot_until(
                            &req.generation_reservation_id,
                            req.generation_id,
                            work_budget.deadline(),
                        ) {
                        Ok(snapshot) => snapshot,
                        Err(error) => {
                            retry_direct_put_observation_before_command_ownership!(
                                error,
                                "direct PUT commit snapshot retry budget exhausted"
                            );
                        }
                    };
                    if snapshot.committed_segments.is_some() {
                        // A durable object may already own these exact staging keys even if
                        // corruption makes the retry snapshot fail validation below. Preserve
                        // payload in that ambiguous durable state and fail closed at metadata.
                        payload_ownership = DirectPutPayloadOwnership::DurableCommand;
                        disarm_payload_cleanup();
                    }
                    if let Some(outcome) = Self::committed_direct_put_retry_outcome(req, &snapshot)?
                    {
                        return Ok(Ok(outcome));
                    }
                    let current_identity = observe_direct_put_snapshot_mutation!(&snapshot);
                    #[cfg(any(test, feature = "test-hooks"))]
                    if retry_test_control::put_workflow_action(self, PutWorkflowTestPoint::DirectSnapshotLoaded) { work_budget.expire_for_test(); }
                    #[cfg(test)]
                    self.maybe_expire_direct_put_budget_after_snapshot_load(&mut work_budget);
                    reject_expired_direct_put_snapshot_before_command_ownership!();
                    match action(snapshot.auth_snapshot.clone()) {
                        Ok(()) => {
                            previous_candidate_identity = Some(current_identity);
                            #[cfg(test)]
                            self.maybe_expire_direct_put_budget_after_action(&mut work_budget);
                            reject_expired_direct_put_snapshot_before_command_ownership!();
                        }
                        Err(error) => {
                            // The winner can publish after an empty pending-slot
                            // observation but before this snapshot is loaded. A
                            // rejected snapshot needs the same convergent cleanup
                            // whether or not we first saw the winner's command.
                            if let Err(cleanup_error) = delete_caller_payload_before_generation_release!() {
                                // Still relinquish the bucket proof, but retain
                                // the generation while physical cleanup is
                                // incomplete. Its failure takes precedence over
                                // the projected condition.
                                let _ = release_caller_bucket_write_proof_if_unowned!();
                                return Err(cleanup_error.into());
                            }
                            caller_payload_deleted = true;
                            if let Err(cleanup_error) = self
                                .release_object_generation_reservation_after_snapshot_rejection(
                                    &req.bucket,
                                    &req.key,
                                    &req.generation_reservation_id,
                                    &mut work_budget,
                                )
                            {
                                cleanup_direct_put_attempt_before_command_ownership!();
                                return Err(cleanup_error);
                            }
                            // The budgeted release already published cleanup for
                            // this exact attempt after deleting its shards. Common
                            // cleanup still owns its bucket proof, but must repeat
                            // neither the deletes nor the release.
                            generation_reservation_released = true;
                            cleanup_direct_put_attempt_before_command_ownership!();
                            return Ok(Err(error));
                        }
                    }
                    let evaluated_attempt = snapshot_retry_phase.snapshot_evaluated();

                    let version_id = if let Some(version_id) = reserved_version_id {
                        version_id
                    } else if req.versioning == crate::BucketVersioningState::Enabled {
                        match self.reserve_next_object_version_for_completion_with_effect_fence(
                            pg_id,
                            &req.bucket,
                            &req.key,
                            effect_fence,
                            &mut require_valid_route,
                        ) {
                            Ok(version_id) => {
                                reserved_version_id = Some(version_id);
                                version_id
                            }
                            Err(error) => {
                                cleanup_direct_put_attempt_before_command_ownership!();
                                return Err(error);
                            }
                        }
                    } else {
                        VersionId::Null
                    };
                    reject_expired_direct_put_snapshot_before_command_ownership!();
                    #[cfg(any(test, feature = "test-hooks"))]
                    {
                        retry_test_control::observe_direct_put_candidate(self, req, version_id);
                        let _ = retry_test_control::put_workflow_action(self, PutWorkflowTestPoint::DirectBeforeBuild);
                    }
                    if let Err(error) = self.maybe_run_before_direct_put_command_id_hook() {
                        retry_direct_put_observation_before_command_ownership!(
                            error,
                            "direct PUT pre-command observation retry budget exhausted"
                        );
                    }
                    if let Err(error) = require_valid_route() {
                        cleanup_direct_put_attempt_before_command_ownership!();
                        return Err(ObjectPgActionError::Store(error));
                    }
                    reject_expired_direct_put_snapshot_before_command_ownership!();
                    let Some(stored_segment_size) =
                        req.encryption.segment_stored_size(req.size)
                    else {
                        cleanup_direct_put_attempt_before_command_ownership!();
                        return Err(ObjectPgActionError::Store(
                            StoreError::PayloadShardSetMismatch {
                                reason: "direct PUT segment has invalid stored codec geometry"
                                    .to_string(),
                            },
                        ));
                    };
                    let integrity_witness = match Self::build_payload_shard_integrity_witness(
                        req.data_pg_id,
                        req.ec,
                        &req.segment_okh,
                        req.segment_vid,
                        stored_segment_size,
                        req.segment_crc64,
                        &shard_batch,
                    ) {
                        Ok(witness) => witness,
                        Err(error) => {
                            cleanup_direct_put_attempt_before_command_ownership!();
                            return Err(error);
                        }
                    };
                    #[cfg(test)]
                    self.maybe_run_before_direct_put_payload_ack_registration_hook()?;
                    if let Err(error) =
                        self.register_fresh_payload_shard_acks(&integrity_witness, effect_fence)
                    {
                        cleanup_direct_put_attempt_before_command_ownership!();
                        return Err(error);
                    }
                    // Validate the staged shards before choosing a log index. Reading
                    // the shards after building lets other writers take that index
                    // while we are still doing payload IO.
                    if let Err(error) = validate_payload() {
                        cleanup_direct_put_attempt_before_command_ownership!();
                        return Err(error);
                    }
                    let durable_shard_integrity = integrity_witness.durable_record();
                    check_direct_put_work_before_command_ownership!(
                        "direct PUT command install retry budget exhausted"
                    );
                    // Keep advisory admission through normal publication. The slot
                    // lock below covers only construction and first insert. Preserve
                    // the exact candidate even on an uncertain insert.
                    work_budget.admit_fresh_command(&self.local_map.runtime_state(), pg_id);
                    let deadline = work_budget.deadline();
                    let build_and_insert = || {
                        let pg_lock = self.local_map.runtime_state().metadata_command_pg_lock(pg_id);
                        let _guard = lock_metadata_command_pg_until(&pg_lock, deadline)
                            .ok_or_else(|| crate::node_client::storage_rpc_deadline_expired(
                                "acquire metadata command PG for direct PUT construction",
                            ))?;
                        let command = direct_put_metadata_route.build_direct_put_commit_command_until(
                            BuildDirectPutCommitCommandReq {
                                request: req,
                                shard_integrity: Some(&durable_shard_integrity),
                                version_id,
                                expected_snapshot: &snapshot,
                                bucket_write_reservation: &effective_bucket_write_reservation,
                            },
                            deadline,
                        )?;
                        self.maybe_run_before_metadata_command_pending_install_hook();
                        let first_insert = self
                            .try_set_pending_metadata_command_for_bucket_locked_with_effect_fence_until(
                                pg_id,
                                &req.bucket,
                                &command,
                                Some(effect_fence),
                                deadline,
                            )
                            .map(|inserted| inserted.is_some());
                        Ok((command, first_insert))
                    };
                    let candidate = build_and_insert();
                    if candidate.is_err() {
                        work_budget.release_fresh_turn();
                    }
                    match candidate {
                        Ok((command, first_insert)) => {
                            break (command, DirectPutPreparation::Fresh {
                                evaluated_attempt,
                                first_insert,
                            });
                        }
                        Err(error @ ObjectPgActionError::StaleDirectPutCommitSnapshot) => {
                            sleep_direct_put_before_command_ownership_after_contention!(
                                Some(error), "direct PUT stale snapshot retry budget exhausted"
                            );
                            continue;
                        }
                        Err(ObjectPgActionError::Store(
                            StoreError::MetadataCommandLogConflict { .. },
                        )) => {
                            let late_conflict_command = match self
                                .pending_metadata_command_for_bucket_until(
                                    pg_id,
                                    &req.bucket,
                                    work_budget.deadline(),
                                )
                            {
                                Ok(pending) => pending,
                                Err(error) => {
                                    retry_direct_put_observation_before_command_ownership!(
                                        ObjectPgActionError::Store(error),
                                        "direct PUT log conflict observation retry budget exhausted"
                                    );
                                }
                            };
                            #[cfg(test)]
                            request_ops::maybe_run_direct_put_pending_drain_hook(
                                self.metadata_command_apply_test_hook_scope_id(),
                                &mut work_budget,
                            );
                            let drain_result = match late_conflict_command.as_ref() {
                                Some(command) => self
                                    .drain_pending_object_metadata_command_with_work_budget(
                                        publisher,
                                        pg_id,
                                        command,
                                        &mut work_budget,
                                    )
                                    .map(|_| ()),
                                None => Ok(()),
                            };
                            match drain_result {
                                Ok(()) => {}
                                Err(ObjectPgActionError::MetadataCommandRecoveryTransferred) => {
                                    wait_for_direct_put_contender_recovery!(
                                        late_conflict_command
                                            .as_ref()
                                            .expect("guard requires a pending command")
                                    );
                                    continue;
                                }
                                Err(error)
                                    if request_ops::object_pg_action_error_is_retryable_pending_drain(
                                        &error,
                                    ) =>
                                {
                                    retry_direct_put_pending_drain_error!(
                                        error,
                                        "direct PUT command log conflict drain retry budget exhausted"
                                    );
                                }
                                Err(error) => {
                                    cleanup_direct_put_attempt_before_command_ownership!();
                                    return Err(direct_put_prepublication_error!(error));
                                }
                            }
                            sleep_direct_put_before_command_ownership_after_contention!(
                                "direct PUT command log conflict retry budget exhausted"
                            );
                            continue;
                        }
                        Err(error) => {
                            retry_direct_put_observation_before_command_ownership!(
                                error,
                                "direct PUT command build retry budget exhausted"
                            );
                        }
                    }
                };

                let matching_direct_put = match command.payload() {
                    MetadataCommandPayload::CommitDirectPutObject(commit)
                        if matches_put(commit) =>
                    {
                        Some(commit.as_ref())
                    }
                    _ => None,
                };
                let is_matching_direct_put = matching_direct_put.is_some();
                let is_same_object_direct_put = matches!(
                    command.payload(),
                    MetadataCommandPayload::CommitDirectPutObject(commit)
                        if commit.object.bucket == req.bucket && commit.object.key == req.key
                );
                if let Some(commit) = matching_direct_put {
                    bucket_write_proof_command_owned = true;
                    if Self::direct_put_command_owns_request_payload(commit, req) {
                        payload_ownership = DirectPutPayloadOwnership::DurableCommand;
                        disarm_payload_cleanup();
                    } else {
                        // The pending command owns the logical reservation and write proof, but
                        // it does not authorize recovery with a different physical payload. Take
                        // responsibility away from the RAII guard before returning: its generic
                        // cleanup would release command-owned state. Disjoint caller staging can
                        // be removed; overlapping keys may be the command's live recovery input
                        // and must remain untouched. Report incomplete disjoint
                        // cleanup before the mismatch, without rearming Drop or
                        // releasing the pending command's reservation.
                        disarm_payload_cleanup();
                        let caller_owned_shards =
                            Self::direct_put_written_shards_not_owned_by_command(
                                commit,
                                req.data_pg_id,
                                written_shards,
                            );
                        if !caller_owned_shards.is_empty() {
                            self.delete_direct_put_segment_payload_shards_at_epoch(
                                effective_bucket_write_reservation.cluster_epoch,
                                req.data_pg_id,
                                req.ec,
                                &req.segment_okh,
                                req.segment_vid,
                                &caller_owned_shards,
                            )?;
                        }
                        return Err(conflicting_pending_object_metadata_command(
                            "pending direct PUT command payload differs from request",
                        ));
                    }
                }
                let abandonment_observation = self
                    .metadata_command_has_abandoned_log_on_acting_set_until(
                        &command,
                        work_budget.deadline(),
                    );
                #[cfg(test)]
                self.maybe_expire_direct_put_budget_after_abandonment_observation(
                    &command,
                    &mut work_budget,
                );
                let has_abandoned_log = match self
                    .resolve_metadata_command_abandonment_observation(
                        pg_id,
                        &command,
                        MetadataCommandRouteMode::Normal,
                        request_ops::MetadataCommandConvergenceRequirement::AllowRecoveryHandoff,
                        abandonment_observation,
                        &mut work_budget,
                    )
                {
                    Ok(request_ops::MetadataCommandAbandonmentObservation::Observed(
                        has_abandoned_log,
                    )) => has_abandoned_log,
                    Ok(request_ops::MetadataCommandAbandonmentObservation::Retry) => continue,
                    Ok(
                        request_ops::MetadataCommandAbandonmentObservation::PublishedPendingRecovery,
                    ) if is_matching_direct_put => {
                        return self
                            .direct_put_outcome_from_published_command(&command)
                            .map(Ok);
                    }
                    Ok(
                        request_ops::MetadataCommandAbandonmentObservation::PublishedPendingRecovery,
                    ) if is_same_object_direct_put => {
                        // Publication may predate our evaluated snapshot. It is
                        // not itself evidence that this subject changed; compare
                        // actual current-object observations on reinspection.
                        // A different direct PUT for this object has crossed its publication
                        // boundary. Reinspect the object even while that command retains the
                        // bucket's pending slot so conditional requests project the winner's
                        // state instead of exposing an internal recovery handoff as SlowDown.
                        snapshot_retry_phase.require_snapshot_reinspection();
                        continue;
                    }
                    Ok(
                        request_ops::MetadataCommandAbandonmentObservation::PublishedPendingRecovery,
                    ) => {
                        // Publication belongs to another object, so it cannot change this
                        // request's object snapshot or staged payload. Wait without joining
                        // its recovery flight, then retry after the bucket slot advances.
                        wait_for_unrelated_metadata_recovery!(&command);
                        continue;
                    }
                    Err(error) => {
                        let error = bucket_snapshot_error_to_object_pg_action_error(error);
                        cleanup_direct_put_attempt_before_command_ownership!();
                        return Err(direct_put_prepublication_error!(error));
                    }
                };
                if has_abandoned_log {
                    if is_matching_direct_put {
                        let exact =
                            ExactPendingObjectMetadataCommand::for_checked_request(&command);
                        let error =
                            match self.finish_exact_pending_object_metadata_command_with_work_budget(
                                pg_id,
                                exact,
                                &mut work_budget,
                            ) {
                                Ok(
                                    PendingObjectMetadataCommandCompletion::Applied
                                    | PendingObjectMetadataCommandCompletion::PublishedPendingRecovery,
                                ) => {
                                    unreachable!(
                                        "already-classified abandoned metadata command was applied"
                                    )
                                }
                                Ok(PendingObjectMetadataCommandCompletion::Abandoned) => {
                                    finish_direct_put_after_safe_abandonment!();
                                }
                                Ok(PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                                    applied: false,
                                }) => {
                                    finish_direct_put_after_safe_abandonment!();
                                }
                                Ok(PendingObjectMetadataCommandCompletion::TerminalCleanupPending {
                                    applied: true,
                                }) => {
                                    unreachable!(
                                        "already-classified abandoned metadata command was applied"
                                    )
                                }
                                Ok(
                                    PendingObjectMetadataCommandCompletion::RetryPartialExactConflict(
                                        _,
                                    ),
                                ) => {
                                    conflicting_pending_object_metadata_command(
                                        "retryable partial pending command for direct put commit",
                                    )
                                }
                                Err(error) => error,
                            };
                        cleanup_direct_put_attempt_before_command_ownership!();
                        return Err(error);
                    }
                    match self.drain_pending_object_metadata_command_with_work_budget(
                        publisher,
                        pg_id,
                        &command,
                        &mut work_budget,
                    ) {
                        Ok(PendingMetadataCommandOutcome::TerminalCleanupPending {
                            applied: false,
                        }) if is_same_object_direct_put => {
                            wait_for_same_object_direct_put_recovery!(&command);
                            continue;
                        }
                        Ok(outcome)
                            if is_same_object_direct_put && outcome.is_logically_applied() =>
                        {
                            snapshot_retry_phase.require_snapshot_reinspection();
                            continue;
                        }
                        Ok(_) => {}
                        Err(ObjectPgActionError::MetadataCommandRecoveryTransferred)
                            if is_same_object_direct_put =>
                        {
                            wait_for_same_object_direct_put_recovery!(&command);
                            continue;
                        }
                        Err(error)
                            if request_ops::object_pg_action_error_is_retryable_pending_drain(
                                &error,
                            ) =>
                        {
                            retry_direct_put_pending_drain_error!(
                                error,
                                "direct PUT abandoned pending drain retry budget exhausted"
                            );
                        }
                        Err(error) => {
                            cleanup_direct_put_attempt_before_command_ownership!();
                            return Err(direct_put_prepublication_error!(error));
                        }
                    }
                    sleep_direct_put_before_command_ownership_after_contention!(
                        "direct PUT abandoned pending drain retry budget exhausted"
                    );
                    continue;
                }
                if is_matching_direct_put {
                    break (command, DirectPutPreparation::MatchingPending);
                }
                if is_same_object_direct_put {
                    let contender_outcome = self
                        .drain_pending_object_metadata_command_outcome_for_semantic_projection_with_work_budget(
                            publisher,
                            pg_id,
                            &command,
                            &mut work_budget,
                        );
                    match contender_outcome {
                        Ok(
                            PendingMetadataCommandOutcome::Applied
                            | PendingMetadataCommandOutcome::PublishedPendingRecovery
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: true,
                            },
                        ) => {
                            snapshot_retry_phase.require_snapshot_reinspection();
                            continue;
                        }
                        Err(ObjectPgActionError::MetadataCommandRecoveryTransferred) => {
                            wait_for_same_object_direct_put_recovery!(&command);
                            continue;
                        }
                        Ok(PendingMetadataCommandOutcome::Abandoned) => {}
                        Ok(PendingMetadataCommandOutcome::TerminalCleanupPending {
                            applied: false,
                        }) => {
                            // Outcome projection relinquishes this unrelated drainer's recovery
                            // flight. Wait without trying to reacquire it; an authorized recovery
                            // worker must remove the abandoned command's retained terminal slot.
                            wait_for_same_object_direct_put_recovery!(&command);
                            continue;
                        }
                        Ok(PendingMetadataCommandOutcome::RetryPartialExactConflict) => {
                            sleep_direct_put_before_command_ownership_after_contention!(
                                "same-object direct PUT partial command retry budget exhausted"
                            );
                            continue;
                        }
                        Err(error) => {
                            if request_ops::object_pg_action_error_is_retryable_pending_drain(
                                &error,
                            ) {
                                retry_direct_put_pending_drain_error!(
                                    error,
                                    "same-object direct PUT pending drain retry budget exhausted"
                                );
                            }
                            cleanup_direct_put_attempt_before_command_ownership!();
                            return Err(direct_put_prepublication_error!(error));
                        }
                    }
                } else if let Err(error) = self
                    .drain_pending_object_metadata_command_with_work_budget(
                        publisher,
                        pg_id,
                        &command,
                        &mut work_budget,
                    )
                {
                    if matches!(error, ObjectPgActionError::MetadataCommandRecoveryTransferred) {
                        wait_for_unrelated_metadata_recovery!(&command);
                        continue;
                    }
                    if request_ops::object_pg_action_error_is_retryable_pending_drain(&error) {
                        #[cfg(test)]
                        request_ops::maybe_run_direct_put_pending_cleanup_retry_hook(
                            self.metadata_command_apply_test_hook_scope_id(),
                            &command,
                            &mut work_budget,
                        )?;
                        retry_direct_put_pending_drain_error!(
                            error,
                            "direct PUT unrelated pending drain retry budget exhausted"
                        );
                    }
                    cleanup_direct_put_attempt_before_command_ownership!();
                    return Err(direct_put_prepublication_error!(error));
                }
                sleep_direct_put_before_command_ownership_after_contention!(
                    "direct PUT unrelated pending drain retry budget exhausted"
                );
            };

            if matches!(preparation, DirectPutPreparation::MatchingPending) {
                if matches!(command.payload(), MetadataCommandPayload::CommitDirectPutObject(commit) if commit.staging.is_none()) {
                    // Current staged writes register acknowledgements under the issued
                    // deadline before installing their command. Validate those rows below
                    // without granting a delayed retry fresh write authority.
                    let stored_segment_size = req.encryption.segment_stored_size(req.size)
                        .ok_or_else(|| ObjectPgActionError::Store(StoreError::PayloadShardSetMismatch {
                            reason: "direct PUT segment has invalid stored codec geometry".to_string(),
                        }))?;
                    let integrity_witness = Self::build_payload_shard_integrity_witness(
                        req.data_pg_id,
                        req.ec,
                        &req.segment_okh,
                        req.segment_vid,
                        stored_segment_size,
                        req.segment_crc64,
                        &shard_batch,
                    )?;
                    #[cfg(test)]
                    self.maybe_run_before_direct_put_payload_ack_registration_hook()?;
                    self.register_matching_direct_put_payload_shard_acks(&command, &integrity_witness)?;
                }
                validate_payload()?;
            }
            let fresh = matches!(preparation, DirectPutPreparation::Fresh { .. });
            if let DirectPutPreparation::Fresh { mut evaluated_attempt, first_insert } = preparation {
                let install_deadline = work_budget.deadline();
                let mut install_may_have_applied = false;
                let mut insert = first_insert;
                let install = loop {
                    match self.resolve_snapshot_sensitive_install(
                        publisher,
                        pg_id,
                        &req.bucket,
                        &command,
                        insert,
                        &mut work_budget,
                        &mut install_may_have_applied,
                        &mut evaluated_attempt,
                    ) {
                        Ok(install) => break install,
                        Err(failure) => {
                            let SnapshotSensitiveInstallFailure {
                                source: error,
                                drained_contender,
                            } = failure;
                            if install_may_have_applied {
                                bucket_write_proof_command_owned = true;
                                payload_ownership = DirectPutPayloadOwnership::DurableCommand;
                                disarm_payload_cleanup();
                            }
                            if let (
                                false,
                                ObjectPgActionError::MetadataCommandRecoveryTransferred,
                                Some(contender),
                            ) = (install_may_have_applied, &error, drained_contender.as_deref())
                            {
                                wait_for_direct_put_contender_recovery!(contender);
                                continue 'direct_put_metadata;
                            }
                            let retryable = if install_may_have_applied {
                                request_ops::object_pg_action_error_is_retryable_command_observation(
                                    &error,
                                )
                            } else {
                                request_ops::object_pg_action_error_is_retryable_pending_drain(
                                    &error,
                                )
                            };
                            if retryable {
                                #[cfg(any(test, feature = "test-hooks"))]
                                if !install_may_have_applied {
                                    retry_test_control::limit_direct_put_retry_work(self, DirectPutRetryWorkTestPoint::PendingInstall, &mut work_budget);
                                }
                                match work_budget.sleep_after_contention(
                                    "direct PUT pending install drain retry budget exhausted",
                                ) {
                                    Ok(()) => {
                                        insert = self.try_install_pending_metadata_command_for_bucket_with_effect_fence_until(
                                            pg_id,
                                            &req.bucket,
                                            &command,
                                            Some(effect_fence),
                                            install_deadline,
                                        );
                                        continue;
                                    },
                                    Err(budget_error) if install_may_have_applied => {
                                        let deadline = Instant::now()
                                            + request_ops::METADATA_COMMAND_PUBLICATION_CONFIRM_BUDGET;
                                        match self.observe_put_pending_install_until(
                                            &mut command,
                                            install_deadline,
                                            deadline,
                                        )? {
                                            PutInstallObservation::Published => {
                                                return self.direct_put_outcome_from_published_command(&command).map(Ok);
                                            }
                                            PutInstallObservation::InstallationExcluded => {
                                                bucket_write_proof_command_owned = false;
                                                payload_ownership = DirectPutPayloadOwnership::Caller;
                                                cleanup_direct_put_attempt_before_command_ownership!();
                                                return Err(direct_put_snapshot_failure!());
                                            }
                                            PutInstallObservation::ExactPending => {}
                                        }
                                        let outcome = self
                                            .finish_new_object_metadata_command_after_uncertainty_until(
                                                pg_id,
                                                &req.bucket,
                                                &command,
                                                ObjectPgActionError::Store(budget_error),
                                                None,
                                                deadline,
                                            )
                                            .map_err(|error| Self::put_pending_install_confirmation_error(&command, error))?;
                                        match outcome {
                                            request_ops::NewObjectMetadataCommandApplyOutcome::Applied
                                            | request_ops::NewObjectMetadataCommandApplyOutcome::PublishedPendingRecovery
                                            | request_ops::NewObjectMetadataCommandApplyOutcome::TerminalCleanupPending => {
                                                return self.direct_put_outcome_from_published_command(&command).map(Ok);
                                            }
                                            request_ops::NewObjectMetadataCommandApplyOutcome::Reinspect(_) => {
                                                finish_direct_put_after_safe_abandonment!();
                                            }
                                            request_ops::NewObjectMetadataCommandApplyOutcome::Abandoned(error) => {
                                                cleanup_abandoned_direct_put_attempt!();
                                                return Err(error);
                                            }
                                        }
                                    }
                                    Err(budget_error) => {
                                        cleanup_direct_put_attempt_before_command_ownership!();
                                        return Err(direct_put_exhausted_retry_with_observation!(budget_error, error));
                                    }
                                }
                            }
                            if install_may_have_applied {
                                return Err(error);
                            }
                            cleanup_direct_put_attempt_before_command_ownership!();
                            return Err(direct_put_uninstalled_pending_drain_error(error));
                        }
                    }
                };
                match install {
                    SnapshotSensitiveInstallOutcome::Installed => {
                        payload_ownership = DirectPutPayloadOwnership::DurableCommand;
                        disarm_payload_cleanup();
                        #[cfg(test)]
                        request_ops::maybe_run_direct_put_pending_installed_hook(
                            self.metadata_command_apply_test_hook_scope_id(),
                            &command,
                            &mut work_budget,
                        );
                    }
                    SnapshotSensitiveInstallOutcome::ReinspectSnapshot => {
                        continue;
                    }
                    SnapshotSensitiveInstallOutcome::ContenderDrained => {
                        // Draining the predecessor is forward progress. Re-enter the FIFO PG
                        // admission path immediately so maintenance arriving afterward cannot
                        // repeatedly overtake this request during voluntary backoff. The outer
                        // loop checks the same absolute work deadline before doing more work.
                        continue;
                    }
                }
            }
            break (command, fresh);
        };

        let mut command = command;
        let mut apply_as_new = new_pending_command;
        let command = 'direct_recovery: loop {
            let recovery = self
                .local_map
                .runtime_state()
                .join_publication_recovery(pg_id, &command, &mut work_budget, true);
            let recovery_guard = match recovery {
                MetadataCommandRecoveryAdmission::Leader(guard) => {
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::Leader,
                        0,
                    );
                    guard
                }
                MetadataCommandRecoveryAdmission::AwaitingAuthorizedRecovery {
                    wait_us,
                    lineage_tip,
                    resolution,
                    ..
                } => {
                    command = lineage_tip;
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::Waited,
                        wait_us,
                    );
                    match resolution {
                        Some(MetadataCommandRecoveryResolution::Outcome(
                            PendingMetadataCommandOutcome::Applied
                            | PendingMetadataCommandOutcome::PublishedPendingRecovery
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: true,
                            },
                        )) => break command,
                        Some(MetadataCommandRecoveryResolution::Outcome(
                            PendingMetadataCommandOutcome::Abandoned
                            | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                applied: false,
                            },
                        )) => finish_direct_put_after_safe_abandonment!(),
                        _ => {}
                    }
                    return Err(
                        ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery,
                    );
                }
                MetadataCommandRecoveryAdmission::Waited {
                    wait_us,
                    lineage_tip,
                    resolution,
                    ..
                } => {
                    command = lineage_tip;
                    apply_as_new = false;
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::Waited,
                        wait_us,
                    );
                    self.emit_pending_slot_action_for_command(pg_id, &command, "drain_wait");
                    if let Some(resolution) = resolution {
                        match resolution {
                            MetadataCommandRecoveryResolution::Outcome(
                                PendingMetadataCommandOutcome::Applied
                                | PendingMetadataCommandOutcome::PublishedPendingRecovery
                                | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                    applied: true,
                                },
                            ) => break command,
                            MetadataCommandRecoveryResolution::Outcome(
                                PendingMetadataCommandOutcome::Abandoned
                                | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                    applied: false,
                                },
                            ) => finish_direct_put_after_safe_abandonment!(),
                            MetadataCommandRecoveryResolution::Outcome(
                                PendingMetadataCommandOutcome::RetryPartialExactConflict,
                            ) => {
                                return Err(ObjectPgActionError::Store(
                                    StoreError::MetadataCommandIrrevocableConvergencePending {
                                        pg_id: command.id().pg_id().get(),
                                        cluster_epoch: command.id().cluster_epoch(),
                                        log_index: command.id().log_index().get(),
                                    },
                                ));
                            }
                            resolution => {
                                return Err(metadata_command_recovery_resolution_error(
                                    &command,
                                    resolution,
                                )
                                .expect(
                                    "irreversible recovery resolution must produce an error",
                                ));
                            }
                        }
                    }
                    if let Err(error) =
                        work_budget.check("direct PUT pending recovery wait budget exhausted")
                    {
                        finish_direct_put_after_pending_uncertainty!(
                            command,
                            ObjectPgActionError::Store(error)
                        );
                    }
                    let waiter_outcome = self
                        .pending_command_recovery_waiter_outcome_with_route_mode_until(
                            pg_id,
                            &command,
                            MetadataCommandRouteMode::Normal,
                            work_budget.deadline(),
                        )?;
                    match waiter_outcome {
                        MetadataCommandRecoveryWaiterOutcome::Applied => {
                            self.emit_metadata_command_recovery_outcome_for_command(
                                pg_id,
                                &command,
                                waiter_outcome.metric_label(),
                            );
                            break command;
                        }
                        MetadataCommandRecoveryWaiterOutcome::MissingNotApplied
                        => {
                            self.emit_metadata_command_recovery_outcome_for_command(
                                pg_id,
                                &command,
                                waiter_outcome.metric_label(),
                            );
                            finish_direct_put_after_safe_abandonment!();
                        }
                        MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied => {
                            let outcome = match (new_pending_command, waiter_outcome) {
                                (true, MetadataCommandRecoveryWaiterOutcome::MissingNotApplied) => {
                                    "cleanup_suppressed_waiter_missing_not_applied"
                                }
                                (
                                    true,
                                    MetadataCommandRecoveryWaiterOutcome::ReplacedNotApplied,
                                ) => "cleanup_suppressed_waiter_replaced_not_applied",
                                _ => waiter_outcome.metric_label(),
                            };
                            self.emit_metadata_command_recovery_outcome_for_command(
                                pg_id, &command, outcome,
                            );
                            // The recovery leader may have reissued and applied a matching
                            // command, so the owner cannot safely tear down payload state here.
                            return Err(conflicting_pending_object_metadata_command(
                                "retryable partial pending command for direct put commit",
                            ));
                        }
                        MetadataCommandRecoveryWaiterOutcome::StillPending => {
                            self.emit_metadata_command_recovery_outcome_for_command(
                                pg_id,
                                &command,
                                waiter_outcome.metric_label(),
                            );
                            if let Err(error) = work_budget.sleep_after_contention(
                                "direct PUT pending recovery retry budget exhausted",
                            ) {
                                finish_direct_put_after_pending_uncertainty!(
                                    command,
                                    ObjectPgActionError::Store(error)
                                );
                            }
                            continue;
                        }
                    }
                }
                MetadataCommandRecoveryAdmission::TimedOut {
                    wait_us,
                    lineage_tip,
                    resolution,
                    ..
                } => {
                    command = lineage_tip;
                    apply_as_new = false;
                    self.emit_metadata_command_recovery_admission_for_command(
                        pg_id,
                        &command,
                        observability::MetadataCommandRecoveryAdmissionKind::TimedOut,
                        wait_us,
                    );
                    self.emit_metadata_command_recovery_outcome_for_command(
                        pg_id,
                        &command,
                        "timed_out",
                    );
                    self.emit_pending_slot_action_for_command(pg_id, &command, "drain_timeout");
                    #[cfg(test)]
                    request_ops::maybe_run_pending_command_recovery_timeout_hook(
                        self.metadata_command_apply_test_hook_scope_id(),
                        &command,
                        &mut work_budget,
                    );
                    // A remote recovery owner cannot signal this process's flight.
                    // Only positive evidence for this PUT can resolve an uncertain
                    // handoff. A missing slot alone may also mean a reissue.
                    if !matches!(resolution, Some(MetadataCommandRecoveryResolution::Outcome(_)))
                        && matches!(command.payload(), MetadataCommandPayload::CommitDirectPutObject(commit)
                            if matches_put(commit))
                        && Instant::now() < work_budget.deadline()
                        && matches!(
                            self.pending_command_recovery_waiter_outcome_with_route_mode_until(
                                pg_id, &command, MetadataCommandRouteMode::Normal, work_budget.deadline(),
                            ),
                            Ok(MetadataCommandRecoveryWaiterOutcome::Applied)
                        )
                    {
                        self.emit_metadata_command_recovery_outcome_for_command(
                            pg_id, &command, MetadataCommandRecoveryWaiterOutcome::Applied.metric_label(),
                        );
                        break command;
                    }
                    if let Some(resolution) = resolution {
                        match resolution {
                            MetadataCommandRecoveryResolution::Outcome(
                                PendingMetadataCommandOutcome::Applied
                                | PendingMetadataCommandOutcome::PublishedPendingRecovery
                                | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                    applied: true,
                                },
                            ) => break command,
                            MetadataCommandRecoveryResolution::Outcome(
                                PendingMetadataCommandOutcome::Abandoned
                                | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                    applied: false,
                                },
                            ) => finish_direct_put_after_safe_abandonment!(),
                            MetadataCommandRecoveryResolution::Outcome(
                                PendingMetadataCommandOutcome::RetryPartialExactConflict,
                            ) => {
                                return Err(ObjectPgActionError::Store(
                                    StoreError::MetadataCommandIrrevocableConvergencePending {
                                        pg_id: command.id().pg_id().get(),
                                        cluster_epoch: command.id().cluster_epoch(),
                                        log_index: command.id().log_index().get(),
                                    },
                                ));
                            }
                            resolution => {
                                let error = metadata_command_recovery_resolution_error(
                                    &command,
                                    resolution,
                                )
                                .expect("irreversible recovery resolution must produce an error");
                                if work_budget
                                    .sleep_after_contention(
                                        "direct PUT authorized recovery handoff budget exhausted",
                                    )
                                    .is_ok()
                                {
                                    continue;
                                }
                                return Err(error);
                            }
                        }
                    }
                    if let Err(error) = work_budget.sleep_after_contention(
                        "direct PUT pending recovery retry budget exhausted",
                    ) {
                        finish_direct_put_after_pending_uncertainty!(
                            command,
                            ObjectPgActionError::Store(error)
                        );
                    }
                    continue;
                }
            };

            #[cfg(test)]
            let injected_uncertainty = match
                request_ops::maybe_force_direct_put_metadata_apply_uncertainty(
                    self.metadata_command_apply_test_hook_scope_id(),
                    &command,
                ) {
                    request_ops::DirectPutMetadataApplyUncertaintyTestAction::None => false,
                    request_ops::DirectPutMetadataApplyUncertaintyTestAction::Inject => true,
                    request_ops::DirectPutMetadataApplyUncertaintyTestAction::InjectAfterBudgetExpiry => {
                        work_budget.expire_for_test();
                        true
                    }
                };
            #[cfg(not(test))]
            let injected_uncertainty = false;
            #[cfg(feature = "test-publication-handoff")]
            let injected_uncertainty = if apply_as_new && crate::publication_request::handoff::inject(&command) {
                work_budget.expire_for_test();
                true
            } else {
                injected_uncertainty
            };
            let mut apply = if injected_uncertainty {
                let id = command.id();
                Err(ObjectPgActionError::Store(
                    StoreError::MetadataCommandOutcomeUnconfirmed {
                        pg_id: id.pg_id().get(),
                        cluster_epoch: id.cluster_epoch(),
                        log_index: id.log_index().get(),
                    },
                ))
            } else if apply_as_new {
                self.apply_new_object_metadata_command_for_bucket_or_reinspect_with_recovery_guard(
                    pg_id,
                    &req.bucket,
                    &command,
                    &mut work_budget,
                    &recovery_guard,
                )
            } else {
                self.apply_recovered_pending_object_metadata_command_for_bucket_or_reinspect_with_recovery_guard(
                    pg_id,
                    &req.bucket,
                    &command,
                    &mut work_budget,
                    &recovery_guard,
                )
            };
            let mut unresolved_irreversible = None;
            work_budget.release_fresh_turn();
            let apply = loop {
                match apply {
                    Ok(apply) => break apply,
                    Err(error) if metadata_command_irreversible_resolution(&error).is_some() => {
                        let resolution = metadata_command_irreversible_resolution(&error)
                            .expect("guard requires typed irreversible uncertainty");
                        command = recovery_guard.lineage_tip();
                        apply_as_new = false;
                        unresolved_irreversible = Some(resolution);
                        // The request still owns this exact flight and its active route. Retry
                        // there before depending on a later heartbeat to authorize recovery.
                        if work_budget
                            .sleep_after_contention(
                                "direct PUT same-route convergence budget exhausted",
                            )
                            .is_err()
                        {
                            recovery_guard.mark_irreversible_handoff(resolution);
                            self.relinquish_metadata_command_recovery_guard(recovery_guard);
                            #[cfg(feature = "test-publication-handoff")]
                            crate::publication_request::handoff::record(&command, "relinquished");
                            continue 'direct_recovery;
                        }
                        apply = self
                            .apply_recovered_pending_object_metadata_command_for_bucket_or_reinspect_with_recovery_guard(
                                pg_id,
                                &req.bucket,
                                &command,
                                &mut work_budget,
                                &recovery_guard,
                            );
                    }
                    Err(error) if unresolved_irreversible.is_some() => {
                        recovery_guard.mark_irreversible_handoff(
                            unresolved_irreversible
                                .expect("same-route retry requires irreversible progress"),
                        );
                        if request_ops::object_pg_action_error_is_retryable_command_observation(
                            &error,
                        ) {
                            self.relinquish_metadata_command_recovery_guard(recovery_guard);
                            continue 'direct_recovery;
                        }
                        self.relinquish_metadata_command_recovery_guard(recovery_guard);
                        return Err(error);
                    }
                    Err(error) if recovery_guard.lineage_advanced_from(&command) => {
                        self.relinquish_metadata_command_recovery_guard(recovery_guard);
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
            };
            match apply {
                outcome @ (request_ops::NewObjectMetadataCommandApplyOutcome::Applied
                | request_ops::NewObjectMetadataCommandApplyOutcome::PublishedPendingRecovery
                | request_ops::NewObjectMetadataCommandApplyOutcome::TerminalCleanupPending) => {
                    let outcome = outcome
                        .pending_metadata_command_outcome()
                        .expect("logically applied command must produce a recovery outcome");
                    recovery_guard.record_outcome(outcome);
                    self.emit_metadata_command_recovery_outcome_for_command(
                        pg_id,
                        &command,
                        outcome.metric_label(),
                    );
                    if outcome.retains_pending_slot() {
                        self.relinquish_metadata_command_recovery_guard(recovery_guard);
                    }
                    break command;
                }
                request_ops::NewObjectMetadataCommandApplyOutcome::Reinspect(_error) => {
                    recovery_guard.record_outcome(PendingMetadataCommandOutcome::Abandoned);
                    finish_direct_put_after_safe_abandonment!();
                }
                request_ops::NewObjectMetadataCommandApplyOutcome::Abandoned(error) => {
                    recovery_guard.record_outcome(PendingMetadataCommandOutcome::Abandoned);
                    cleanup_abandoned_direct_put_attempt!();
                    return Err(error);
                }
            }
        };

        debug_assert!(matches!(
            payload_ownership,
            DirectPutPayloadOwnership::DurableCommand
        ));

        self.direct_put_outcome_from_published_command(&command)
            .map(Ok)
    }

    fn direct_put_outcome_from_published_command(
        &self,
        command: &MetadataCommandEnvelope,
    ) -> Result<FinalizeDirectPutObjectOutcome, ObjectPgActionError> {
        match command.payload() {
            MetadataCommandPayload::CommitDirectPutObject(commit) => {
                #[cfg(any(test, feature = "test-hooks"))]
                crate::node::maybe_run_after_direct_put_metadata_publish_hook(
                    self.metadata_primary_test_hook_node().test_hook_scope_id(),
                    &commit.object.bucket,
                    &commit.object.key,
                )?;
                Ok(FinalizeDirectPutObjectOutcome {
                    version_id: commit.object.version_id,
                    encryption: commit.object.encryption.clone(),
                    live_tags: commit.object.tags.clone(),
                    live_size: commit.object.size,
                    live_last_modified: commit.last_modified_millis,
                    stale_generation_id: commit.stale_payload.as_ref().map(
                        |payload| match payload {
                            ObjectPayloadReclaimCommand::Segments(reclaim) => reclaim.generation_id,
                            ObjectPayloadReclaimCommand::Multipart(reclaim) => {
                                reclaim.generation_id
                            }
                        },
                    ),
                })
            }
            _ => unreachable!("direct put commit pending command kind changed"),
        }
    }

    fn committed_direct_put_retry_outcome(
        req: &CommitDirectPutObjectReq,
        snapshot: &crate::DirectPutCommitStorageSnapshot,
    ) -> Result<Option<FinalizeDirectPutObjectOutcome>, ObjectPgActionError> {
        let Some(segments) = snapshot.committed_segments.as_ref() else {
            return Ok(None);
        };
        let Some(live) = snapshot
            .current
            .as_ref()
            .and_then(crate::StoredObject::as_live)
        else {
            return Err(ObjectPgActionError::InvalidRequest {
                reason: "direct PUT committed retry snapshot has segments but no live object"
                    .to_string(),
            });
        };
        let version_shape_matches = match req.versioning {
            crate::BucketVersioningState::Enabled => !live.version_id.is_null(),
            crate::BucketVersioningState::Disabled | crate::BucketVersioningState::Suspended => {
                live.version_id.is_null()
            }
        };
        let expected_etag = ObjectEtag::single_part(req.etag_crc64);
        if live.bucket != req.bucket
            || live.key != req.key
            || !version_shape_matches
            || live.owner != req.owner
            || live.acl_grants != req.acl_grants
            || live.public_read != req.public_read
            || live.generation_id != req.generation_id
            || live.size != req.size
            || live.etag != expected_etag
            || live.ec != req.ec
            || live.layout != ObjectLayout::Standard
            || live.tags != req.tags
            || live.metadata_blob.as_ref() != Some(&req.metadata_blob)
            || live.system_metadata_blob.as_ref() != Some(&req.system_metadata_blob)
            || live.object_lock != req.object_lock
            || live.encryption != req.encryption
        {
            return Err(ObjectPgActionError::InvalidRequest {
                reason: "direct PUT committed retry live object does not match request".to_string(),
            });
        }
        if segments.len() != 1 {
            return Err(ObjectPgActionError::InvalidRequest {
                reason: "direct PUT committed retry must have exactly one committed segment"
                    .to_string(),
            });
        }
        let segment = &segments[0];
        if segment.bucket != req.bucket
            || segment.key != req.key
            || segment.version_id != live.version_id
            || segment.segment_index != req.segment_index
            || segment.size != req.size
            || segment.segment_crc64 != req.segment_crc64
            || segment.segment_okh != req.segment_okh
            || segment.segment_vid != req.segment_vid
            || segment.data_pg_id != req.data_pg_id
            || segment.placement_cluster_epoch != req.bucket_write_reservation.cluster_epoch
            || segment.ec_k != req.ec.k
            || segment.ec_m != req.ec.m
        {
            return Err(ObjectPgActionError::InvalidRequest {
                reason: "direct PUT committed retry segment does not match request".to_string(),
            });
        }
        Ok(Some(FinalizeDirectPutObjectOutcome {
            version_id: live.version_id,
            encryption: live.encryption.clone(),
            live_tags: live.tags.clone(),
            live_size: live.size,
            live_last_modified: live.last_modified,
            stale_generation_id: snapshot.committed_stale_generation_id,
        }))
    }

    fn direct_put_command_owns_request_payload(
        command: &CommitDirectPutObjectCommand,
        req: &CommitDirectPutObjectReq,
    ) -> bool {
        let [segment] = command.segments.as_slice() else {
            return false;
        };
        segment.bucket == req.bucket
            && segment.key == req.key
            && segment.segment_index == req.segment_index
            && segment.size == req.size
            && segment.segment_crc64 == req.segment_crc64
            && segment.segment_okh == req.segment_okh
            && segment.segment_vid == req.segment_vid
            && segment.data_pg_id == req.data_pg_id
            && segment.placement_cluster_epoch == req.bucket_write_reservation.cluster_epoch
            && segment.ec_k == req.ec.k
            && segment.ec_m == req.ec.m
    }

    fn direct_put_written_shards_not_owned_by_command(
        command: &CommitDirectPutObjectCommand,
        request_data_pg_id: u32,
        written_shards: &[WrittenShardAck],
    ) -> Vec<WrittenShardAck> {
        let command_owned_keys: HashSet<ShardKey> = command
            .segments
            .iter()
            .filter(|segment| segment.data_pg_id == request_data_pg_id)
            .flat_map(|segment| {
                Self::payload_shard_set_keys(
                    &segment.segment_okh,
                    segment.segment_vid,
                    EcShape {
                        k: segment.ec_k,
                        m: segment.ec_m,
                    },
                )
            })
            .collect();
        written_shards
            .iter()
            .filter(|written| !command_owned_keys.contains(&written.key))
            .cloned()
            .collect()
    }

    #[cfg(test)]
    fn prepare_commit_direct_put_object_command(
        &self,
        pg_id: PgId,
        object_pg: &crate::PgStore,
        req: &CommitDirectPutObjectReq,
        written_shards: &[WrittenShardAck],
        version_id: VersionId,
        bucket_write_reservation: BucketWriteReservationProof,
    ) -> Result<MetadataCommandEnvelope, ObjectPgActionError> {
        let reserved_generation = object_pg.get_object_generation_reservation(
            &req.bucket,
            &req.key,
            &req.generation_reservation_id,
        )?;
        if reserved_generation != req.generation_id {
            return Err(ObjectPgActionError::InvalidRequest {
                reason: format!(
                    "object generation reservation mismatch: reserved {} but commit requested {}",
                    reserved_generation.get(),
                    req.generation_id.get()
                ),
            });
        }

        let last_modified_millis = crate::clock::current_time_millis();
        let write_sequence =
            object_pg.next_object_write_sequence(req.bucket.as_str(), req.key.as_str())?;
        let stale_payload = if version_id.is_null() {
            self.snapshot_direct_put_stale_payload_command(
                object_pg,
                &req.bucket,
                &req.key,
                last_modified_millis,
            )?
        } else {
            None
        };

        let stored_segment_size = req.encryption.segment_stored_size(req.size).ok_or_else(|| {
            ObjectPgActionError::Store(StoreError::PayloadShardSetMismatch {
                reason: "direct PUT segment has invalid stored codec geometry".to_string(),
            })
        })?;
        let shard_batch: Vec<_> = written_shards
            .iter()
            .map(|written| (&written.key, written.ack))
            .collect();
        let shard_integrity = Self::build_payload_shard_integrity_witness(
            req.data_pg_id,
            req.ec,
            &req.segment_okh,
            req.segment_vid,
            stored_segment_size,
            req.segment_crc64,
            &shard_batch,
        )?
        .durable_record();
        let segment_record = ObjectSegmentRecord {
            shard_integrity: Some(shard_integrity),
            bucket: req.bucket.clone(),
            key: req.key.clone(),
            version_id,
            segment_index: req.segment_index,
            size: req.size,
            segment_crc64: req.segment_crc64,
            segment_okh: req.segment_okh,
            segment_vid: req.segment_vid,
            data_pg_id: req.data_pg_id,
            placement_cluster_epoch: self.operation_epoch(),
            ec_k: req.ec.k,
            ec_m: req.ec.m,
        };
        let object = PutLiveObjectReq {
            bucket: req.bucket.clone(),
            key: req.key.clone(),
            version_id,
            owner: req.owner.clone(),
            acl_grants: req.acl_grants.clone(),
            public_read: req.public_read,
            generation_id: req.generation_id,
            size: req.size,
            etag: ObjectEtag::single_part(req.etag_crc64),
            ec: req.ec,
            layout: ObjectLayout::Standard,
            tags: req.tags.clone(),
            metadata_blob: Some(req.metadata_blob.clone()),
            system_metadata_blob: Some(req.system_metadata_blob.clone()),
            object_lock: req.object_lock,
            encryption: req.encryption.clone(),
        };
        let command_id = self.next_object_metadata_command_id_from_locked_pg(pg_id, object_pg)?;
        let command = CommitDirectPutObjectCommand {
            staging: object_pg
                .load_direct_put_staging(&req.bucket, &req.key, &req.generation_reservation_id)?
                .map(|staging| staging.placement),
            object,
            segments: vec![segment_record],
            generation_reservation_id: req.generation_reservation_id.clone(),
            write_sequence,
            last_modified_millis,
            stale_payload,
            bucket_write_reservation,
        };
        Ok(MetadataCommandEnvelope::new(
            command_id,
            MetadataCommandPayload::CommitDirectPutObject(Box::new(command)),
        ))
    }

    #[cfg(test)]
    fn snapshot_direct_put_stale_payload_command(
        &self,
        pg: &crate::PgStore,
        bucket: &BucketName,
        key: &ObjectKey,
        created_at: u64,
    ) -> Result<Option<ObjectPayloadReclaimCommand>, MetadataError> {
        let stored = match PgMetadataStore::get_object_version(pg, bucket, key, VersionId::Null) {
            Ok(stored) => stored,
            Err(MetadataError::ObjectNotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let record = match stored {
            crate::StoredObject::Live(record) => record,
            crate::StoredObject::DeleteMarker(_) => return Ok(None),
        };

        Ok(Some(Self::snapshot_live_object_payload_reclaim_command(
            pg, bucket, key, &record, created_at,
        )?))
    }

    #[cfg(test)]
    fn snapshot_live_object_payload_reclaim_command(
        pg: &crate::PgStore,
        bucket: &BucketName,
        key: &ObjectKey,
        record: &crate::LiveObjectRecord,
        created_at: u64,
    ) -> Result<ObjectPayloadReclaimCommand, MetadataError> {
        match record.layout {
            ObjectLayout::Standard => {
                let segments =
                    PgMetadataStore::get_object_segments(pg, bucket, key, record.version_id)?;
                Ok(ObjectPayloadReclaimCommand::Segments(
                    ObjectSegmentsReclaimRecord {
                        bucket: bucket.clone(),
                        key: key.clone(),
                        generation_id: record.generation_id,
                        created_at,
                        segments: segments
                            .into_iter()
                            .map(|segment| ObjectSegmentsReclaimSegmentRecord {
                                segment_index: segment.segment_index,
                                segment_okh: segment.segment_okh,
                                segment_vid: segment.segment_vid,
                                data_pg_id: segment.data_pg_id,
                                placement_cluster_epoch: segment.placement_cluster_epoch,
                                ec: EcShape {
                                    k: segment.ec_k,
                                    m: segment.ec_m,
                                },
                            })
                            .collect(),
                    },
                ))
            }
            ObjectLayout::MultipartManifest { .. } => {
                let parts = PgMetadataStore::get_object_parts(pg, bucket, key, record.version_id)?;
                let mut streaming_segments = Vec::new();
                for part in &parts {
                    streaming_segments.extend(PgMetadataStore::get_multipart_part_segments(
                        pg,
                        bucket,
                        key,
                        record.version_id,
                        part.part_number,
                    )?);
                }
                Ok(ObjectPayloadReclaimCommand::Multipart(
                    MultipartReclaimRecord::from_object_parts(
                        bucket,
                        key,
                        record.generation_id,
                        created_at,
                        &parts,
                        &streaming_segments,
                    ),
                ))
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn delete_direct_put_segment_payload_shards(
        &self,
        data_pg_id: u32,
        ec: EcShape,
        segment_okh: &[u8; 16],
        segment_vid: GenerationId,
        written_shards: &[WrittenShardAck],
    ) {
        self.delete_payload_shard_keys_best_effort(
            data_pg_id,
            ec,
            segment_okh,
            segment_vid,
            written_shards.iter().map(|written| written.key.clone()),
        );
    }

    fn delete_direct_put_segment_payload_shards_at_epoch(
        &self,
        operation_epoch: ClusterEpoch,
        data_pg_id: u32,
        ec: EcShape,
        segment_okh: &[u8; 16],
        segment_vid: GenerationId,
        written_shards: &[WrittenShardAck],
    ) -> Result<(), StoreError> {
        self.try_delete_payload_shard_keys_at_epoch(
            operation_epoch,
            data_pg_id,
            ec,
            segment_okh,
            segment_vid,
            written_shards.iter().map(|written| written.key.clone()),
        )
    }

    #[cfg(test)]
    pub(crate) fn create_put_object_stream_session_record(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
        encryption: ObjectEncryption,
    ) -> Result<(), ObjectPgActionError> {
        self.create_put_object_stream_session_record_with_cleanup_deadline(
            bucket, key, session_id, encryption, None,
        )
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn create_put_object_stream_session_record_with_cleanup_deadline(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
        encryption: ObjectEncryption,
        cleanup_after: Option<u64>,
    ) -> Result<(), ObjectPgActionError> {
        self.create_put_object_stream_session_record_with_route_validation(
            PutObjectMutationEffectRoute {
                bucket_pg_id: self.bucket_metadata_pg(bucket),
                object_pg_id: self.object_metadata_pg(bucket, key),
                bucket,
                key,
                effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            },
            session_id,
            encryption,
            cleanup_after,
            || Ok(()),
        )
    }

    fn create_put_object_stream_session_record_with_route_validation(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        session_id: &SessionId,
        encryption: ObjectEncryption,
        cleanup_after: Option<u64>,
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<(), ObjectPgActionError> {
        let PutObjectMutationEffectRoute {
            bucket,
            key,
            effect_fence,
            object_pg_id,
            ..
        } = route;
        let pg_id = object_pg_id.pg_id();
        let mut work_budget = RequestWorkBudget::new(PUT_OBJECT_STREAM_CREATE_RETRY_BUDGET, None)
            .for_operation("create_put_object_stream_session")
            .for_pg(pg_id);
        loop {
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            work_budget
                .check("put object stream create retry budget exhausted")
                .map_err(ObjectPgActionError::Store)?;
            let reservation = match self.acquire_durable_bucket_write_reservation_with_effect_fence(
                bucket,
                PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
                Some(key.as_str()),
                Some(effect_fence),
            ) {
                Ok(reservation) => reservation,
                Err(BucketSnapshotLoadError::Metadata(MetadataError::BucketWriteDraining)) => {
                    self.wait_for_durable_bucket_write_drain(bucket)
                        .map_err(bucket_snapshot_error_to_object_pg_action_error)?;
                    continue;
                }
                Err(error) => return Err(bucket_snapshot_error_to_object_pg_action_error(error)),
            };
            let proof = BucketWriteReservationProof::from(&reservation.record);
            let request = CreateStreamUploadReq {
                session_id: session_id.clone(),
                bucket: bucket.clone(),
                key: key.clone(),
                target: StreamUploadTarget::PutObject,
                encryption,
            };
            let result = self.create_put_object_stream_session_record_under_reservation(
                request,
                cleanup_after,
                proof.clone(),
                route,
                &mut require_valid_route,
                &mut work_budget,
            );
            let release_result = match &result {
                Ok(BucketWriteReservationDisposition::TransferredToCommand) => Ok(()),
                Ok(BucketWriteReservationDisposition::PreserveForOwnershipCheckFailure) => Ok(()),
                Ok(BucketWriteReservationDisposition::ReleaseByCaller) => self
                    .release_durable_bucket_write_reservation(reservation)
                    .map_err(bucket_snapshot_error_to_object_pg_action_error),
                Err(_) => {
                    match self.pending_metadata_command_uses_bucket_write_reservation(
                        pg_id, bucket, &proof,
                    ) {
                        Ok(true) => Ok(()),
                        // Creation owns generation and session atomically. A
                        // failed attempt has no standalone generation to release.
                        Ok(false) => self
                            .release_durable_bucket_write_reservation(reservation)
                            .map_err(bucket_snapshot_error_to_object_pg_action_error),
                        Err(error) => Err(error),
                    }
                }
            };
            return match (result, release_result) {
                (Ok(_), Ok(())) => Ok(()),
                (Ok(_), Err(error)) => Err(error),
                (Err(error), Ok(())) | (Err(error), Err(_)) => Err(error),
            };
        }
    }

    fn create_put_object_stream_session_record_under_reservation(
        &self,
        request: CreateStreamUploadReq,
        cleanup_after: Option<u64>,
        bucket_write_reservation: BucketWriteReservationProof,
        route: PutObjectMutationEffectRoute<'_>,
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
        work_budget: &mut RequestWorkBudget,
    ) -> Result<BucketWriteReservationDisposition, ObjectPgActionError> {
        let publisher = crate::metadata_command::metadata_command_publisher!(
            CreatePutObjectStreamSessionRecordUnderReservation
        );
        let bucket = &request.bucket;
        let key = &request.key;
        if request.bucket != *route.bucket || request.key != *route.key {
            return Err(ObjectPgActionError::Store(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "create put object stream session record",
                },
            ));
        }
        let object_pg_id = route.object_pg_id;
        let pg_id = object_pg_id.pg_id();
        debug_assert_eq!(request.target, StreamUploadTarget::PutObject);
        let mut snapshot_retry_phase = SnapshotSensitiveRetryPhase::default();
        loop {
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            work_budget
                .check("put object stream create retry budget exhausted")
                .map_err(ObjectPgActionError::Store)?;
            let applied_commands = if snapshot_retry_phase.pending_drain_allowed() {
                self.drain_pending_object_metadata_commands_for_publisher_collect_waiting_for_recovery(
                    publisher,
                    pg_id,
                    bucket,
                    work_budget,
                )?
            } else {
                CollectedPendingObjectMetadataCommands::empty_drained()
            };
            let expected_command = applied_stream_create_command(
                applied_commands.commands(),
                &request,
                cleanup_after,
            );
            let mutation_client = self.object_mutation_metadata_primary_client(bucket, key)?;
            let stream_creation_route = mutation_client
                .open_stream_upload_creation_metadata_route(
                    self.operation_epoch(),
                    object_pg_id,
                    bucket,
                    key,
                )?;
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            if stream_creation_route.matching_stream_upload_exists(&request, expected_command)? {
                return Ok(BucketWriteReservationDisposition::ReleaseByCaller);
            }
            applied_commands.require_drained_for_unmatched_request()?;
            let mut evaluated_attempt = snapshot_retry_phase.snapshot_evaluated();
            if let Err(error) = require_valid_route() {
                return Err(ObjectPgActionError::Store(error));
            }
            #[cfg(test)]
            request_ops::maybe_run_before_stream_put_create_command_id_hook(
                self.metadata_command_apply_test_hook_scope_id(),
            );
            let command = match stream_creation_route.build_create_stream_upload_command(
                BuildCreateStreamUploadCommandReq {
                    effect_fence: route.effect_fence,
                    placement: PayloadPlacementInput::from_local_map(&self.local_map),
                    request: &request,
                    cleanup_after,
                    precondition: CreateStreamUploadPrecondition::PutObjectNoCurrentCheck {},
                    bucket_write_reservation: &bucket_write_reservation,
                },
            ) {
                Ok(command) => command,
                Err(ObjectPgActionError::StaleObjectReadSubject) => {
                    work_budget
                        .sleep_after_contention(
                            "put object stream create stale read retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                Err(ObjectPgActionError::Store(StoreError::MetadataCommandLogConflict {
                    ..
                })) => {
                    let drain_result = self
                        .drain_one_pending_object_metadata_command_waiting_for_recovery(
                            publisher,
                            pg_id,
                            bucket,
                            work_budget,
                        );
                    drain_result?;
                    work_budget
                        .sleep_after_contention(
                            "put object stream create log conflict retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                Err(error) => {
                    return Err(error);
                }
            };
            if let Err(error) = require_valid_route() {
                return Err(ObjectPgActionError::Store(error));
            }
            #[cfg(any(test, feature = "test-hooks"))]
            request_ops::maybe_run_before_stream_put_create_pending_install_hook(
                self.metadata_command_apply_test_hook_scope_id(),
            );
            self.maybe_run_before_metadata_command_pending_install_hook();
            let install = self
                .install_snapshot_sensitive_metadata_command_or_wait_for_recovery(
                publisher,
                pg_id,
                bucket,
                &command,
                Some(route.effect_fence),
                work_budget,
                &mut evaluated_attempt,
            );
            match install {
                Err(error) => {
                    return Err(error);
                }
                Ok(SnapshotSensitiveInstallOutcome::Installed) => {}
                Ok(
                    SnapshotSensitiveInstallOutcome::ReinspectSnapshot
                    | SnapshotSensitiveInstallOutcome::ContenderDrained,
                ) => {
                    work_budget
                        .sleep_after_contention(
                            "put object stream create pending install retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
            }
            match self.apply_new_snapshot_sensitive_metadata_command_or_wait_for_recovery(
                pg_id,
                bucket,
                &command,
                work_budget,
            ) {
                Ok(ExactPendingObjectMetadataCommandOutcome::Applied) => {
                    return Ok(BucketWriteReservationDisposition::TransferredToCommand);
                }
                Ok(ExactPendingObjectMetadataCommandOutcome::Reinspect) => {
                    work_budget
                        .sleep_after_contention(
                            "put object stream create recovery retry budget exhausted",
                        )
                        .map_err(ObjectPgActionError::Store)?;
                    continue;
                }
                Err(error) => {
                    return Err(error);
                }
            }
        }
    }

    pub fn load_stream_upload_session(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
    ) -> Result<StreamUploadRecord, crate::StreamUploadFailure> {
        (|| {
            let object_pg_id = self.object_metadata_pg(bucket, key);
            let mutation_client = self.object_mutation_metadata_primary_client(bucket, key)?;
            mutation_client
                .open_stream_upload_session_metadata_route(
                    self.operation_epoch(),
                    object_pg_id,
                    bucket,
                    key,
                    session_id,
                )?
                .load_session()
        })()
        .map_err(crate::StreamUploadFailure::from_object_pg_action)
    }

    fn load_stream_upload_session_on_route(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        session_id: &SessionId,
    ) -> Result<StreamUploadRecord, ObjectPgActionError> {
        self.object_mutation_metadata_primary_client(route.bucket, route.key)?
            .open_stream_upload_session_metadata_route(
                self.operation_epoch(),
                route.object_pg_id,
                route.bucket,
                route.key,
                session_id,
            )?
            .load_session()
    }

    #[cfg(test)]
    pub(crate) fn prepare_stream_segment_append(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        request: &PrepareStreamUploadSegmentAppendReq,
    ) -> Result<(StreamUploadTarget, StreamUploadSegmentRecord), ObjectPgActionError> {
        let object_pg_id = self.object_metadata_pg(bucket, key);
        self.drain_pending_object_metadata_commands_for_bucket(object_pg_id.pg_id(), bucket)?;
        let route = PutObjectMutationEffectRoute {
            bucket_pg_id: self.bucket_metadata_pg(bucket),
            object_pg_id,
            bucket,
            key,
            effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
        };
        let prepared = self.test_prepare_admitted_stream_append(route, request, || Ok(()))?;
        Ok((prepared.target, prepared.segment))
    }

    #[cfg(test)]
    fn test_prepare_admitted_stream_append<'a>(
        &self,
        route: PutObjectMutationEffectRoute<'a>,
        request: &PrepareStreamUploadSegmentAppendReq,
        require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<PreparedStreamSegmentAppend<'a>, ObjectPgActionError> {
        let expected = self.test_load_stream_append_state(route, &request.session_id)?;
        self.prepare_stream_segment_append_with_route_validation(
            route,
            request,
            &expected,
            require_valid_route,
        )
    }

    #[cfg(test)]
    fn test_load_stream_append_state(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        session_id: &SessionId,
    ) -> Result<crate::ExpectedStreamAppendState, ObjectPgActionError> {
        let (bucket, key) = (route.bucket, route.key);
        let session = self.load_stream_upload_session_on_route(route, session_id)?;
        let generation_route = self
            .object_generation_metadata_primary_client(bucket, key)?
            .open_object_generation_metadata_route(
                self.operation_epoch(),
                route.object_pg_id,
                bucket,
                key,
            )?;
        let generation_id = generation_route.object_generation_reservation(session_id)?;
        Ok(match &session.target {
            StreamUploadTarget::PutObject => crate::ExpectedStreamAppendState::PutObject {
                generation_id,
                session,
            },
            StreamUploadTarget::UploadPart { upload_id, .. } => {
                let upload = self
                    .object_mutation_metadata_primary_client(bucket, key)?
                    .open_multipart_upload_lookup_metadata_route(
                        self.operation_epoch(),
                        route.object_pg_id,
                        bucket,
                        key,
                    )?
                    .load_in_progress_multipart_upload(upload_id)?;
                crate::ExpectedStreamAppendState::UploadPart {
                    session,
                    upload: Box::new(upload),
                    part_generation_id: generation_id,
                }
            }
        })
    }

    #[cfg(test)]
    #[doc(hidden)]
    pub(crate) fn test_append_stream_segment_with_after_prepare(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        input: StreamSegmentAppendInput<'_>,
        after_prepare: impl FnMut(),
    ) -> Result<StreamSegmentAppendOutcome, ObjectPgActionError> {
        let route = PutObjectMutationEffectRoute {
            bucket_pg_id: self.bucket_metadata_pg(bucket),
            object_pg_id: self.object_metadata_pg(bucket, key),
            bucket,
            key,
            effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
        };
        let expected_append_state = self.test_load_stream_append_state(route, input.session_id)?;
        self.append_stream_segment_with_route_validation(
            route,
            input,
            &expected_append_state,
            StreamAppendCallbacks {
                validate_session: |_: &StreamUploadRecord| Ok(()),
                before_prepare: || {},
                require_valid_route: || Ok(()),
                after_prepare,
                maintain_lease: || Ok(()),
            },
        )
    }

    fn append_stream_segment_with_route_validation<E, Validate, BeforePrepare, RequireRoute, AfterPrepare, MaintainLease>(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        input: StreamSegmentAppendInput<'_>,
        expected_append_state: &crate::ExpectedStreamAppendState,
        mut callbacks: StreamAppendCallbacks<
            Validate,
            BeforePrepare,
            RequireRoute,
            AfterPrepare,
            MaintainLease,
        >,
    ) -> Result<StreamSegmentAppendOutcome, E>
    where
        E: From<ObjectPgActionError> + From<StoreError>,
        Validate: for<'session> FnMut(
            &'session StreamUploadRecord,
        ) -> Result<(), ObjectPgActionError>,
        BeforePrepare: FnMut(),
        RequireRoute: FnMut() -> Result<(), StoreError>,
        AfterPrepare: FnMut(),
        MaintainLease: FnMut() -> Result<(), E>,
    {
        (callbacks.require_valid_route)().map_err(ObjectPgActionError::Store)?;
        let session = self
            .load_stream_upload_session_on_route(route, input.session_id)
            .map_err(E::from)?;
        (callbacks.validate_session)(&session).map_err(E::from)?;
        let logical_size = session
            .encryption
            .segment_logical_size(input.storage_bytes.len() as u64)
            .ok_or_else(|| ObjectPgActionError::InvalidRequest {
                reason: "stream segment has invalid stored codec geometry".to_string(),
            })
            .map_err(E::from)?;
        (callbacks.before_prepare)();
        let prepared = self
            .prepare_stream_segment_append_with_route_validation(
                route,
                &PrepareStreamUploadSegmentAppendReq {
                    session_id: input.session_id.clone(),
                    segment_index: input.segment_index,
                    size: logical_size,
                    segment_crc64: checksum::crc64::checksum(input.storage_bytes),
                    payload_crc64: input.payload_crc64,
                },
                expected_append_state,
                &mut callbacks.require_valid_route,
            )
            .map_err(E::from)?;
        (callbacks.after_prepare)();
        (callbacks.maintain_lease)()?;
        enum StreamWriteError<E> {
            Storage(StoreError),
            Lease(E),
        }
        impl<E> From<StoreError> for StreamWriteError<E> {
            fn from(error: StoreError) -> Self {
                Self::Storage(error)
            }
        }
        let written_shards = match self.write_stream_segment_payload_shards_with_route_validation(
            &prepared,
            input.storage_bytes,
            &mut callbacks.require_valid_route,
            &mut || (callbacks.maintain_lease)().map_err(StreamWriteError::Lease),
        ) {
            Ok(written) => written,
            Err(StreamWriteError::Lease(error)) => return Err(error),
            Err(StreamWriteError::Storage(error)) => {
                if error.is_payload_not_found() {
                    if let Err(missing @ ObjectPgActionError::Metadata(MetadataError::StreamSessionNotFound { .. })) =
                        self.load_stream_upload_session_on_route(route, input.session_id)
                    {
                        return Err(E::from(missing));
                    }
                }
                return Err(E::from(error));
            }
        };
        if let Err(error) = (callbacks.maintain_lease)() {
            self.try_delete_stream_segment_payload_shard_keys(
                &prepared.segment,
                written_shards.iter().map(|written| written.key.clone()),
            )?;
            return Err(error);
        }
        let shard_batch = written_shards
            .iter()
            .map(|written| (&written.key, written.ack))
            .collect::<Vec<_>>();
        self.commit_stream_segment_append_with_route_validation(
            &prepared,
            input.storage_bytes.len() as u64,
            &shard_batch,
            &mut callbacks.require_valid_route,
        )
        .map_err(E::from)?;
        Ok(StreamSegmentAppendOutcome {
            target: prepared.target,
            logical_size,
        })
    }

    fn prepare_stream_segment_append_with_route_validation<'a>(
        &self,
        route: PutObjectMutationEffectRoute<'a>,
        request: &PrepareStreamUploadSegmentAppendReq,
        expected_append_state: &crate::ExpectedStreamAppendState,
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<PreparedStreamSegmentAppend<'a>, ObjectPgActionError> {
        let pg_id = route.object_pg_id.pg_id();
        let placement = PayloadPlacementInput::from_local_map(&self.local_map);
        let mut work_budget = RequestWorkBudget::new(STREAM_SEGMENT_APPEND_RETRY_BUDGET, None)
            .for_operation("prepare_stream_segment_append")
            .for_pg(pg_id);
        let mut recovery_authority = MetadataCommandRecoveryDrainAuthority::new(&mut work_budget);
        loop {
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            recovery_authority.check("stream append preparation retry budget exhausted")?;
            if let Some(command) = self.pending_metadata_command_for_bucket(pg_id, route.bucket)? {
                let outcome = match self.drain_pending_metadata_command_with_recovery_authority(
                    &mut recovery_authority,
                    pg_id,
                    &command,
                ) {
                    Ok(outcome) => outcome,
                    Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery) => {
                        recovery_authority.sleep_after_contention(
                            "stream append preparation pending recovery retry budget exhausted",
                        )?;
                        continue;
                    }
                    Err(ObjectPgActionError::MetadataCommandRecoveryTransferred) => {
                        self.wait_for_transferred_metadata_command_with_work_budget(
                            pg_id,
                            &command,
                            recovery_authority.work_budget(),
                        )?;
                        continue;
                    }
                    Err(error) => {
                        return Err(unrelated_pending_object_metadata_drain_error(error));
                    }
                };
                match outcome {
                    PendingMetadataCommandOutcome::Applied
                    | PendingMetadataCommandOutcome::Abandoned => {}
                    PendingMetadataCommandOutcome::PublishedPendingRecovery => {}
                    PendingMetadataCommandOutcome::TerminalCleanupPending { .. } => {}
                    PendingMetadataCommandOutcome::RetryPartialExactConflict => {
                        return Err(conflicting_pending_object_metadata_command(
                            "retryable partial pending stream append preparation command",
                        ));
                    }
                }
                if !outcome.retains_pending_slot() {
                    recovery_authority.sleep_after_contention(
                        "stream append preparation contention retry budget exhausted",
                    )?;
                    continue;
                }
            }
            require_valid_route().map_err(ObjectPgActionError::Store)?;
            let mutation_client =
                self.object_mutation_metadata_primary_client(route.bucket, route.key)?;
            let stream_route = mutation_client
                .open_stream_upload_session_metadata_route(
                    self.operation_epoch(),
                    route.object_pg_id,
                    route.bucket,
                    route.key,
                    &request.session_id,
                )?;
            // Start the physical-effect budget before the allocator can issue
            // the slot. A delayed prepare reply cannot extend the same grant.
            let monotonic_now = crate::clock::monotonic_time_millis();
            let wall_now = crate::clock::current_time_millis();
            let effect_fence = route.effect_fence.intersect(AdmittedRouteEffectFence::bounded(
                self.operation_epoch(),
                wall_now.saturating_add(STREAM_SEGMENT_EFFECT_MAX_AGE_MS),
                monotonic_now.saturating_add(
                    STREAM_SEGMENT_EFFECT_MAX_AGE_MS
                        - crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS,
                ),
            ))?;
            let (target, segment) = stream_route.prepare_segment_append_with_expected_append_state(
                request,
                Some(expected_append_state),
                effect_fence,
                placement,
            )?;
            return Ok(PreparedStreamSegmentAppend {
                route,
                target,
                segment,
                effect_fence,
            });
        }
    }

    #[cfg(test)]
    pub(crate) fn write_stream_segment_payload_shards(
        &self,
        segment_record: &StreamUploadSegmentRecord,
        data: &[u8],
    ) -> Result<Vec<WrittenShardAck>, StoreError> {
        let ec = EcShape {
            k: segment_record.ec_k,
            m: segment_record.ec_m,
        };
        self.write_placed_segment_payload_shards(
            self.validated_data_pg(PgId::new(segment_record.data_pg_id))?,
            ec,
            &segment_record.segment_okh,
            segment_record.segment_vid,
            data,
        )
    }

    fn write_stream_segment_payload_shards_with_route_validation<E>(
        &self,
        prepared: &PreparedStreamSegmentAppend<'_>,
        data: &[u8],
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
        maintain_lease: &mut impl FnMut() -> Result<(), E>,
    ) -> Result<Vec<WrittenShardAck>, E>
    where
        E: From<StoreError>,
    {
        let segment_record = &prepared.segment;
        if segment_record.placement_cluster_epoch != self.operation_epoch() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "write put object stream segment from another placement epoch",
            }
            .into());
        }
        let ec = EcShape {
            k: segment_record.ec_k,
            m: segment_record.ec_m,
        };
        self.write_placed_segment_payload_shards_with_route_validation(
            self.validated_data_pg(PgId::new(segment_record.data_pg_id))
                .map_err(E::from)?,
            ec,
            PlacedSegmentPayloadWrite {
                segment_okh: &segment_record.segment_okh,
                segment_vid: segment_record.segment_vid,
                data,
            },
            Some(prepared.effect_fence),
            &mut require_valid_route,
            maintain_lease,
        )
        .map_err(PayloadShardWriteError::into_source)
    }

    #[cfg(test)]
    pub(crate) fn commit_stream_segment_append(
        &self,
        bucket: &BucketName,
        key: &ObjectKey,
        session_id: &SessionId,
        segment_index: u32,
        segment_record: &StreamUploadSegmentRecord,
        shard_batch: &[(&ShardKey, WriteAck)],
    ) -> Result<(), ObjectPgActionError> {
        let request = StreamAppendCommitRequest {
            bucket,
            key,
            session_id,
            segment_index,
            segment_record,
            stored_segment_size: StreamAppendStoredSegmentSize::DeriveFromLoadedSession,
            shard_batch,
        };
        self.commit_stream_segment_append_with_work_budget(
            PutObjectMutationEffectRoute {
                bucket_pg_id: self.bucket_metadata_pg(bucket),
                object_pg_id: self.object_metadata_pg(bucket, key),
                bucket,
                key,
                effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            },
            request,
            None,
            AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            || Ok(()),
            RequestWorkBudget::new(STREAM_SEGMENT_APPEND_RETRY_BUDGET, None)
                .for_operation("commit_stream_segment_append")
                .for_pg(PgId::new(self.object_metadata_pg_id(bucket, key))),
        )
    }

    fn commit_stream_segment_append_with_route_validation(
        &self,
        prepared: &PreparedStreamSegmentAppend<'_>,
        stored_segment_size: u64,
        shard_batch: &[(&ShardKey, WriteAck)],
        require_valid_route: impl FnMut() -> Result<(), StoreError>,
    ) -> Result<(), ObjectPgActionError> {
        let PreparedStreamSegmentAppend {
            route,
            target,
            segment,
            effect_fence,
        } = prepared;
        let request = StreamAppendCommitRequest {
            bucket: route.bucket,
            key: route.key,
            session_id: &segment.session_id,
            segment_index: segment.segment_index,
            segment_record: segment,
            stored_segment_size: StreamAppendStoredSegmentSize::Exact(stored_segment_size),
            shard_batch,
        };
        self.commit_stream_segment_append_with_work_budget(
            *route,
            request,
            Some(target),
            *effect_fence,
            require_valid_route,
            RequestWorkBudget::new(STREAM_SEGMENT_APPEND_RETRY_BUDGET, None)
                .for_operation("commit_stream_segment_append")
                .for_pg(route.object_pg_id.pg_id()),
        )
    }

    #[cfg(test)]
    fn test_commit_stream_segment_append_with_max_attempts(
        &self,
        request: StreamAppendCommitRequest<'_>,
        max_attempts: usize,
    ) -> Result<(), ObjectPgActionError> {
        let pg_id = PgId::new(self.object_metadata_pg_id(request.bucket, request.key));
        self.commit_stream_segment_append_with_work_budget(
            PutObjectMutationEffectRoute {
                bucket_pg_id: self.bucket_metadata_pg(request.bucket),
                object_pg_id: self.object_metadata_pg(request.bucket, request.key),
                bucket: request.bucket,
                key: request.key,
                effect_fence: AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            },
            request,
            None,
            AdmittedRouteEffectFence::unbounded(self.operation_epoch()),
            || Ok(()),
            RequestWorkBudget::new(STREAM_SEGMENT_APPEND_RETRY_BUDGET, Some(max_attempts))
                .for_operation("commit_stream_segment_append")
                .for_pg(pg_id),
        )
    }

    fn commit_stream_segment_append_with_work_budget(
        &self,
        route: PutObjectMutationEffectRoute<'_>,
        request: StreamAppendCommitRequest<'_>,
        target: Option<&StreamUploadTarget>,
        fresh_ack_effect_fence: AdmittedRouteEffectFence,
        mut require_valid_route: impl FnMut() -> Result<(), StoreError>,
        mut work_budget: RequestWorkBudget,
    ) -> Result<(), ObjectPgActionError> {
        let publisher =
            crate::metadata_command::metadata_command_publisher!(CommitStreamSegmentAppend);
        let StreamAppendCommitRequest {
            bucket,
            key,
            session_id,
            segment_index,
            segment_record,
            stored_segment_size,
            shard_batch,
        } = request;
        if bucket != route.bucket || key != route.key {
            return Err(ObjectPgActionError::Store(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "commit put object stream segment append",
                },
            ));
        }
        let object_pg_id = route.object_pg_id;
        let pg_id = object_pg_id.pg_id();
        let ec = EcShape {
            k: segment_record.ec_k,
            m: segment_record.ec_m,
        };
        let mut payload_cleanup = StreamAppendPayloadCleanup::EagerAllowed;
        macro_rules! cleanup_stream_append_payload {
            () => {
                match payload_cleanup {
                    StreamAppendPayloadCleanup::EagerAllowed => self
                        .try_delete_stream_segment_payload_shard_keys(
                            segment_record,
                            shard_batch.iter().map(|(key, _)| (*key).clone()),
                        ),
                    StreamAppendPayloadCleanup::ReferenceCheckRequired => self
                        .try_delete_stream_append_payload_if_unreferenced(
                            pg_id,
                            segment_record,
                            shard_batch.iter().map(|(key, _)| (*key).clone()),
                        ),
                }.map_err(ObjectPgActionError::Store)?
            };
        }
        let mutation_client = match self.object_mutation_metadata_primary_client(bucket, key) {
            Ok(client) => client,
            Err(error) => {
                cleanup_stream_append_payload!();
                return Err(error.into());
            }
        };
        let stream_route = match mutation_client.open_stream_upload_session_metadata_route(
            self.operation_epoch(),
            object_pg_id,
            bucket,
            key,
            session_id,
        ) {
            Ok(route) => route,
            Err(error) => {
                cleanup_stream_append_payload!();
                return Err(error);
            }
        };
        let loaded_session = if target.is_none() {
            match stream_route.load_session() {
                Ok(session) => Some(session),
                Err(error) => {
                    cleanup_stream_append_payload!();
                    return Err(error);
                }
            }
        } else {
            None
        };
        let target = match target {
            Some(target) => target,
            None => &loaded_session
                .as_ref()
                .expect("missing target requires a loaded stream session")
                .target,
        };
        #[cfg(not(test))]
        let StreamAppendStoredSegmentSize::Exact(stored_segment_size) = stored_segment_size;
        #[cfg(test)]
        let stored_segment_size = match stored_segment_size {
            StreamAppendStoredSegmentSize::Exact(stored_segment_size) => stored_segment_size,
            StreamAppendStoredSegmentSize::DeriveFromLoadedSession => {
                let Some(stored_segment_size) = loaded_session
                    .as_ref()
                    .and_then(|session| {
                        session
                            .encryption
                            .segment_stored_size(segment_record.size)
                    })
                else {
                    cleanup_stream_append_payload!();
                    return Err(ObjectPgActionError::Store(
                        StoreError::PayloadShardSetMismatch {
                            reason: "stream segment has invalid stored codec geometry".to_string(),
                        },
                    ));
                };
                stored_segment_size
            }
        };
        let integrity_witness = match Self::build_payload_shard_integrity_witness(
            segment_record.data_pg_id,
            ec,
            &segment_record.segment_okh,
            segment_record.segment_vid,
            stored_segment_size,
            segment_record.segment_crc64,
            shard_batch,
        ) {
            Ok(witness) => witness,
            Err(error) => {
                cleanup_stream_append_payload!();
                return Err(error);
            }
        };
        let witnessed_segment_record = StreamUploadSegmentRecord {
            shard_integrity: Some(integrity_witness.durable_record()),
            ..segment_record.clone()
        };
        let segment_record = &witnessed_segment_record;
        loop {
            if let Err(error) = require_valid_route() {
                cleanup_stream_append_payload!();
                return Err(ObjectPgActionError::Store(error));
            }
            if let Err(error) = work_budget.check("stream append metadata retry budget exhausted") {
                cleanup_stream_append_payload!();
                return Err(ObjectPgActionError::Store(error));
            }
            let pending = match self.pending_metadata_command_for_bucket(pg_id, bucket) {
                Ok(pending) => pending,
                Err(error) => {
                    cleanup_stream_append_payload!();
                    return Err(ObjectPgActionError::Store(error));
                }
            };
            if let Some(command) = pending.filter(|command| command.bucket_name() == bucket) {
                // Once another command is visible, it may be an idempotent
                // reissue of this logical segment and may publish these exact
                // shard keys. Any later cleanup must first resolve whether the
                // payload is now referenced.
                payload_cleanup = StreamAppendPayloadCleanup::ReferenceCheckRequired;
                let matching_append = Self::stream_append_command_matches_request(
                    &command,
                    bucket,
                    key,
                    target,
                    segment_record,
                );
                match self.drain_pending_object_metadata_command_outcome(
                    publisher, pg_id, &command,
                ) {
                    Ok(outcome) if matching_append && outcome.is_logically_applied() => {
                        return Ok(());
                    }
                    Ok(
                        PendingMetadataCommandOutcome::Abandoned
                        | PendingMetadataCommandOutcome::TerminalCleanupPending {
                            applied: false,
                        },
                    ) if matching_append => {
                        cleanup_stream_append_payload!();
                        return Err(conflicting_pending_object_metadata_command(
                            "stream append command was abandoned by recovery",
                        ));
                    }
                    Ok(_) => {}
                    Err(
                        ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                        | ObjectPgActionError::MetadataCommandRecoveryTransferred,
                    ) if matching_append =>
                    {
                        match self.wait_for_stream_append_recovery_with_work_budget(
                            pg_id,
                            &command,
                            &mut work_budget,
                        ) {
                            Ok(StreamAppendRecoveryOutcome::Applied) => return Ok(()),
                            Ok(StreamAppendRecoveryOutcome::Abandoned) => {
                                cleanup_stream_append_payload!();
                                return Err(conflicting_pending_object_metadata_command(
                                    "stream append command was abandoned by authorized recovery",
                                ));
                            }
                            Err(error) => {
                                cleanup_stream_append_payload!();
                                return Err(error);
                            }
                        }
                    }
                    Err(ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery) => {
                        if let Err(error) = work_budget.sleep_after_contention(
                            "stream append pending recovery retry budget exhausted",
                        ) {
                            cleanup_stream_append_payload!();
                            return Err(ObjectPgActionError::Store(error));
                        }
                        continue;
                    }
                    Err(ObjectPgActionError::MetadataCommandRecoveryTransferred) => {
                        if let Err(error) = self.wait_for_transferred_metadata_command_with_work_budget(
                            pg_id,
                            &command,
                            &mut work_budget,
                        ) {
                            cleanup_stream_append_payload!();
                            return Err(error);
                        }
                        continue;
                    }
                    Err(error) => {
                        cleanup_stream_append_payload!();
                        return Err(error);
                    }
                }
                if let Err(error) = work_budget
                    .sleep_after_contention("stream append pending drain retry budget exhausted")
                {
                    cleanup_stream_append_payload!();
                    return Err(ObjectPgActionError::Store(error));
                }
                continue;
            }
            let existing_stream_segment = match stream_route.load_segments() {
                Ok(segments) => segments
                    .into_iter()
                    .find(|segment| segment.segment_index == segment_index),
                Err(error) => {
                    cleanup_stream_append_payload!();
                    return Err(error);
                }
            };
            match existing_stream_segment {
                Some(existing) if existing == *segment_record => return Ok(()),
                Some(_) => {
                    cleanup_stream_append_payload!();
                    return Err(ObjectPgActionError::InvalidRequest {
                        reason: format!("duplicate segment_index {segment_index}"),
                    });
                }
                None => {}
            }

            self.maybe_run_before_stream_append_command_id_hook();
            if let Err(error) = require_valid_route() {
                cleanup_stream_append_payload!();
                return Err(ObjectPgActionError::Store(error));
            }
            if let Err(error) =
                self.register_fresh_payload_shard_acks(&integrity_witness, fresh_ack_effect_fence)
            {
                cleanup_stream_append_payload!();
                return Err(error);
            }
            if let Err(error) = self.validate_registered_payload_shard_acks(
                segment_record.data_pg_id,
                ec,
                &segment_record.segment_okh,
                segment_record.segment_vid,
                shard_batch,
            ) {
                cleanup_stream_append_payload!();
                return Err(error);
            }

            // From this point another caller can consume the selected log
            // index, publish this exact logical segment, and clear its pending
            // slot before our install result is visible. No install outcome
            // can prove that these shard keys remain exclusively ours.
            payload_cleanup = StreamAppendPayloadCleanup::ReferenceCheckRequired;
            self.maybe_run_before_metadata_command_pending_install_hook();
            if let Err(error) = require_valid_route() {
                cleanup_stream_append_payload!();
                return Err(ObjectPgActionError::Store(error));
            }
            let command = match self.install_apply_validated_built_metadata_command(
                publisher,
                pg_id,
                bucket,
                Some(route.effect_fence),
                || {
                    let command = stream_route.build_append_command(
                        target,
                        segment_record,
                        route.effect_fence,
                        PayloadPlacementInput::from_local_map(&self.local_map),
                    )?;
                    self.maybe_run_after_stream_append_command_id_allocated_hook(command.id());
                    Ok(command)
                },
            ) {
                Ok(ApplyValidatedFreshInstallOutcome::Installed(command)) => *command,
                Ok(ApplyValidatedFreshInstallOutcome::ContenderDrained { command, outcome }) => {
                    if Self::stream_append_command_matches_request(
                        &command,
                        bucket,
                        key,
                        target,
                        segment_record,
                    ) {
                        if outcome.is_logically_applied() {
                            return Ok(());
                        }
                        if matches!(
                            outcome,
                            PendingMetadataCommandOutcome::Abandoned
                                | PendingMetadataCommandOutcome::TerminalCleanupPending {
                                    applied: false
                                }
                        ) {
                            cleanup_stream_append_payload!();
                            return Err(conflicting_pending_object_metadata_command(
                                "stream append install contender was abandoned by recovery",
                            ));
                        }
                    }
                    if let Err(error) = work_budget
                        .sleep_after_contention("stream append pending retry budget exhausted")
                    {
                        cleanup_stream_append_payload!();
                        return Err(ObjectPgActionError::Store(error));
                    }
                    continue;
                }
                Ok(ApplyValidatedFreshInstallOutcome::ContenderAwaitingRecovery {
                    command,
                    error,
                }) => {
                    if Self::stream_append_command_matches_request(
                        &command,
                        bucket,
                        key,
                        target,
                        segment_record,
                    ) {
                        match self.wait_for_stream_append_recovery_with_work_budget(
                            pg_id,
                            &command,
                            &mut work_budget,
                        ) {
                            Ok(StreamAppendRecoveryOutcome::Applied) => return Ok(()),
                            Ok(StreamAppendRecoveryOutcome::Abandoned) => {
                                cleanup_stream_append_payload!();
                                return Err(conflicting_pending_object_metadata_command(
                                    "stream append install contender was abandoned by authorized recovery",
                                ));
                            }
                            Err(error) => {
                                cleanup_stream_append_payload!();
                                return Err(error);
                            }
                        }
                    }
                    if matches!(
                        error,
                        ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                    ) {
                        if let Err(error) = work_budget.sleep_after_contention(
                            "stream append install pending recovery retry budget exhausted",
                        ) {
                            cleanup_stream_append_payload!();
                            return Err(ObjectPgActionError::Store(error));
                        }
                        continue;
                    }
                    if matches!(
                        error,
                        ObjectPgActionError::MetadataCommandRecoveryTransferred
                    ) {
                        if let Err(error) = self.wait_for_transferred_metadata_command_with_work_budget(
                            pg_id,
                            &command,
                            &mut work_budget,
                        ) {
                            cleanup_stream_append_payload!();
                            return Err(error);
                        }
                        continue;
                    }
                    cleanup_stream_append_payload!();
                    return Err(error);
                }
                Ok(ApplyValidatedFreshInstallOutcome::LogConflictHandled) => {
                    if let Err(error) = work_budget
                        .sleep_after_contention("stream append log conflict retry budget exhausted")
                    {
                        cleanup_stream_append_payload!();
                        return Err(ObjectPgActionError::Store(error));
                    }
                    continue;
                }
                Err(error) => {
                    cleanup_stream_append_payload!();
                    return Err(error);
                }
            };
            match self.apply_new_stream_append_command(
                pg_id,
                bucket,
                &command,
                &mut work_budget,
            ) {
                Ok(()) => return Ok(()),
                Err(
                    ObjectPgActionError::MetadataCommandAwaitingAuthorizedRecovery
                    | ObjectPgActionError::MetadataCommandRecoveryTransferred,
                ) => {
                    match self.wait_for_stream_append_recovery_with_work_budget(
                        pg_id,
                        &command,
                        &mut work_budget,
                    ) {
                        Ok(StreamAppendRecoveryOutcome::Applied) => return Ok(()),
                        Ok(StreamAppendRecoveryOutcome::Abandoned) => {
                            cleanup_stream_append_payload!();
                            return Err(conflicting_pending_object_metadata_command(
                                "stream append command was abandoned by authorized recovery",
                            ));
                        }
                        Err(error) => {
                            cleanup_stream_append_payload!();
                            return Err(error);
                        }
                    }
                }
                Err(error) => {
                    cleanup_stream_append_payload!();
                    return Err(error);
                }
            }
        }
    }

    fn register_fresh_payload_shard_acks(
        &self,
        witness: &SegmentShardIntegrityWitness,
        effect_fence: AdmittedRouteEffectFence,
    ) -> Result<(), ObjectPgActionError> {
        let data_pg_id = self.validated_data_pg(PgId::new(witness.data_pg_id()))?;
        let shard_batch = witness.registration_batch();
        self.metadata_pg_primary_shard_ack_route(data_pg_id)?
            .register_shard_acks_with_effect_fence(&shard_batch, effect_fence)?;
        Ok(())
    }

    fn register_matching_direct_put_payload_shard_acks(
        &self,
        command: &MetadataCommandEnvelope,
        witness: &SegmentShardIntegrityWitness,
    ) -> Result<(), ObjectPgActionError> {
        // The caller reached an exact matching pending command, not a fresh
        // build. Bind restored acknowledgements to its accepted payload rather
        // than allowing an optional request fence to select convergence.
        let batch = witness.registration_batch();
        let matches = match command.payload() {
            MetadataCommandPayload::CommitDirectPutObject(commit) => {
                match commit.segments.as_slice() {
                    [segment] => {
                        segment.data_pg_id == witness.data_pg_id()
                            && segment.shard_integrity.as_ref() == Some(&witness.durable_record())
                            && batch.iter().enumerate().all(|(index, (key, _))| {
                                **key == ShardKey::new(
                                    &segment.segment_okh,
                                    segment.segment_vid.get(),
                                    index as u8,
                                )
                            })
                    }
                    _ => false,
                }
            }
            _ => false,
        };
        if !matches {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "restore acknowledgements for matching direct PUT command",
            }
            .into());
        }
        self.register_maintenance_payload_shard_acks(witness.data_pg_id(), &batch)
    }

    fn register_maintenance_payload_shard_acks(
        &self,
        data_pg_id: u32,
        shard_batch: &[(&ShardKey, WriteAck)],
    ) -> Result<(), ObjectPgActionError> {
        let data_pg_id = self.validated_data_pg(PgId::new(data_pg_id))?;
        self.metadata_pg_primary_shard_ack_route(data_pg_id)?
            .register_shard_acks(shard_batch)?;
        Ok(())
    }

    #[cfg(test)]
    fn register_payload_shard_acks(
        &self,
        data_pg_id: u32,
        shard_batch: &[(&ShardKey, WriteAck)],
    ) -> Result<(), ObjectPgActionError> {
        self.register_maintenance_payload_shard_acks(data_pg_id, shard_batch)
    }

    #[cfg(test)]
    pub(crate) fn test_register_payload_shard_acks(
        &self,
        data_pg_id: u32,
        written_shards: &[WrittenShardAck],
    ) -> Result<(), ObjectPgActionError> {
        let shard_batch: Vec<_> = written_shards
            .iter()
            .map(|written| (&written.key, written.ack))
            .collect();
        self.register_maintenance_payload_shard_acks(data_pg_id, &shard_batch)
    }

    fn build_payload_shard_integrity_witness(
        data_pg_id: u32,
        ec: EcShape,
        segment_okh: &[u8; 16],
        segment_vid: GenerationId,
        stored_segment_size: u64,
        segment_crc64: u64,
        shard_batch: &[(&ShardKey, WriteAck)],
    ) -> Result<SegmentShardIntegrityWitness, ObjectPgActionError> {
        SegmentShardIntegrityWitness::from_ordered_shard_acks(
            data_pg_id,
            ec,
            segment_okh,
            segment_vid,
            stored_segment_size,
            segment_crc64,
            shard_batch,
        )
        .map_err(|error| {
            ObjectPgActionError::Store(StoreError::PayloadShardSetMismatch {
                reason: error.to_string(),
            })
        })
    }

    fn validate_registered_payload_shard_acks(
        &self,
        data_pg_id: u32,
        ec: EcShape,
        segment_okh: &[u8; 16],
        segment_vid: GenerationId,
        shard_batch: &[(&ShardKey, WriteAck)],
    ) -> Result<(), ObjectPgActionError> {
        let data_pg = self.validated_data_pg(PgId::new(data_pg_id))?;
        let shard_ack_route = self.metadata_pg_primary_shard_ack_route(data_pg)?;
        for (key, ack) in shard_batch {
            shard_ack_route.validate_shard_ack(key, *ack)?;
        }

        let reader = self
            .current_placed_segment_shard_reader(
                data_pg_id,
                ec,
                segment_okh,
                segment_vid,
            )
            .map_err(ObjectPgActionError::Store)?;
        for (key, ack) in shard_batch {
            reader
                .read(usize::from(key.shard_index().get()), *ack)
                .map_err(|error| ObjectPgActionError::Store(shard_io_error_to_store(error)))?;
        }
        Ok(())
    }

}
