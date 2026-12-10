// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Own the finalization reservation before entering object-PG serialization.
//! Installation history is owned by the node-runtime terminal holder. This
//! scope releases only authoritatively unaccepted finalization reservations.
use super::*;
use crate::metadata_command::UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND;

pub(crate) struct StreamPartFinalizationScope<'route, 'admission> {
    route: &'route ActiveMultipartObjectRoute<'admission>,
    upload: UploadId,
    session: SessionId,
    part: u32,
    fence: AdmittedRouteEffectFence,
    proof: BucketWriteReservationProof,
    release_attempted: bool,
    custody: crate::node_runtime::StreamPartRequestCustody,
}

pub(crate) enum StreamPartScopeExit<T> {
    Finished(T),
    ReleaseUnconfirmed(T, Box<UnconfirmedStreamPartRelease>),
}

/// The outer error always precedes the object-PG action. It does not always
/// precede an effect on the bucket PG.
pub(crate) enum StreamPartScopeEntryFailure {
    NotAttempted(BucketSnapshotLoadError),
    Acquire(
        BucketSnapshotLoadError,
        Box<BucketReservationAcquireAttempt>,
    ),
    AfterAcquire(
        BucketSnapshotLoadError,
        Box<BucketReservationAcquireAttempt>,
    ),
}

pub(crate) enum StreamPartAcquisitionOutcome {
    NotAcquired(BucketSnapshotLoadError),
    Unconfirmed {
        attempt: Box<BucketReservationAcquireAttempt>,
        error: BucketSnapshotLoadError,
    },
}

impl StreamPartScopeEntryFailure {
    fn into_error(self) -> BucketSnapshotLoadError {
        match self {
            Self::NotAttempted(error) | Self::Acquire(error, _) | Self::AfterAcquire(error, _) => {
                error
            }
        }
    }

    pub(crate) fn into_acquisition_outcome(self) -> StreamPartAcquisitionOutcome {
        use StreamPartAcquisitionOutcome as Outcome;
        match self {
            Self::NotAttempted(error) => Outcome::NotAcquired(error),
            // These are explicit acquire outcomes, not inferred from wire
            // error codes. A transport or decode error could hide a commit.
            Self::Acquire(
                error @ BucketSnapshotLoadError::Metadata(
                    MetadataError::BucketWriteDraining | MetadataError::BucketNotFound { .. },
                ),
                _,
            ) => Outcome::NotAcquired(error),
            Self::Acquire(error, attempt) | Self::AfterAcquire(error, attempt) => {
                Outcome::Unconfirmed { attempt, error }
            }
        }
    }
}

/// The only effect is retrying the exact, authoritatively unaccepted proof
/// release. A transport error does not establish whether the row is present.
#[must_use = "an unconfirmed release can only reconcile the original proof"]
pub(crate) struct UnconfirmedStreamPartRelease {
    cluster: Arc<StorageCluster>,
    proof: BucketWriteReservationProof,
    error: BucketSnapshotLoadError,
}

impl UnconfirmedStreamPartRelease {
    pub(crate) fn into_error(self: Box<Self>) -> BucketSnapshotLoadError {
        self.error
    }

    pub(crate) fn error(&self) -> &BucketSnapshotLoadError {
        &self.error
    }

    pub(crate) fn reconcile(mut self: Box<Self>) -> Result<(), Box<Self>> {
        match self.cluster.release_bucket_write_reservation_proof_until(
            &self.proof,
            Instant::now() + BUCKET_WRITE_DRAIN_RETRY_BUDGET,
        ) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.error = error;
                Err(self)
            }
        }
    }
}

/// Exclusive borrow, not an independently releasable reservation. A prepared
/// command cannot outlive the callback's reservation owner.
pub(crate) struct StreamPartFinalizationBinding<'scope> {
    proof: &'scope mut BucketWriteReservationProof,
    fence: AdmittedRouteEffectFence,
    custody: &'scope crate::node_runtime::StreamPartRequestCustody,
    admission: &'scope StorageClusterRouteAdmission,
    upload: &'scope UploadId,
    session: &'scope SessionId,
    part: u32,
}

impl StreamPartFinalizationBinding<'_> {
    pub(crate) fn proof(&self) -> &BucketWriteReservationProof {
        self.proof
    }
    pub(crate) fn require_valid(&self) -> Result<(), StoreError> {
        self.fence.require_valid_for(self.proof.cluster_epoch)
    }
    pub(crate) fn require_remote_subject(
        &self,
        route: &CompleteFanoutRoute<'_>,
        session: &StreamUploadRecord,
    ) -> Result<(), StoreError> {
        if self.proof.bucket != session.bucket
            || self.proof.target_context.as_deref() != Some(session.key.as_str())
            || self.proof.bucket_incarnation_generation != session.bucket_incarnation_generation
            || self.session != &session.session_id
            || !matches!(&session.target, StreamUploadTarget::UploadPart { upload_id, part_number }
                if upload_id == self.upload && *part_number == self.part)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "UploadPart finalization reservation target",
            });
        }
        let epoch = self.proof.cluster_epoch;
        let pg = self
            .admission
            .cluster
            .object_metadata_pg(&session.bucket, &session.key)
            .pg_id();
        let primary = self
            .admission
            .cluster
            .local_map
            .metadata_pg_primary_node(epoch, pg)?
            .node_id();
        route.require_current_admission(self.admission, pg, epoch, primary)
    }
    pub(crate) fn custody(&self) -> &crate::node_runtime::StreamPartRequestCustody {
        self.custody
    }
    pub(crate) fn fence(&self) -> AdmittedRouteEffectFence {
        self.fence
    }
}

impl ActiveMultipartObjectRoute<'_> {
    pub(crate) fn with_stream_part_finalization_scope<T, E>(
        &self,
        input: &crate::StreamPartFinalizeInput<'_>,
        action: impl FnOnce(&mut StreamPartFinalizationScope<'_, '_>) -> Result<T, E>,
    ) -> Result<Result<T, E>, BucketSnapshotLoadError> {
        match self
            .with_stream_part_finalization_scope_under(
                input,
                self.effect_route().effect_fence,
                action,
            )
            .map_err(StreamPartScopeEntryFailure::into_error)?
        {
            StreamPartScopeExit::Finished(result) => Ok(result),
            StreamPartScopeExit::ReleaseUnconfirmed(_, release) => Err(release.into_error()),
        }
    }

    pub(crate) fn with_stream_part_finalization_scope_under<T>(
        &self,
        input: &crate::StreamPartFinalizeInput<'_>,
        cutoff: AdmittedRouteEffectFence,
        action: impl FnOnce(&mut StreamPartFinalizationScope<'_, '_>) -> T,
    ) -> Result<StreamPartScopeExit<T>, StreamPartScopeEntryFailure> {
        let not_attempted =
            |error: StoreError| StreamPartScopeEntryFailure::NotAttempted(error.into());
        self.admission
            .require_valid_now_raw()
            .map_err(not_attempted)?;
        let fence = self
            .effect_route()
            .effect_fence
            .intersect(cutoff)
            .map_err(not_attempted)?;
        fence
            .require_valid_for(self.admission.cluster.operation_epoch())
            .map_err(not_attempted)?;
        let reservation = self
            .admission
            .cluster
            .acquire_bucket_write_reservation_observed(
                &self.bucket,
                UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
                Some(self.key.as_str()),
                Some(fence),
            )
            .map_err(
                |BucketReservationAcquireFailure { error, attempt }| match attempt {
                    Some(attempt) => StreamPartScopeEntryFailure::Acquire(error, attempt),
                    None => StreamPartScopeEntryFailure::NotAttempted(error),
                },
            )?;
        let mut scope = StreamPartFinalizationScope {
            route: self,
            upload: input.upload_id.clone(),
            session: input.session_id.clone(),
            part: input.part_number,
            fence,
            proof: BucketWriteReservationProof::from(&reservation.record),
            release_attempted: false,
            custody: Default::default(),
        };
        let result = scope
            .require_valid()
            .map(|()| action(&mut scope))
            .map_err(BucketSnapshotLoadError::from);
        let after_acquire = |error| {
            StreamPartScopeEntryFailure::AfterAcquire(
                error,
                Box::new(reservation.acquisition_attempt()),
            )
        };
        match (scope.release(), result) {
            (Ok(()), result) => result
                .map(StreamPartScopeExit::Finished)
                .map_err(after_acquire),
            (Err(error), Err(_)) => Err(after_acquire(error)),
            (Err(error), Ok(result)) => Ok(StreamPartScopeExit::ReleaseUnconfirmed(
                result,
                Box::new(UnconfirmedStreamPartRelease {
                    cluster: Arc::clone(&self.admission.cluster),
                    proof: scope.proof.clone(),
                    error,
                }),
            )),
        }
    }
}

impl StreamPartFinalizationScope<'_, '_> {
    pub(crate) fn bind_remote(
        &mut self,
        route: &CompleteFanoutRoute<'_>,
        input: &crate::StreamPartFinalizeInput<'_>,
    ) -> Result<StreamPartFinalizationBinding<'_>, StoreError> {
        self.require_target(input)?;
        let admission = self.route.admission;
        let epoch = admission.cluster.operation_epoch();
        let pg = self.route.pg_id.pg_id();
        let primary = admission
            .cluster
            .local_map
            .metadata_pg_primary_node(epoch, pg)?
            .node_id();
        route.require_current_admission(admission, pg, epoch, primary)?;
        Ok(StreamPartFinalizationBinding {
            proof: &mut self.proof,
            fence: self.fence,
            custody: &self.custody,
            admission,
            upload: &self.upload,
            session: &self.session,
            part: self.part,
        })
    }

    fn require_valid(&self) -> Result<(), StoreError> {
        self.route.admission.require_valid_now_raw()?;
        self.fence
            .require_valid_for(self.route.admission.cluster.operation_epoch())
    }

    pub(crate) fn bind(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        input: &crate::StreamPartFinalizeInput<'_>,
    ) -> Result<StreamPartFinalizationBinding<'_>, StoreError> {
        self.require_target(input)?;
        let admission = self.route.admission;
        let epoch = admission.cluster.operation_epoch();
        let pg = self.route.pg_id.pg_id();
        let primary = admission
            .cluster
            .local_map
            .metadata_pg_primary_node(epoch, pg)?
            .node_id();
        section.require_current_admission(admission, pg, epoch, primary)?;
        Ok(StreamPartFinalizationBinding {
            proof: &mut self.proof,
            fence: self.fence,
            custody: &self.custody,
            admission,
            upload: &self.upload,
            session: &self.session,
            part: self.part,
        })
    }

    fn require_target(&self, input: &crate::StreamPartFinalizeInput<'_>) -> Result<(), StoreError> {
        self.require_valid()?;
        if self.release_attempted
            || !self.custody.may_release()
            || self.upload != *input.upload_id
            || self.session != *input.session_id
            || self.part != input.part_number
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "UploadPart finalization reservation target",
            });
        }
        Ok(())
    }

    fn release(&mut self) -> Result<(), BucketSnapshotLoadError> {
        self.release_attempted = true;
        if !self.custody.may_release() {
            return Ok(());
        }
        self.route
            .admission
            .cluster
            .release_bucket_write_reservation_proof_until(
                &self.proof,
                Instant::now() + BUCKET_WRITE_DRAIN_RETRY_BUDGET,
            )
    }
}

impl Drop for StreamPartFinalizationScope<'_, '_> {
    fn drop(&mut self) {
        if self.release_attempted {
            return;
        }
        if let Err(error) = self.release() {
            let failure = crate::BucketSnapshotLoadFailure::from(error);
            let _ = observability::event(
                TRACE_TARGET,
                "stream_part_scope_unwind_release_failed",
                Some(format_args!("cause={}", failure.diagnostic_cause_label())),
            );
        }
    }
}
