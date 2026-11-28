// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Acquire creation responsibility before object-PG serialization. Only the
//! node-runtime introduction owner may change its acceptance/release decision.
use super::*;
use crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND;

pub(crate) struct StreamIntroductionScope<'admission> {
    admission: &'admission StorageClusterRouteAdmission,
    request: CreateStreamUploadReq,
    proof: BucketWriteReservationProof,
    custody: crate::node_runtime::StreamIntroductionRequestCustody,
    release_attempted: bool,
    contender_work: RequestWorkBudget,
    contender_cutoff: crate::storage_rpc::StorageRpcOperationDeadline,
    requires_winner_reinspection: bool,
}

type Subject<'a> = (
    &'a CreateStreamUploadReq,
    &'a BucketWriteReservationProof,
    &'a crate::node_runtime::StreamIntroductionRequestCustody,
);

impl ActivePutObjectRoute<'_> {
    pub(crate) fn with_stream_introduction_scope<T, E>(
        &self,
        request: &CreateStreamUploadReq,
        action: impl FnOnce(&mut StreamIntroductionScope<'_>) -> Result<T, E>,
    ) -> Result<Result<T, E>, BucketSnapshotLoadError> {
        if request.bucket != self.bucket
            || request.key != self.key
            || request.target != StreamUploadTarget::PutObject
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "PUT stream creation scope target",
            }
            .into());
        }
        with_scope(self.admission, request, action)
    }
}

impl ActiveMultipartObjectRoute<'_> {
    pub(crate) fn with_stream_introduction_scope<T, E>(
        &self,
        request: &CreateStreamUploadReq,
        action: impl FnOnce(&mut StreamIntroductionScope<'_>) -> Result<T, E>,
    ) -> Result<Result<T, E>, BucketSnapshotLoadError> {
        if request.bucket != self.bucket
            || request.key != self.key
            || !matches!(request.target, StreamUploadTarget::UploadPart { .. })
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "UploadPart stream creation scope target",
            }
            .into());
        }
        with_scope(self.admission, request, action)
    }
}

fn with_scope<T, E>(
    admission: &StorageClusterRouteAdmission,
    request: &CreateStreamUploadReq,
    action: impl FnOnce(&mut StreamIntroductionScope<'_>) -> Result<T, E>,
) -> Result<Result<T, E>, BucketSnapshotLoadError> {
    admission.require_valid_now_raw()?;
    let contender_work = RequestWorkBudget::new(PUT_OBJECT_STREAM_CREATE_RETRY_BUDGET, None)
        .for_operation("stream_introduction_contender");
    let contender_cutoff =
        crate::storage_rpc::StorageRpcOperationDeadline::from_instant(contender_work.deadline());
    let operation = match request.target {
        StreamUploadTarget::PutObject => PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
        StreamUploadTarget::UploadPart { .. } => {
            UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND
        }
    };
    let reservation = admission
        .cluster
        .acquire_durable_bucket_write_reservation_with_effect_fence(
            &request.bucket,
            operation,
            Some(request.key.as_str()),
            Some(admission.effect_fence()),
        )?;
    let mut scope = StreamIntroductionScope {
        admission,
        request: request.clone(),
        proof: BucketWriteReservationProof::from(&reservation.record),
        custody: Default::default(),
        release_attempted: false,
        contender_work,
        contender_cutoff,
        requires_winner_reinspection: false,
    };
    let result = (|| {
        admission.require_valid_now_raw()?;
        Ok(action(&mut scope))
    })();
    // Report cleanup failure before the callback error; never retry it silently
    // from Drop. Uncertain/accepted commands retain their exact proof instead.
    scope.release()?;
    result
}

impl StreamIntroductionScope<'_> {
    pub(crate) fn require_contender_capture(&self) -> Result<(), StoreError> {
        if self.requires_winner_reinspection {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction must reinspect winner before another contender",
            });
        }
        Ok(())
    }

    pub(crate) fn begin_contender_attempt(&mut self) -> Result<(), StoreError> {
        self.admission.require_valid_now_raw()?;
        if crate::clock::current_time_millis() >= self.contender_cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream introduction original work cutoff",
            });
        }
        self.contender_work
            .check("stream introduction contender attempt")
    }

    pub(crate) fn contender_bounds(
        &self,
    ) -> (Instant, crate::storage_rpc::StorageRpcOperationDeadline) {
        (self.contender_work.deadline(), self.contender_cutoff)
    }

    pub(crate) fn require_winner_reinspection(&mut self) {
        self.requires_winner_reinspection = true;
    }

    #[cfg(test)]
    pub(crate) fn test_contender_attempts(&self) -> usize {
        self.contender_work.attempts
    }
    #[cfg(test)]
    pub(crate) fn test_limit_contender_attempts(&mut self, limit: usize) {
        self.contender_work.max_attempts = Some(limit);
    }

    pub(crate) fn introduction_subject_remote(
        &mut self,
        route: &CompleteFanoutRoute<'_>,
    ) -> Result<Subject<'_>, StoreError> {
        self.admission.require_valid_now_raw()?;
        if self.release_attempted || self.custody.engaged() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream creation request already owns an introduction",
            });
        }
        let cluster = &self.admission.cluster;
        let epoch = cluster.operation_epoch();
        let pg = cluster
            .object_metadata_pg(&self.request.bucket, &self.request.key)
            .pg_id();
        let primary = cluster
            .local_map
            .metadata_pg_primary_node(epoch, pg)?
            .node_id();
        route.require_current_admission(self.admission, pg, epoch, primary)?;
        Ok((&self.request, &self.proof, &self.custody))
    }

    pub(crate) fn introduction_subject(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<Subject<'_>, StoreError> {
        self.admission.require_valid_now_raw()?;
        if self.release_attempted || self.custody.engaged() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream creation request already owns an introduction",
            });
        }
        let cluster = &self.admission.cluster;
        let epoch = cluster.operation_epoch();
        let pg = cluster
            .object_metadata_pg(&self.request.bucket, &self.request.key)
            .pg_id();
        let primary = cluster
            .local_map
            .metadata_pg_primary_node(epoch, pg)?
            .node_id();
        // Same immutable admission also binds the reservation's effect fence.
        section.require_current_admission(self.admission, pg, epoch, primary)?;
        Ok((&self.request, &self.proof, &self.custody))
    }

    fn release(&mut self) -> Result<(), BucketSnapshotLoadError> {
        self.release_attempted = true;
        if !self.custody.may_release() {
            return Ok(());
        }
        self.admission
            .cluster
            .release_bucket_write_reservation_proof_until(
                &self.proof,
                Instant::now() + BUCKET_WRITE_DRAIN_RETRY_BUDGET,
            )
    }
}

impl Drop for StreamIntroductionScope<'_> {
    fn drop(&mut self) {
        if self.release_attempted {
            return;
        }
        if let Err(error) = self.release() {
            let failure = crate::BucketSnapshotLoadFailure::from(error);
            let _ = observability::event(
                TRACE_TARGET,
                "stream_creation_scope_unwind_release_failed",
                Some(format_args!("cause={}", failure.diagnostic_cause_label())),
            );
        }
    }
}
