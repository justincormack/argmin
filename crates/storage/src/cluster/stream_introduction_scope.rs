// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Acquire creation responsibility before object-PG serialization. Only the
//! node-runtime introduction owner may change its acceptance/release decision.
use super::*;
use crate::metadata_command::UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND;

pub(crate) struct StreamIntroductionScope<'admission> {
    admission: &'admission StorageClusterRouteAdmission,
    request: CreateStreamUploadReq,
    authorized_upload: Option<MultipartUploadRecord>,
    proof: BucketWriteReservationProof,
    custody: crate::node_runtime::StreamIntroductionRequestCustody,
    release_attempted: bool,
    contender_work: RequestWorkBudget,
    contender_cutoff: crate::storage_rpc::StorageRpcOperationDeadline,
    requires_winner_reinspection: bool,
}

#[must_use = "scope exit may still own the exact waiting reservation"]
pub(crate) enum StreamIntroductionScopeExit<T> {
    Finished(T),
    ReleaseUnconfirmed {
        output: Result<T, BucketSnapshotLoadError>,
        release: Box<UnconfirmedStreamIntroductionRelease>,
    },
}

impl<T> StreamIntroductionScopeExit<T> {
    pub(crate) fn into_finished(self) -> Result<T, Self> {
        match self {
            Self::Finished(output) => Ok(output),
            other => Err(other),
        }
    }

    // Legacy-shaped test/PUT scopes cannot detach a stopped contender.
    fn into_legacy_result(self) -> Result<T, BucketSnapshotLoadError> {
        match self {
            Self::Finished(output) => Ok(output),
            Self::ReleaseUnconfirmed { release, .. } => Err(release.error),
        }
    }
}

/// A release error is not proof the row still exists. Only the exact,
/// never-transferred reservation can be reconciled on its retained route.
#[must_use = "reconcile the exact waiting reservation"]
pub(crate) struct UnconfirmedStreamIntroductionRelease {
    cluster: Arc<StorageCluster>,
    proof: BucketWriteReservationProof,
    error: BucketSnapshotLoadError,
}

impl UnconfirmedStreamIntroductionRelease {
    pub(crate) fn error(&self) -> &BucketSnapshotLoadError {
        &self.error
    }

    pub(crate) fn matches_reservation(&self, record: &crate::BucketWriteReservationRecord) -> bool {
        self.proof.matches_record(record)
    }

    pub(crate) fn reconcile(mut self: Box<Self>) -> Result<(), Box<Self>> {
        match release_waiting_proof(&self.cluster, &self.proof) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.error = error;
                Err(self)
            }
        }
    }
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
        with_scope(self.admission, request.clone(), None, false, action)?.into_legacy_result()
    }
}

impl ActiveMultipartObjectRoute<'_> {
    /// Candidate ingress consumes the coordinator's exact UploadPart authorization.
    /// The session and its encryption are derived here, never supplied separately.
    pub(crate) fn with_authorized_upload_part_introduction_scope<T, E>(
        &self,
        authorized: crate::AuthorizedMultipartUploadPart,
        session: &SessionId,
        action: impl FnOnce(&mut StreamIntroductionScope<'_>) -> Result<T, E>,
    ) -> Result<StreamIntroductionScopeExit<Result<T, E>>, BucketSnapshotLoadError> {
        let upload = authorized.record();
        if upload.bucket != self.bucket || upload.key != self.key {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "authorized UploadPart introduction route",
            }
            .into());
        }
        let request = CreateStreamUploadReq {
            session_id: session.clone(),
            bucket: self.bucket.clone(),
            key: self.key.clone(),
            target: StreamUploadTarget::UploadPart {
                upload_id: upload.upload_id.clone(),
                part_number: authorized.part_number(),
            },
            encryption: upload.encryption.clone(),
        };
        with_scope(self.admission, request, Some(upload.clone()), true, action)
    }

    #[cfg(test)]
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
        with_scope(self.admission, request.clone(), None, false, action)?.into_legacy_result()
    }
}

#[cfg(test)]
impl StorageClusterRouteAdmission {
    pub(crate) fn test_with_stream_introduction_recovery_scope<T, E>(
        &self,
        request: &CreateStreamUploadReq,
        action: impl FnOnce(&mut StreamIntroductionScope<'_>) -> Result<T, E>,
    ) -> Result<StreamIntroductionScopeExit<Result<T, E>>, BucketSnapshotLoadError> {
        with_scope(self, request.clone(), None, true, action)
    }
}

fn with_scope<T, E>(
    admission: &StorageClusterRouteAdmission,
    request: CreateStreamUploadReq,
    authorized_upload: Option<MultipartUploadRecord>,
    preserves_release_failure: bool,
    action: impl FnOnce(&mut StreamIntroductionScope<'_>) -> Result<T, E>,
) -> Result<StreamIntroductionScopeExit<Result<T, E>>, BucketSnapshotLoadError> {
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
        request,
        authorized_upload,
        proof: BucketWriteReservationProof::from(&reservation.record),
        custody: crate::node_runtime::StreamIntroductionRequestCustody::new(
            preserves_release_failure,
        ),
        release_attempted: false,
        contender_work,
        contender_cutoff,
        requires_winner_reinspection: false,
    };
    let result = (|| {
        admission.require_valid_now_raw()?;
        Ok(action(&mut scope))
    })();
    // Preserve the output alongside an unconfirmed cleanup. Never retry from
    // Drop. Uncertain/accepted commands retain their proof in command custody.
    match scope.release() {
        Ok(()) => result.map(StreamIntroductionScopeExit::Finished),
        Err(error) => Ok(StreamIntroductionScopeExit::ReleaseUnconfirmed {
            output: result,
            release: Box::new(UnconfirmedStreamIntroductionRelease {
                cluster: Arc::clone(&admission.cluster),
                proof: scope.proof.clone(),
                error,
            }),
        }),
    }
}

impl StreamIntroductionScope<'_> {
    pub(crate) fn can_detach_stopped_contender(&self) -> bool {
        !self.release_attempted && self.custody.can_detach_unaccepted()
    }

    pub(crate) fn authorized_upload(&self) -> Option<&MultipartUploadRecord> {
        self.authorized_upload.as_ref()
    }

    pub(crate) fn require_authorized_upload(
        expected: Option<&MultipartUploadRecord>,
        actual: Option<&MultipartUploadRecord>,
    ) -> Result<(), StoreError> {
        if expected.is_some() && expected != actual {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction exact authorized UploadPart record",
            });
        }
        Ok(())
    }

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
        &self,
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
        &self,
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
        release_waiting_proof(&self.admission.cluster, &self.proof)
    }
}

fn release_waiting_proof(
    cluster: &StorageCluster,
    proof: &BucketWriteReservationProof,
) -> Result<(), BucketSnapshotLoadError> {
    cluster.release_bucket_write_reservation_proof_until(
        proof,
        Instant::now() + BUCKET_WRITE_DRAIN_RETRY_BUDGET,
    )
}

impl<'admission> StreamIntroductionScope<'admission> {
    /// Select the current object-PG route from the same admitted request
    /// that acquired the creation proof, with no caller-supplied PG or epoch.
    pub(crate) fn authorized_upload_part_fanout_route(
        &self,
    ) -> Result<CompleteFanoutRoute<'admission>, StoreError> {
        self.require_authorized_part_ingress()?;
        let admission = self.admission;
        let cluster = &admission.cluster;
        let pg = cluster
            .object_metadata_pg(&self.request.bucket, &self.request.key)
            .pg_id();
        admission.complete_fanout_route(pg, cluster.operation_epoch())
    }

    pub(crate) fn require_authorized_part_ingress(&self) -> Result<(), StoreError> {
        self.admission.require_valid_now_raw()?;
        if self.authorized_upload.is_none() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "remote UploadPart ingress requires exact upload authorization",
            });
        }
        Ok(())
    }

    pub(crate) fn introduction_cleanup_after(&self) -> Option<u64> {
        self.admission.authority_valid_until_ms()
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
