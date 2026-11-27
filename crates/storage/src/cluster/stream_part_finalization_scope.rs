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

/// Exclusive borrow, not an independently releasable reservation. A prepared
/// command cannot outlive the callback's reservation owner.
pub(crate) struct StreamPartFinalizationBinding<'scope> {
    proof: &'scope mut BucketWriteReservationProof,
    fence: AdmittedRouteEffectFence,
    custody: &'scope crate::node_runtime::StreamPartRequestCustody,
}

impl StreamPartFinalizationBinding<'_> {
    pub(crate) fn proof(&self) -> &BucketWriteReservationProof {
        self.proof
    }
    pub(crate) fn require_valid(&self) -> Result<(), StoreError> {
        self.fence.require_valid_for(self.proof.cluster_epoch)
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
        self.admission.require_valid_now_raw()?;
        let fence = self.effect_route().effect_fence;
        let reservation = self
            .admission
            .cluster
            .acquire_durable_bucket_write_reservation_with_effect_fence(
                &self.bucket,
                UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
                Some(self.key.as_str()),
                Some(fence),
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
        let result = (|| {
            scope.require_valid()?;
            Ok(action(&mut scope))
        })();
        // Cleanup failure takes precedence. Do not hide it behind a preparation
        // rejection, and do not retry invisibly from Drop after a failed release.
        scope.release()?;
        result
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
