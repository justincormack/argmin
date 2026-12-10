// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only admitted PUT/UploadPart session construction. No caller-selected
//! generation, issuer, placement, command position or independent descriptor.
//! Owning installation retains classified acceptance; request scopes bind the
//! frontend's release responsibility. Physical effects and live selection remain
//! gated, and dropping a command owner never performs cleanup.
use super::*;
use crate::cluster::EmbeddedPublicationSection;
use crate::metadata_command::{
    CreateStreamUploadCommand, MetadataCommandEnvelope, MetadataCommandLogIndex,
    MetadataCommandPayload, PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
    UPLOAD_PART_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND,
};
use crate::node_client::CreateStreamUploadPrecondition;
use crate::node_runtime::engine::StreamIntroductionAuthority;
use crate::node_runtime::pg_store::PgStore;
use crate::node_runtime::traits::PgMetadataStore;
use crate::storage_rpc::StorageRpcOperationDeadline;
use crate::types::AdmittedRouteEffectFence;
use crate::ObjectPgActionError;
use crate::{CreateStreamUploadReq, MetadataError, StoreError, StreamUploadTarget, UploadState};
pub(in crate::node_runtime::pg_store) use remote::RemoteStreamIntroductionTerminalTransfer;
use std::time::Instant;

#[path = "payload_staging_stream_introduction_capture.rs"]
mod capture_core;
#[path = "payload_staging_stream_introduction_publication.rs"]
mod publication;
#[path = "payload_staging_stream_introduction_remote.rs"]
mod remote;
#[path = "payload_staging_stream_introduction_request.rs"]
mod request;
pub(in crate::node_runtime::pg_store) use publication::StreamIntroductionTerminalTransfer;
pub(in crate::node_runtime) use remote::ParkedStreamIntroduction;
pub(in crate::node_runtime::pg_store) use remote::RemoteStreamIntroductionBinding;
pub(in crate::node_runtime) use remote::RemoteStreamIntroductionSubmission;
pub(in crate::node_runtime::pg_store) use remote::{
    ClosedFirstSegmentRejection, EmptyUploadPartParkFailure, ReleasedEmptyUploadPart,
    RemoteFirstStreamFileHandoffFailure, RemoteFirstStreamSegmentFailure,
    RemoteStreamIntroductionWindow,
};
pub(in crate::node_runtime) use remote::{
    RemoteStreamIntroductionPublication, RemoteStreamIntroductionPublicationFailure,
};
pub(in crate::node_runtime::pg_store) use request::AuthorizedRemoteUploadPartIngress;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime::pg_store) use request::RemoteIntroductionRequestFailure;
pub(in crate::node_runtime) use request::RemoteIntroductionRunError;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use request::StoppedRemoteIntroduction;
pub(in crate::node_runtime) use request::StreamIntroductionPendingCapture;
pub(crate) use request::StreamIntroductionRequestCustody;
pub(in crate::node_runtime) use request::StreamIntroductionRequestFacts;
pub(in crate::node_runtime) use request::StreamIntroductionRequestSnapshot;

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum StreamIntroductionError {
    #[error(transparent)]
    Pending(#[from] crate::node_runtime::pg_store::CompletePendingInspectionError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    #[error(transparent)]
    Action(#[from] ObjectPgActionError),
    #[error(transparent)]
    Confirmation(#[from] StagingWindowConfirmationError),
    #[error("stream introduction installation: {0}")]
    Installation(String),
}

/// Historical acceptance only, not current slot presence, replication, global
/// absence or permission to release the request's creation reservation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::node_runtime) enum StreamIntroductionInstallation {
    NoAcceptanceObserved,
    Unconfirmed,
    Installed,
}

#[must_use]
pub(in crate::node_runtime) struct CapturedStreamIntroduction<'section, 'route> {
    section: &'section EmbeddedPublicationSection<'route>,
    cohort: crate::cluster::CompleteFanoutRoute<'route>,
    submission: submission::ContextualSubmission,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
}

impl<'section, 'route> CapturedStreamIntroduction<'section, 'route> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.submission.observation().command_id
    }

    pub(in crate::node_runtime) fn installation(&self) -> StreamIntroductionInstallation {
        match self.submission.observation().installation {
            submission::InstallationObservation::NoAcceptanceObserved => {
                StreamIntroductionInstallation::NoAcceptanceObserved
            }
            submission::InstallationObservation::Unconfirmed => {
                StreamIntroductionInstallation::Unconfirmed
            }
            submission::InstallationObservation::Installed => {
                StreamIntroductionInstallation::Installed
            }
        }
    }

    pub(in crate::node_runtime) fn install(&mut self) -> Result<(), StreamIntroductionError> {
        self.section.install_stream_introduction(self)
    }

    // Validate before waiting for the PG mutex as well as beside the mutation.
    // The caller cannot replace the capture's shorter window/work cutoff.
    pub(in crate::node_runtime) fn installation_deadline(
        &self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<Instant, StreamIntroductionError> {
        if !std::ptr::eq(section, self.section) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction original section",
            }
            .into());
        }
        self.require_valid()?;
        Ok(self.deadline)
    }

    pub(in crate::node_runtime) fn install_in_store(
        &mut self,
        authority: &StreamIntroductionAuthority<'_, '_, '_>,
        pg: &PgStore,
    ) -> Result<(), StreamIntroductionError> {
        authority.require_store(pg)?;
        let deadline = self.installation_deadline(authority.section())?;
        // An exact confirmed installation is historical evidence. Damage,
        // replacement or a later failure must never erase that confirmation.
        if self.installation() == StreamIntroductionInstallation::Installed {
            return Ok(());
        }
        self.submission
            .install(
                pg,
                self.section.node_id().as_u32(),
                self.section.runtime()?.pg_topology(),
                self.fence,
                Some(deadline),
            )
            .map_err(|error| StreamIntroductionError::Installation(error.to_string()))
    }

    fn require_valid(&self) -> Result<(), StreamIntroductionError> {
        self.section.require_effect()?;
        self.fence.require_valid_for(self.id().cluster_epoch())?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "stream introduction capture cutoff",
            }
            .into());
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn capture(
        authority: &StreamIntroductionAuthority<'_, 'section, 'route>,
        pg: &PgStore,
        request: &CreateStreamUploadReq,
        precondition: &CreateStreamUploadPrecondition<'_>,
        cleanup_after: Option<u64>,
        proof: &BucketWriteReservationProof,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<Self, StreamIntroductionError> {
        let section = authority.section();
        let cohort = section.introduction_cohort()?;
        let core = capture_core::Core::embedded(
            authority,
            pg,
            request,
            precondition,
            cleanup_after,
            proof,
            #[cfg(test)]
            hook,
        )?;
        Ok(Self {
            section,
            cohort,
            submission: core.context.into_submission(),
            fence: core.fence,
            deadline: core.deadline,
            cutoff: core.cutoff,
        })
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_command(
        &self,
        expected: &MetadataCommandEnvelope,
    ) {
        self.submission.assert_command_for_test(expected);
        assert_eq!(
            self.submission.observation().installation,
            submission::InstallationObservation::NoAcceptanceObserved
        );
    }
}
