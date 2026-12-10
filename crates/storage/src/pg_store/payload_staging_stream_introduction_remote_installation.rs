// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consumes preparation without detaching the contextual submission or history.
use super::*;
pub(in crate::node_runtime::pg_store) use publication::RemoteStreamIntroductionTerminalTransfer;
#[path = "payload_staging_stream_introduction_remote_publication.rs"]
mod publication;
pub(in crate::node_runtime::pg_store) use publication::{
    ClosedFirstSegmentRejection, EmptyUploadPartParkFailure, ReleasedEmptyUploadPart,
    RemoteFirstStreamFileHandoffFailure, RemoteFirstStreamSegmentFailure,
    RemoteStreamIntroductionTerminal, RemoteStreamIntroductionWindow,
};
pub(in crate::node_runtime) use publication::{
    RemoteStreamIntroductionPublication, RemoteStreamIntroductionPublicationFailure,
};
#[must_use]
pub(in crate::node_runtime) struct RemoteStreamIntroductionSubmission<'a> {
    prepared: RemoteStreamIntroductionPreparation<'a>,
}
impl<'a> RemoteStreamIntroductionPreparation<'a> {
    pub(in crate::node_runtime) fn into_submission(
        self,
    ) -> crate::node_runtime::pg_store::RemoteStreamIntroductionSubmission<'a> {
        RemoteStreamIntroductionSubmission { prepared: self }
    }
}
impl RemoteStreamIntroductionSubmission<'_> {
    pub(in crate::node_runtime::pg_store) fn into_recovery_identity(
        self,
    ) -> RemoteIntroductionRecoveryIdentity {
        self.prepared.binding.recovery
    }

    pub(in crate::node_runtime::pg_store) fn retry_bounds(
        &self,
    ) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        self.prepared.binding.retry_bounds()
    }

    pub(in crate::node_runtime::pg_store) fn require_finish_clients(
        &self,
        replicas: &[&UnixStorageNodeClient],
    ) -> Result<(), StagingWindowConfirmationError> {
        self.prepared.binding.require_valid()?;
        self.prepared
            .binding
            .route
            .require_complete_replica_clients(replicas)?;
        Ok(())
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.prepared.id()
    }
    pub(in crate::node_runtime) fn installation(&self) -> StreamIntroductionInstallation {
        installation_observation(self.prepared.submission.observation().installation)
    }
    pub(in crate::node_runtime) fn install(
        &mut self,
    ) -> Result<(), StagingWindowConfirmationError> {
        let b = &self.prepared.binding;
        b.require_valid()?;
        let mut held = b.session.borrow_complete_primary(
            b.client,
            b.route.pg_id(),
            b.route.epoch(),
            b.deadline,
        )?;
        self.prepared
            .submission
            .install_remote_stream_introduction(b, &mut held)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        self.prepared.test_bounds()
    }
}
