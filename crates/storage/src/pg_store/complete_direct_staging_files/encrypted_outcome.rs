// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consuming completion retains the same owner on any failure. No response
//! can be projected from an uncertain release/retirement or a new session.
use super::*;

impl BudgetedDirectOwner<DirectPutTerminal<'_>> {
    pub(in crate::node_runtime) fn into_outcome_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, StagingFileHandoffFailure<Self>> {
        let result = self
            .budget
            .require_deadline()
            .and_then(|()| self.owner.completed_outcome(section));
        result.map_err(|error| StagingFileHandoffFailure::new(self, error.into()))
    }
}

impl BudgetedDirectOwner<RemoteDirectPutTerminal<'_>> {
    pub(in crate::node_runtime) fn into_outcome_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, StagingFileHandoffFailure<Self>> {
        let result = self
            .budget
            .require_deadline()
            .and_then(|()| self.owner.completed_outcome(primary, session));
        result.map_err(|error| StagingFileHandoffFailure::new(self, error.into()))
    }
}
