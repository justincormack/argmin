// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Discard only an authoritatively unaccepted command, not its finalization
//! binding. Reinspection refreshes logical facts, never physical authority.
use super::*;

#[path = "complete_stream_part_reinspection_remote.rs"]
mod remote_reinspection;

#[path = "complete_stream_part_contender.rs"]
mod contender;

#[must_use]
pub(in crate::node_runtime) struct StreamPartReinspection<'request, 'route> {
    snapshot: PreparedStreamPartSnapshot<'route>,
    binding: crate::cluster::StreamPartFinalizationBinding<'request>,
}

#[must_use]
pub(in crate::node_runtime) struct ReinspectedStreamPart<'request, 'route> {
    owner: StreamPartReinspection<'request, 'route>,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartReinspectionFailure<'request, 'route> {
    owner: Box<StreamPartReinspection<'request, 'route>>,
    error: Error,
}

#[must_use]
pub(in crate::node_runtime) struct StreamPartRepreparationFailure<'request, 'route> {
    owner: Box<ReinspectedStreamPart<'request, 'route>>,
    error: Error,
}

impl<'request, 'route> RequestStreamPartTerminal<'request, 'route> {
    pub(in crate::node_runtime) fn into_reinspection(
        self,
    ) -> Result<StreamPartReinspection<'request, 'route>, Box<Self>> {
        if self.installation() != StreamPartTerminalInstallationObservation::NoAcceptanceObserved {
            return Err(Box::new(self));
        }
        Ok(StreamPartReinspection {
            snapshot: self.terminal.custody,
            binding: self.binding,
        })
    }
}

impl<'request, 'route> StreamPartReinspection<'request, 'route> {
    pub(in crate::node_runtime::pg_store) fn park_unaccepted(
        self,
        park: super::super::super::allocation::DeclinedPartSnapshotPark<'route>,
    ) -> super::super::super::allocation::DeclinedPartParkResult {
        self.snapshot.park_declined(park)
    }

    fn require_section(&self, section: &EmbeddedPublicationSection<'_>) -> Result<(), Error> {
        self.binding.require_valid()?;
        installation::require_section(&self.snapshot, section)
    }

    pub(in crate::node_runtime) fn reinspect_embedded(
        mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<
        ReinspectedStreamPart<'request, 'route>,
        StreamPartReinspectionFailure<'request, 'route>,
    > {
        let result = (|| {
            self.require_section(section)?;
            let custody = &mut self.snapshot.custody;
            custody.read.reinspect_prefix_embedded(
                section,
                custody.terminal.owner.route.topology(),
                custody.read.deadline(),
            )?;
            // Compare the complete original session/MPU and independent part
            // payload generation. Never adopt whichever session now has the ID.
            let old = &self.snapshot.captured.snapshot;
            let expected = ExpectedStreamAppendState::UploadPart {
                session: old.auth_snapshot.session.clone(),
                upload: Box::new(old.auth_snapshot.upload.clone()),
                part_generation_id: old.part_generation_id,
            };
            let captured =
                section.prepare_stream_part_snapshot(&StreamPartSnapshotPreparation {
                    custody: &self.snapshot.custody,
                    expected: &expected,
                })?;
            self.require_section(section)?;
            Ok(captured)
        })();
        match result {
            Ok(captured) => {
                self.snapshot.captured = captured;
                Ok(ReinspectedStreamPart { owner: self })
            }
            Err(error) => Err(StreamPartReinspectionFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}

impl<'request, 'route> ReinspectedStreamPart<'request, 'route> {
    pub(in crate::node_runtime) fn logical(&self) -> &crate::StreamPartFinalizeSnapshot {
        self.owner.snapshot.logical()
    }

    pub(in crate::node_runtime) fn prepare_terminal_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
    ) -> Result<
        RequestStreamPartTerminal<'request, 'route>,
        StreamPartRepreparationFailure<'request, 'route>,
    > {
        let result = (|| {
            self.owner.require_section(section)?;
            let command = section.prepare_stream_part_terminal(&StreamPartTerminalPreparation {
                custody: &self.owner.snapshot,
                input,
                checksum,
                proof: self.owner.binding.proof(),
            })?;
            self.owner.require_section(section)?;
            Ok(command)
        })();
        match result {
            Ok(command) => Ok(RequestStreamPartTerminal {
                terminal: PreparedStreamPartTerminal {
                    custody: self.owner.snapshot,
                    command,
                },
                binding: self.owner.binding,
            }),
            Err(error) => Err(StreamPartRepreparationFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}

impl<'request, 'route> StreamPartReinspectionFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn retry_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<ReinspectedStreamPart<'request, 'route>, Self> {
        self.owner.reinspect_embedded(section)
    }
}

impl<'request, 'route> StreamPartRepreparationFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_reinspection(
        self,
    ) -> StreamPartReinspection<'request, 'route> {
        self.owner.owner
    }
}

#[cfg(test)]
impl StreamPartReinspection<'_, '_> {
    fn test_binding_state(
        &self,
    ) -> (
        Instant,
        Option<ContextSubmissionObservation>,
        BucketWriteReservationProof,
    ) {
        let (deadline, observation) = self.snapshot.test_binding_state();
        (deadline, observation, self.binding.proof().clone())
    }
}
#[cfg(test)]
impl ReinspectedStreamPart<'_, '_> {
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (
        Instant,
        Option<ContextSubmissionObservation>,
        BucketWriteReservationProof,
    ) {
        self.owner.test_binding_state()
    }
    pub(in crate::node_runtime::pg_store) fn test_snapshot(
        &self,
    ) -> &crate::StreamUploadPartStorageSnapshot {
        self.owner.snapshot.test_snapshot()
    }
}
#[cfg(test)]
impl StreamPartReinspectionFailure<'_, '_> {
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (
        Instant,
        Option<ContextSubmissionObservation>,
        BucketWriteReservationProof,
    ) {
        self.owner.test_binding_state()
    }
}
