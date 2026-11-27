// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! All-member evidence permits exact finalizer-proof release followed by slot
//! retirement. Success consumes this exact owner only after both confirmations.
use super::*;
use crate::node_runtime::pg_store::CompleteRetirementSendError;

#[path = "complete_stream_part_outcome.rs"]
mod outcome;
pub(in crate::node_runtime) use outcome::StreamPartFinishFailure;

#[must_use]
pub(in crate::node_runtime) struct StreamPartTerminal<'request, 'route> {
    terminal: CompleteTerminalHandoff<'route>,
    binding: crate::cluster::StreamPartFinalizationBinding<'request>,
}

impl<'request, 'route> StreamPartTerminal<'request, 'route> {
    pub(super) fn new(
        terminal: CompleteTerminalHandoff<'route>,
        binding: crate::cluster::StreamPartFinalizationBinding<'request>,
    ) -> Self {
        Self { terminal, binding }
    }
}

impl StreamPartTerminal<'_, '_> {
    fn require_section(&self, section: &EmbeddedPublicationSection<'_>) -> Result<(), StoreError> {
        self.binding.require_valid()?;
        self.terminal.require_valid()?;
        self.terminal
            .owner
            .route
            .require_embedded_section(section)?;
        section.require_effect()
    }
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.terminal.id()
    }
    pub(in crate::node_runtime) fn application(&self, node: NodeId) -> ApplicationObservation {
        self.terminal.application_observation(node)
    }
    pub(in crate::node_runtime) fn reservation(&self) -> TerminalReservationObservation {
        self.terminal.reservation_observation()
    }
    pub(in crate::node_runtime) fn retirement(&self) -> TerminalSlotRetirementObservation {
        self.terminal.slot_retirement_observation()
    }
    pub(in crate::node_runtime) fn release_reservation_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.require_section(section)?;
        self.terminal.release_reservation()
    }
    pub(in crate::node_runtime) fn retire_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), CompleteRetirementSendError> {
        self.require_section(section)
            .map_err(CompleteRetirementSendError::NotSent)?;
        self.terminal
            .retire_embedded(section, self.terminal.owner.captured_deadline().local)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_lose_release_reply(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<(), crate::BucketSnapshotLoadError> {
        self.require_section(section)?;
        self.terminal.test_lose_reservation_release_reply()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retire(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompleteRetirementSendError> {
        self.require_section(section)
            .map_err(CompleteRetirementSendError::NotSent)?;
        self.terminal.test_retire_embedded_with_hook(
            section,
            self.terminal.owner.captured_deadline().local,
            hook,
        )
    }
}
