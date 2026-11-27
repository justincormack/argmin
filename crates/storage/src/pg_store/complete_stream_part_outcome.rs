// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! No-effect result projection consumes released/retired custody, never a later
//! lookup, independently decoded command, or caller-selected response timestamp.
use super::*;

#[path = "complete_stream_part_finish.rs"]
mod finish;
pub(in crate::node_runtime) use finish::StreamPartFinishFailure;

#[must_use]
pub(in crate::node_runtime) struct StreamPartOutcomeFailure<'request, 'route> {
    terminal: Box<StreamPartTerminal<'request, 'route>>,
    error: StoreError,
}

impl<'request, 'route> StreamPartOutcomeFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StoreError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(self) -> StreamPartTerminal<'request, 'route> {
        *self.terminal
    }
}

impl<'request, 'route> StreamPartTerminal<'request, 'route> {
    pub(in crate::node_runtime) fn into_outcome_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<crate::FinalizeStreamPartOutcome<()>, StreamPartOutcomeFailure<'request, 'route>>
    {
        self.require_section(section)
            .and_then(|()| self.terminal.stream_part_outcome())
            .map_err(|error| StreamPartOutcomeFailure {
                terminal: Box::new(self),
                error,
            })
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_outcome_for_context(
        &self,
        context: &crate::node_runtime::pg_store::payload_staging::ContextualCommand,
    ) -> Result<crate::FinalizeStreamPartOutcome<()>, StoreError> {
        context.stream_part_outcome(&self.terminal)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_stream_put_outcome(
        &self,
    ) -> Result<crate::FinalizeStreamPutOutcome<()>, StoreError> {
        self.terminal.stream_put_outcome()
    }
}
