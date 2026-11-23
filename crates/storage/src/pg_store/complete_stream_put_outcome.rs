// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consume only exact released/retired custody. Failure retains that same owner
//! and both confirmations, not a reconstructible command or a new work budget.
use super::*;

#[path = "complete_stream_put_finish.rs"]
mod finish;
pub(in crate::node_runtime) use finish::StreamPutFinishFailure;

#[must_use]
pub(in crate::node_runtime) struct StreamPutOutcomeFailure<'route> {
    terminal: Box<StreamPutTerminal<'route>>,
    error: StoreError,
}

impl<'route> StreamPutOutcomeFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StoreError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(self) -> StreamPutTerminal<'route> {
        *self.terminal
    }
}

impl<'route> StreamPutTerminal<'route> {
    pub(in crate::node_runtime) fn into_outcome_embedded(
        self,
        section: &EmbeddedPublicationSection<'_>,
    ) -> Result<crate::FinalizeStreamPutOutcome<()>, StreamPutOutcomeFailure<'route>> {
        let result = self
            .require_section(section)
            .and_then(|()| self.terminal.stream_put_outcome());
        result.map_err(|error| StreamPutOutcomeFailure {
            terminal: Box::new(self),
            error,
        })
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_outcome_for_context(
        &self,
        context: &crate::node_runtime::pg_store::payload_staging::ContextualCommand,
    ) -> Result<crate::FinalizeStreamPutOutcome<()>, StoreError> {
        context.stream_put_outcome(&self.terminal)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_direct_outcome(
        &self,
    ) -> Result<crate::FinalizeDirectPutObjectOutcome, StoreError> {
        self.terminal.direct_put_outcome()
    }
}
