// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consume exact confirmed custody, never reconstruct a response from live
//! metadata. Rejection retains the original owner and every confirmation.
use super::*;

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPartOutcomeFailure<'request, 'route> {
    terminal: Box<RemoteStreamPartTerminal<'request, 'route>>,
    error: StoreError,
}

impl<'request, 'route> RemoteStreamPartOutcomeFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StoreError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(
        self,
    ) -> RemoteStreamPartTerminal<'request, 'route> {
        *self.terminal
    }
    pub(super) fn into_parts(self) -> (RemoteStreamPartTerminal<'request, 'route>, StoreError) {
        (*self.terminal, self.error)
    }
}

impl<'request, 'route> RemoteStreamPartTerminal<'request, 'route> {
    pub(in crate::node_runtime) fn into_outcome_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<
        crate::FinalizeStreamPartOutcome<()>,
        RemoteStreamPartOutcomeFailure<'request, 'route>,
    > {
        let result = (|| {
            // Retain the exact live section through projection, without an RPC
            // or mutable metadata lookup. This also rechecks the request fence.
            let _held = self.borrow_primary(primary, session)?;
            self.terminal.stream_part_outcome()
        })();
        result.map_err(|error| RemoteStreamPartOutcomeFailure {
            terminal: Box::new(self),
            error,
        })
    }
}
