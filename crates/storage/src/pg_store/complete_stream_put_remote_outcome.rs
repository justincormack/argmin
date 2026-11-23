// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Consume exact confirmed custody, never reconstruct a response from live
//! metadata. Rejection retains the original owner and every confirmation.
use super::*;

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPutOutcomeFailure<'route> {
    terminal: Box<RemoteStreamPutTerminal<'route>>,
    error: StoreError,
}

impl<'route> RemoteStreamPutOutcomeFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &StoreError {
        &self.error
    }
    pub(in crate::node_runtime) fn into_terminal(self) -> RemoteStreamPutTerminal<'route> {
        *self.terminal
    }
    pub(super) fn into_parts(self) -> (RemoteStreamPutTerminal<'route>, StoreError) {
        (*self.terminal, self.error)
    }
}

impl<'route> RemoteStreamPutTerminal<'route> {
    pub(in crate::node_runtime) fn into_outcome_remote(
        self,
        primary: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<crate::FinalizeStreamPutOutcome<()>, RemoteStreamPutOutcomeFailure<'route>> {
        let result = (|| {
            self.require_session(primary, session)?;
            // Identity alone does not prove the original section is still
            // open. Bound acquisition by the captured cutoff, and retain the
            // borrow through projection. No RPC or durable effect is needed.
            let _held = session.borrow_complete_primary(
                primary,
                self.id().pg_id(),
                self.id().cluster_epoch(),
                self.terminal.owner.captured_deadline().local,
            )?;
            self.terminal.stream_put_outcome()
        })();
        result.map_err(|error| RemoteStreamPutOutcomeFailure {
            terminal: Box::new(self),
            error,
        })
    }
}
