// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only remote preparation consumes the original confirmed window. There
//! is no reconnect, fresh deadline, detachable snapshot or automatic cleanup.
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::storage_rpc::complete_stream_part_snapshot as wire;

impl<'route> ConfirmedStagingWindow<'route> {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn bind_parked_part_abort_transport(
        &self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        expected: &ExpectedStreamAppendState,
    ) -> Result<crate::node_runtime::client_facade::ParkedPartAbortTransport, Error> {
        self.require_valid()?;
        self.terminal.owner.require_primary(client, session)?;
        let held = session.borrow_complete_primary(
            client,
            self.id().pg_id(),
            self.id().cluster_epoch(),
            self.read.deadline(),
        )?;
        held.bind_parked_part_abort(
            client,
            &StreamPartSnapshotPreparation {
                custody: self,
                expected,
            },
        )
    }

    pub(in crate::node_runtime) fn prepare_stream_part_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        expected: &ExpectedStreamAppendState,
    ) -> Result<PreparedStreamPartSnapshot<'route>, StreamPartSnapshotFailure<'route>> {
        let result = (|| {
            self.require_valid()?;
            self.terminal.owner.require_primary(client, session)?;
            let mut held = session.borrow_complete_primary(
                client,
                self.id().pg_id(),
                self.id().cluster_epoch(),
                self.read.deadline(),
            )?;
            held.prepare_stream_part_snapshot(
                client,
                &StreamPartSnapshotPreparation {
                    custody: &self,
                    expected,
                },
            )
        })();
        match result {
            Ok(captured) => Ok(PreparedStreamPartSnapshot {
                custody: self,
                captured,
            }),
            Err(error) => Err(StreamPartSnapshotFailure {
                custody: Box::new(self),
                error,
            }),
        }
    }
}

impl StreamPartSnapshotPreparation<'_, '_> {
    pub(in crate::node_runtime) fn require_remote_session(
        &self,
        held: &CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        self.custody.require_valid()?;
        self.custody.read.require_remote_session(held)
    }
    pub(in crate::node_runtime) fn remote_request(&self) -> Result<wire::EncodedRequest, Error> {
        self.custody.require_valid()?;
        let route = &self.custody.terminal.owner.route;
        self.custody.read.stream_part_snapshot_request(
            route.primary(),
            self.custody.id().pg_id(),
            route.topology(),
            self.expected,
        )
    }
    pub(in crate::node_runtime) fn capture_remote_reply(
        &self,
        held: &CompletePrimarySessionBorrow<'_>,
        request: &wire::EncodedRequest,
        bytes: &[u8],
    ) -> Result<StreamPartStagingSnapshot, Error> {
        self.require_remote_session(held)?;
        // Reencoding uses retained absolute cutoff/prefix, never wall time now.
        if request.bytes() != self.remote_request()?.bytes() {
            return Err(Error::Window(
                "remote stream UploadPart snapshot request changed".into(),
            ));
        }
        let snapshot = request
            .decode_response(bytes)
            .map_err(|e| Error::Window(e.to_string()))?;
        let logical = StreamPartStagingSnapshot::logical(&snapshot)?;
        self.require_remote_session(held)?;
        Ok(StreamPartStagingSnapshot {
            snapshot,
            logical,
            remote_request: Some(request.bytes().to_vec()),
        })
    }
}
