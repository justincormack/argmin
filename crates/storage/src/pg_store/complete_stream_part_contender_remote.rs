// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only capture through the original held primary, with the request's
//! exclusive finalizer retained. No prefix refresh, reconnect or remote drain.
use super::*;

impl<'request, 'route> StreamPartReinspection<'request, 'route> {
    pub(in crate::node_runtime) fn inspect_contender_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<
        StreamPartContender<'request, 'route>,
        StreamPartReinspectionFailure<'request, 'route>,
    > {
        let result = (|| {
            self.binding.require_valid()?;
            let custody = &self.snapshot.custody;
            custody.require_valid()?;
            custody.terminal.owner.require_primary(client, session)?;
            let mut held = session.borrow_complete_primary(
                client,
                custody.id().pg_id(),
                custody.id().cluster_epoch(),
                custody.read.deadline(),
            )?;
            self.binding.require_valid()?;
            let old = &self.snapshot.captured.snapshot;
            let pending = held.inspect_stream_part_contender(
                client,
                &StreamPartSnapshotPreparation {
                    custody,
                    expected: &ExpectedStreamAppendState::UploadPart {
                        session: old.auth_snapshot.session.clone(),
                        upload: Box::new(old.auth_snapshot.upload.clone()),
                        part_generation_id: old.part_generation_id,
                    },
                },
            )?;
            self.binding.require_valid()?;
            Ok(pending)
        })();
        match result {
            Ok(pending) => Ok(StreamPartContender {
                waiting: self,
                pending: Phase::Captured(Box::new(pending)),
            }),
            Err(error) => Err(StreamPartReinspectionFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}

impl<'request, 'route> StreamPartReinspectionFailure<'request, 'route> {
    pub(in crate::node_runtime) fn retry_contender_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<StreamPartContender<'request, 'route>, Self> {
        self.owner.inspect_contender_remote(client, session)
    }
}

impl StreamPartSnapshotPreparation<'_, '_> {
    pub(in crate::node_runtime) fn capture_remote_contender_reply(
        &self,
        held: &crate::node_client::CompletePrimarySessionBorrow<'_>,
        request: &crate::storage_rpc::complete_stream_part_snapshot::EncodedRequest,
        bytes: &[u8],
    ) -> Result<CompletePendingEvidence, Error> {
        self.require_remote_session(held)?;
        if request.bytes() != self.remote_request()?.bytes() {
            return Err(Error::Window("UploadPart contender request changed".into()));
        }
        let body = crate::storage_rpc::complete_stream_part_contender::decode_response(
            request.bytes(),
            bytes,
        )
        .map_err(|e| Error::Window(e.to_string()))?;
        let pending = CompletePendingRequest::new(
            self.custody.id().pg_id(),
            self.custody.id().cluster_epoch(),
            self.custody.terminal.owner.route.topology(),
        )
        .and_then(|scope| scope.decode_response(body))
        .map_err(|e| Error::Window(e.to_string()))?;
        if pending.id() == Some(self.custody.id()) {
            return Err(Error::Window(
                "stream UploadPart predecessor slot was not retired".into(),
            ));
        }
        self.require_remote_session(held)?;
        Ok(pending)
    }
}
