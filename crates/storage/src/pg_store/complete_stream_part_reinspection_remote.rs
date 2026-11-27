// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Refresh through the original held primary; never reconnect or replace the
//! request's exclusive reservation binding with a newly acquired proof.
use super::*;

impl<'request, 'route> StreamPartReinspection<'request, 'route> {
    pub(in crate::node_runtime) fn reinspect_remote(
        mut self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<
        ReinspectedStreamPart<'request, 'route>,
        StreamPartReinspectionFailure<'request, 'route>,
    > {
        let result = (|| {
            self.binding.require_valid()?;
            let custody = &mut self.snapshot.custody;
            custody.require_valid()?;
            custody.terminal.owner.require_primary(client, session)?;
            custody.read.reinspect_stream_prefix_remote(
                &custody.terminal.owner.route,
                client,
                session,
            )?;
            self.binding.require_valid()?;
            let old = &self.snapshot.captured.snapshot;
            let expected = ExpectedStreamAppendState::UploadPart {
                session: old.auth_snapshot.session.clone(),
                upload: Box::new(old.auth_snapshot.upload.clone()),
                part_generation_id: old.part_generation_id,
            };
            let mut held = session.borrow_complete_primary(
                client,
                custody.id().pg_id(),
                custody.id().cluster_epoch(),
                custody.read.deadline(),
            )?;
            self.binding.require_valid()?;
            let captured = held.prepare_stream_part_snapshot(
                client,
                &StreamPartSnapshotPreparation {
                    custody,
                    expected: &expected,
                },
            )?;
            self.binding.require_valid()?;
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

impl<'request, 'route> StreamPartReinspectionFailure<'request, 'route> {
    pub(in crate::node_runtime) fn retry_remote(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<ReinspectedStreamPart<'request, 'route>, Self> {
        self.owner.reinspect_remote(client, session)
    }
}

impl<'request, 'route> ReinspectedStreamPart<'request, 'route> {
    pub(in crate::node_runtime) fn bind_remote_terminal(
        self,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
    ) -> Result<
        RemoteStreamPartPreparation<'request, 'route>,
        StreamPartRepreparationFailure<'request, 'route>,
    > {
        let result = self
            .owner
            .binding
            .require_valid()
            .map_err(Error::from)
            .and_then(|()| self.owner.snapshot.require_remote_input(input));
        match result {
            Ok(()) => Ok(RemoteStreamPartPreparation::from_retained(
                self.owner.snapshot,
                self.owner.binding,
                input,
                checksum,
            )),
            Err(error) => Err(StreamPartRepreparationFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}
