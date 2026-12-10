// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only preparation retains both physical custody and an exclusive proof
//! borrow on every outcome. No detached command, reconnect or renewed cutoff.
use super::super::super::allocation::{DeclinedPartParkResult, DeclinedPartSnapshotPark};
use super::*;
use crate::node_client::CompletePrimarySessionBorrow;
use crate::storage_rpc::complete_stream_part_prepare as wire;

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPartPreparation<'request, 'route> {
    snapshot: PreparedStreamPartSnapshot<'route>,
    binding: crate::cluster::StreamPartFinalizationBinding<'request>,
    size: u64,
    crc: u64,
    checksum: Option<crate::ChecksumBytes>,
}

#[must_use]
pub(in crate::node_runtime) struct RemoteStreamPartPreparationFailure<'request, 'route> {
    owner: Box<RemoteStreamPartPreparation<'request, 'route>>,
    error: Error,
}

impl<'request, 'route> RemoteStreamPartPreparationFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn into_preparation(
        self,
    ) -> RemoteStreamPartPreparation<'request, 'route> {
        *self.owner
    }

    pub(in crate::node_runtime::pg_store) fn park_failed_preparation(
        self,
        park: DeclinedPartSnapshotPark<'route>,
    ) -> (DeclinedPartParkResult, Error) {
        let Self { owner, error } = self;
        (owner.snapshot.park_declined(park), error)
    }
}

impl<'route> PreparedStreamPartSnapshot<'route> {
    pub(in crate::node_runtime::pg_store) fn require_parked_decision(
        &self,
        binding: &crate::cluster::StreamPartFinalizationBinding<'_>,
        body: (u64, u64),
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), Error> {
        self.require_bound_input(binding, body)?;
        self.custody
            .terminal
            .owner
            .require_primary(client, session)?;
        let held = session.borrow_complete_primary(
            client,
            self.id().pg_id(),
            self.id().cluster_epoch(),
            self.custody.read.deadline(),
        )?;
        self.custody.read.require_remote_session(&held)
    }

    fn require_bound_input(
        &self,
        binding: &crate::cluster::StreamPartFinalizationBinding<'_>,
        (size, crc): (u64, u64),
    ) -> Result<(), Error> {
        binding.require_valid()?;
        let session = &self.captured.snapshot.auth_snapshot.session;
        let crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &session.target
        else {
            unreachable!("captured part snapshot")
        };
        self.require_remote_input(&crate::StreamPartFinalizeInput {
            session_id: &session.session_id,
            upload_id,
            part_number: *part_number,
            total_size: size,
            payload_crc64: crc,
        })?;
        Ok(binding.require_remote_subject(&self.custody.terminal.owner.route, session)?)
    }

    pub(in crate::node_runtime::pg_store) fn bind_parked_terminal<'request>(
        self,
        binding: crate::cluster::StreamPartFinalizationBinding<'request>,
        (size, crc): (u64, u64),
        checksum: Option<crate::ChecksumBytes>,
    ) -> RemoteStreamPartPreparation<'request, 'route> {
        RemoteStreamPartPreparation {
            snapshot: self,
            binding,
            size,
            crc,
            checksum,
        }
    }

    pub(super) fn require_remote_input(
        &self,
        input: &crate::StreamPartFinalizeInput<'_>,
    ) -> Result<(), Error> {
        self.custody.require_valid()?;
        if self.captured.remote_request.is_none() {
            return Err(Error::Window(
                "remote UploadPart terminal requires remote snapshot".into(),
            ));
        }
        let session = &self.captured.snapshot.auth_snapshot.session;
        let crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &session.target
        else {
            unreachable!("captured part snapshot")
        };
        if input.upload_id != upload_id
            || input.session_id != &session.session_id
            || input.part_number != *part_number
            || input.total_size != self.logical().staged_size
            || input.payload_crc64 != self.logical().staged_payload_crc64
        {
            return Err(Error::Window(
                "remote UploadPart terminal input correspondence".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn bind_remote_terminal<'request>(
        self,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
        scope: &'request mut crate::cluster::StreamPartFinalizationScope<'_, '_>,
    ) -> Result<
        RemoteStreamPartPreparation<'request, 'route>,
        StreamPartTerminalPreparationFailure<'route>,
    > {
        let result = self.require_remote_input(input);
        let result = result.and_then(|()| {
            scope
                .bind_remote(&self.custody.terminal.owner.route, input)
                .map_err(Error::from)
        });
        match result {
            Ok(binding) => Ok(RemoteStreamPartPreparation {
                snapshot: self,
                binding,
                size: input.total_size,
                crc: input.payload_crc64,
                checksum: checksum.cloned(),
            }),
            Err(error) => Err(StreamPartTerminalPreparationFailure {
                custody: Box::new(self),
                error,
            }),
        }
    }
}

impl<'request, 'route> RemoteStreamPartPreparation<'request, 'route> {
    pub(super) fn from_retained(
        snapshot: PreparedStreamPartSnapshot<'route>,
        binding: crate::cluster::StreamPartFinalizationBinding<'request>,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
    ) -> Self {
        Self {
            snapshot,
            binding,
            size: input.total_size,
            crc: input.payload_crc64,
            checksum: checksum.cloned(),
        }
    }
    pub(in crate::node_runtime) fn prepare(
        self,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<
        RequestStreamPartTerminal<'request, 'route>,
        RemoteStreamPartPreparationFailure<'request, 'route>,
    > {
        let result = (|| {
            self.require_valid()?;
            self.snapshot
                .custody
                .terminal
                .owner
                .require_primary(client, session)?;
            let held = session.borrow_complete_primary(
                client,
                self.snapshot.id().pg_id(),
                self.snapshot.id().cluster_epoch(),
                self.deadline(),
            )?;
            held.prepare_stream_part_terminal(client, &self)
        })();
        match result {
            Ok(command) => Ok(RequestStreamPartTerminal {
                terminal: PreparedStreamPartTerminal {
                    custody: self.snapshot,
                    command,
                },
                binding: self.binding,
            }),
            Err(error) => Err(RemoteStreamPartPreparationFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
    fn require_valid(&self) -> Result<(), Error> {
        self.snapshot
            .require_bound_input(&self.binding, (self.size, self.crc))
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.snapshot.custody.read.deadline()
    }
    pub(in crate::node_runtime) fn require_remote_session(
        &self,
        held: &CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        self.require_valid()?;
        self.snapshot.custody.read.require_remote_session(held)
    }
    pub(in crate::node_runtime) fn remote_request(&self) -> Result<wire::EncodedRequest, Error> {
        self.require_valid()?;
        wire::encode_request(&wire::Request {
            snapshot_request: self
                .snapshot
                .captured
                .remote_request
                .as_deref()
                .expect("bound remote snapshot"),
            snapshot_sha256: wire::snapshot_digest(&self.snapshot.captured.snapshot)
                .map_err(|e| Error::Window(e.to_string()))?,
            total_size: self.size,
            payload_crc64: self.crc,
            checksum: self.checksum.clone(),
            proof: self.binding.proof().clone(),
        })
        .map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime::pg_store) fn topology(&self) -> &crate::PgTopology {
        self.snapshot.custody.terminal.owner.route.topology()
    }
    pub(in crate::node_runtime::pg_store) fn require_command(
        &self,
        id: MetadataCommandId,
        command: &crate::metadata_command::CommitStreamPartCommand,
    ) -> Result<(), Error> {
        self.require_valid()?;
        if id.pg_id() != self.snapshot.id().pg_id() {
            return Err(Error::Window("remote UploadPart terminal PG".into()));
        }
        let snapshot = &self.snapshot.captured.snapshot;
        let crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &snapshot.auth_snapshot.session.target
        else {
            unreachable!()
        };
        self.snapshot
            .custody
            .read
            .require_stream_part_terminal_response(
                self.topology(),
                snapshot,
                &crate::StreamPartFinalizeInput {
                    upload_id,
                    session_id: &snapshot.auth_snapshot.session.session_id,
                    part_number: *part_number,
                    total_size: self.size,
                    payload_crc64: self.crc,
                },
                self.checksum.as_ref(),
                self.binding.proof(),
                (id, command),
            )
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_binding_state(
        &self,
    ) -> (Instant, Option<ContextSubmissionObservation>) {
        self.snapshot.test_binding_state()
    }
}
