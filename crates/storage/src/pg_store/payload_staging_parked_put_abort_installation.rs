// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Install an ordinary abort only from the command built by this receiver.
//! SQLite rederives the complete envelope before slot or side-index effects.
use super::*;
use crate::metadata_command::MetadataCommandReplicaState;
use crate::node_runtime::pg_store::{
    command_log::PendingInstallationTransaction, PendingMetadataCommandSlotInsertError, PgStore,
    RemoteStreamPutSnapshotQuery, StagingWindowConfirmationError as Error,
    StagingWindowConfirmationRequest,
};
use crate::node_runtime::server::RemoteStreamPutSnapshotAuthority;
#[cfg(test)]
use crate::node_runtime::{
    pg_store::RemoteStreamPartSnapshotQuery, server::RemoteStreamPartSnapshotAuthority,
};
use crate::types::AdmittedRouteEffectFence;
use crate::{ExpectedStreamAppendState, NodeId, StoreError};
use std::time::Instant;

struct AbortInputs<'a> {
    store: &'a PgStore,
    node: NodeId,
    topology: &'a PgTopology,
    prefix: MetadataCommandReplicaState,
    expected: &'a ExpectedStreamAppendState,
    window: StagingWindowConfirmationRequest<'a>,
    target: AbortTarget,
}

#[derive(Clone, Copy)]
enum AbortTarget {
    Put,
    UploadPart,
}

impl AbortTarget {
    fn operation(self) -> &'static str {
        match self {
            Self::Put => "parked PUT abort installation exact retained command",
            Self::UploadPart => "parked UploadPart abort installation exact retained command",
        }
    }
}

struct CapturedParkedStreamAbort<'a> {
    inputs: AbortInputs<'a>,
    context: ContextualCommand,
}

pub(in crate::node_runtime::pg_store) struct ParkedStreamAbortInstallation<'a, 'inputs> {
    captured: &'a CapturedParkedStreamAbort<'inputs>,
    bounds: (Instant, AdmittedRouteEffectFence),
}

impl<'a> AbortInputs<'a> {
    fn command(&self) -> Result<MetadataCommandEnvelope, Error> {
        match self.target {
            AbortTarget::Put => self.window.stream_put_abort_command_in_transaction(
                self.store,
                self.node,
                self.prefix,
                self.expected,
            ),
            AbortTarget::UploadPart => self.window.stream_part_abort_command_in_transaction(
                self.store,
                self.node,
                self.prefix,
                self.expected,
            ),
        }
    }

    fn capture(self) -> Result<CapturedParkedStreamAbort<'a>, Error> {
        // A pending exact retry is not a settled read, but the applied
        // prefix, exact live owner and windows must still agree.
        let read = self
            .store
            .command_build_snapshot()
            .map_err(|e| Error::Window(e.to_string()))?;
        let command = self.command()?;
        let context = ContextualCommand {
            input: Input::Ordinary(command),
            topology: self.topology.clone(),
        };
        context
            .observe_pending_inventory_in_open_transaction(self.store, self.topology)
            .map_err(|e| Error::Window(e.to_string()))?;
        read.finish().map_err(|e| Error::Window(e.to_string()))?;
        Ok(CapturedParkedStreamAbort {
            inputs: self,
            context,
        })
    }
}

impl ParkedStreamAbortInstallation<'_, '_> {
    pub(in crate::node_runtime::pg_store) fn require_context(
        &self,
        transaction: &PendingInstallationTransaction<'_>,
        node: u32,
        topology: &PgTopology,
        context: &ContextualCommand,
    ) -> Result<(), StoreError> {
        let inputs = &self.captured.inputs;
        transaction.require_store(inputs.store)?;
        let invalid = || StoreError::RouteCapabilitySubjectMismatch {
            operation: inputs.target.operation(),
        };
        if !std::ptr::eq(context, &self.captured.context)
            || node != inputs.node.as_u32()
            || topology != inputs.topology
        {
            return Err(invalid());
        }
        let Input::Ordinary(command) = &context.input else {
            return Err(invalid());
        };
        // Route/operation bounds are checked before rederivation and again by
        // the generic slot installer at the final SQL effect.
        let (deadline, fence) = self.bounds;
        fence.require_valid_for(command.id().cluster_epoch())?;
        if Instant::now() >= deadline {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "parked stream abort installation original cutoff",
            });
        }
        if inputs.command().map_err(|_| invalid())? != *command {
            return Err(invalid());
        }
        Ok(())
    }
}

impl CapturedParkedStreamAbort<'_> {
    fn install(
        &self,
        bounds: (Instant, AdmittedRouteEffectFence),
    ) -> Result<(Vec<u8>, u64), PendingMetadataCommandSlotInsertError> {
        let encoded = self.context.encode_command().map_err(|_| {
            PendingMetadataCommandSlotInsertError::definitive(
                StoreError::RouteCapabilitySubjectMismatch {
                    operation: "encode exact parked stream abort command",
                },
            )
        })?;
        let (deadline, fence) = bounds;
        self.inputs
            .store
            .try_insert_complete_pending_with_direct_proof(
                self.inputs.node.as_u32(),
                &encoded,
                self.inputs.topology,
                fence,
                Some(deadline),
                Some(DirectInstallationCheck::ParkedStreamAbort(
                    &ParkedStreamAbortInstallation {
                        captured: self,
                        bounds,
                    },
                )),
            )?;
        Ok((encoded.bytes().to_vec(), encoded.checksum_crc64()))
    }
}

impl RemoteStreamPutSnapshotQuery<'_> {
    /// The admitted receiver supplies the exact operation bytes and retains the
    /// current-primary section across preparation and the pending transaction.
    /// There is no independently supplied command or timestamp to authenticate.
    pub(in crate::node_runtime) fn install_parked_put_abort(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPutSnapshotAuthority<'_, '_>,
        bytes: &[u8],
    ) -> Result<(Vec<u8>, u64), Error> {
        authority.require_parked_abort_installation(pg, self, bytes)?;
        let window = self.validated_window(pg, authority)?;
        let captured = AbortInputs {
            store: pg,
            node: self.route().node,
            topology: self.topology(),
            prefix: self.prefix(),
            expected: self.expected(),
            window,
            target: AbortTarget::Put,
        }
        .capture()?;
        let command = captured
            .context
            .encode_command()
            .map_err(|e| Error::Window(e.to_string()))?;
        authority.bind_parked_abort_command(pg, self, bytes, command.command_sha256())?;
        let bounds = authority.require_parked_abort_installation(pg, self, bytes)?;
        captured
            .install(bounds)
            .map_err(|e| Error::Store(e.into_source()))
    }
}

#[cfg(test)]
impl RemoteStreamPartSnapshotQuery<'_> {
    pub(in crate::node_runtime) fn install_parked_part_abort(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPartSnapshotAuthority<'_, '_>,
        bytes: &[u8],
    ) -> Result<(Vec<u8>, u64), Error> {
        authority.require_parked_abort_installation(pg, self, bytes)?;
        let captured = AbortInputs {
            store: pg,
            node: self.route().node,
            topology: self.topology(),
            prefix: self.prefix(),
            expected: self.expected(),
            window: self.validated_window(pg, authority)?,
            target: AbortTarget::UploadPart,
        }
        .capture()?;
        let command = captured
            .context
            .encode_command()
            .map_err(|e| Error::Window(e.to_string()))?;
        authority.bind_parked_abort_command(pg, self, bytes, command.command_sha256())?;
        let bounds = authority.require_parked_abort_installation(pg, self, bytes)?;
        captured
            .install(bounds)
            .map_err(|e| Error::Store(e.into_source()))
    }
}

#[cfg(test)]
impl<'a> StagingWindowConfirmationRequest<'a> {
    pub(in crate::node_runtime::pg_store) fn test_install_parked_put_abort(
        self,
        pg: &'a PgStore,
        topology: &'a PgTopology,
        node: NodeId,
        prefix: MetadataCommandReplicaState,
        expected: &'a ExpectedStreamAppendState,
        after_capture: impl FnOnce(),
    ) -> Result<(Vec<u8>, u64), PendingMetadataCommandSlotInsertError> {
        self.test_install_parked_stream_abort(
            pg,
            (node, prefix, topology),
            expected,
            AbortTarget::Put,
            after_capture,
        )
    }

    pub(in crate::node_runtime::pg_store) fn test_install_parked_part_abort(
        self,
        pg: &'a PgStore,
        topology: &'a PgTopology,
        node: NodeId,
        prefix: MetadataCommandReplicaState,
        expected: &'a ExpectedStreamAppendState,
        after_capture: impl FnOnce(),
    ) -> Result<(Vec<u8>, u64), PendingMetadataCommandSlotInsertError> {
        self.test_install_parked_stream_abort(
            pg,
            (node, prefix, topology),
            expected,
            AbortTarget::UploadPart,
            after_capture,
        )
    }

    fn test_install_parked_stream_abort(
        self,
        pg: &'a PgStore,
        (node, prefix, topology): (NodeId, MetadataCommandReplicaState, &'a PgTopology),
        expected: &'a ExpectedStreamAppendState,
        target: AbortTarget,
        after_capture: impl FnOnce(),
    ) -> Result<(Vec<u8>, u64), PendingMetadataCommandSlotInsertError> {
        let capture = AbortInputs {
            store: pg,
            node,
            topology,
            prefix,
            expected,
            window: self,
            target,
        }
        .capture()
        .unwrap_or_else(|error| panic!("{error}"));
        after_capture();
        capture.install((
            Instant::now() + std::time::Duration::from_secs(10),
            AdmittedRouteEffectFence::unbounded(prefix.cluster_epoch),
        ))
    }
}
