// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Untrusted description plus a closed, admitted read operation. Decoding cannot
//! mint a preparation, mutate a session or renew the confirmed prefix.
use super::*;
use crate::node_runtime::pg_store::{PgStore, StagingWindowConfirmationError as Error};
use crate::node_runtime::server::RemoteStreamPartSnapshotAuthority;
use crate::storage_rpc::{
    complete_settled_prefix::Request as Route, complete_stream_part_snapshot as wire,
    StorageRpcPayloadError,
};
use crate::types::AdmittedRouteEffectFence;
use std::time::Instant;

pub(in crate::node_runtime) struct RemoteStreamPartSnapshotQuery<'a> {
    bytes: &'a [u8],
    route: Route,
    topology: PgTopology,
    description: StagingWindowInspectionDescription,
    prefix: crate::metadata_command::MetadataCommandReplicaState,
    expected: crate::ExpectedStreamAppendState,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
}

impl<'a> RemoteStreamPartSnapshotQuery<'a> {
    pub(in crate::node_runtime) fn decode(
        bytes: &'a [u8],
        topology: &PgTopology,
    ) -> Result<Self, StorageRpcPayloadError> {
        let request = wire::decode_request(bytes)?;
        let route = request.window.route;
        let deadline = route.deadline.local_deadline();
        let cutoff = route.deadline.portable_wall_valid_until_ms;
        let wire_fence = AdmittedRouteEffectFence::bind_portable(route.epoch, cutoff, cutoff);
        if route.topology != crate::storage_rpc::complete_settled_prefix::topology_digest(topology)
        {
            return Err(StorageRpcPayloadError::InvalidResponseEnvelope(
                "stream UploadPart snapshot topology",
            ));
        }
        let invalid = |_| {
            StorageRpcPayloadError::InvalidResponseEnvelope(
                "stream UploadPart snapshot descriptor/cutoff",
            )
        };
        let description = StagingWindowInspectionDescription::decode(request.window.descriptor)
            .map_err(invalid)?;
        let (deadline, fence) = description
            .request(topology)
            .map_err(invalid)?
            .bind_deadline(route.pg, topology, route.epoch, deadline)
            .and_then(|(deadline, fence)| Ok((deadline, fence.intersect(wire_fence)?)))
            .map_err(|_| {
                StorageRpcPayloadError::InvalidResponseEnvelope(
                    "stream UploadPart snapshot descriptor/cutoff",
                )
            })?;
        Ok(Self {
            bytes,
            route,
            topology: topology.clone(),
            description,
            prefix: request.prefix,
            expected: crate::ExpectedStreamAppendState::UploadPart {
                session: request.session,
                upload: Box::new(request.upload),
                part_generation_id: request.part_generation,
            },
            deadline,
            fence,
        })
    }
    pub(in crate::node_runtime) fn route(&self) -> Route {
        self.route
    }
    pub(in crate::node_runtime::pg_store) fn prefix(
        &self,
    ) -> crate::metadata_command::MetadataCommandReplicaState {
        self.prefix
    }
    pub(in crate::node_runtime::pg_store) fn expected(&self) -> &crate::ExpectedStreamAppendState {
        &self.expected
    }
    pub(in crate::node_runtime::pg_store) fn topology(&self) -> &PgTopology {
        &self.topology
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(in crate::node_runtime) fn effect_fence(&self) -> AdmittedRouteEffectFence {
        self.fence
    }
    pub(in crate::node_runtime) fn require_valid(&self) -> Result<(), crate::StoreError> {
        self.fence.require_valid_for(self.route.epoch)?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis()
                >= self.route.deadline.portable_wall_valid_until_ms
        {
            return Err(crate::StoreError::OperationDeadlineExceeded {
                context: "remote stream UploadPart snapshot original cutoff",
            });
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn capture_response(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPartSnapshotAuthority<'_, '_>,
    ) -> Result<Vec<u8>, Error> {
        let window = self.validated_window(pg, authority)?;
        let read = window.inspect_primary(pg, self.route.node, self.route.epoch)?;
        if *read.prefix() != self.prefix {
            return Err(Error::PrefixDisagreement);
        }
        let snapshot = window.stream_part_finalize_snapshot(pg, self.route.node, &self.expected)?;
        let reply = wire::encode_response(self.bytes, &snapshot)
            .map_err(|e| Error::Window(e.to_string()))?;
        read.finish()?;
        authority.require_completed_capture(pg, self)?;
        Ok(reply)
    }
    pub(in crate::node_runtime) fn capture_contender_response(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPartSnapshotAuthority<'_, '_>,
    ) -> Result<Vec<u8>, Error> {
        authority.require_capture(pg, self)?;
        // Pending work prevents settled-prefix inspection. Validate the exact
        // waiting session, MPU, generation and window without refreshing it.
        let snapshot = pg
            .command_build_snapshot()
            .map_err(|e| Error::Window(e.to_string()))?;
        let window = self.description.request(&self.topology)?;
        window.stream_part_finalize_snapshot(pg, self.route.node, &self.expected)?;
        snapshot
            .finish()
            .map_err(|e| Error::Window(e.to_string()))?;
        // Both read snapshots remain under the same primary section and PG lock.
        let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
            self.route.pg,
            self.route.epoch,
            &self.topology,
        )
        .map_err(|e| Error::Window(e.to_string()))?
        .read_current_slot(pg, self.route.node)
        .map_err(|e| Error::Window(e.to_string()))?;
        let body = pending.encode_contender_response()?;
        let reply =
            crate::storage_rpc::complete_stream_part_contender::encode_response(self.bytes, &body)
                .map_err(|e| Error::Window(e.to_string()))?;
        authority.require_completed_capture(pg, self)?;
        Ok(reply)
    }
    /// Bounded cold-prefix preflight ran under the same held primary section.
    /// Reload mutable facts in the slot transaction without nesting a snapshot.
    pub(in crate::node_runtime::pg_store) fn installation_window(
        &self,
        transaction: &crate::node_runtime::pg_store::command_log::PendingInstallationTransaction<
            '_,
        >,
        authority: &RemoteStreamPartSnapshotAuthority<'_, '_>,
        bytes: &[u8],
    ) -> Result<StagingWindowConfirmationRequest<'_>, Error> {
        let pg = transaction.store();
        transaction.require_store(pg)?;
        authority.require_installation(pg, self, bytes)?;
        if pg.metadata_command_replica_state()? != self.prefix {
            return Err(Error::PrefixDisagreement);
        }
        self.description.request(&self.topology)
    }

    pub(in crate::node_runtime::pg_store) fn validated_window(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPartSnapshotAuthority<'_, '_>,
    ) -> Result<StagingWindowConfirmationRequest<'_>, Error> {
        let (deadline, fence) = authority.bounds(pg, self)?;
        let window = self.description.request(&self.topology)?;
        // Cold validation has the same cumulative work and immutable deadline
        // bounds as other complete-command reinspection paths.
        window.validate_reinspection_prefix(
            pg,
            self.route.node,
            self.route.epoch,
            deadline,
            fence,
        )?;
        authority.require_capture(pg, self)?;
        Ok(window)
    }
}
