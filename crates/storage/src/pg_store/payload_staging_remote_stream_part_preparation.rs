// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only terminal assembly is reachable only through admitted receiver
//! authority. Wire descriptions never allocate, install or release custody.
use super::*;
use crate::metadata_command::MetadataCommandLogIndex;
use crate::node_runtime::pg_store::{
    PgStore, RemoteStreamPartSnapshotQuery, StagingWindowConfirmationError as Error,
};
use crate::node_runtime::server::RemoteStreamPartSnapshotAuthority;
use crate::storage_rpc::{complete_stream_part_prepare as wire, StorageRpcPayloadError};

#[path = "payload_staging_remote_stream_part_installation.rs"]
mod installation;
pub(in crate::node_runtime::pg_store) use installation::RemoteStreamPartInstallation;

pub(in crate::node_runtime) struct RemoteStreamPartPreparationQuery<'a> {
    snapshot: RemoteStreamPartSnapshotQuery<'a>,
    request: wire::Request<'a>,
    bytes: &'a [u8],
}

#[cfg(test)]
impl ContextualCommand {
    pub(in crate::node_runtime::pg_store) fn test_cross_stream_part_terminal(
        self,
        field: &str,
    ) -> Self {
        let Input::Ordinary(command) = self.input else {
            unreachable!()
        };
        let mut payload = command.payload().clone();
        let MetadataCommandPayload::CommitStreamPart(part) = &mut payload else {
            unreachable!()
        };
        let mut id = command.id();
        match field {
            "timestamp" => part.part.last_modified += 1,
            "generation" => part.part.generation += 1,
            "key" => part.key = crate::tests::object_key("crossed-key"),
            "etag" => part.part.etag.push(0),
            "upload" => {
                part.upload.object_generation_id =
                    crate::GenerationId::new(part.upload.object_generation_id.get() + 1).unwrap();
            }
            "part" => part.part.part_number += 1,
            "proof" => part.bucket_write_reservation.owner_token.push('x'),
            "segment" => part.segments[0].segment_crc64 ^= 1,
            "index" => {
                id = MetadataCommandId::new(
                    id.cluster_epoch(),
                    id.pg_id(),
                    MetadataCommandLogIndex::new(id.log_index().get() + 1).unwrap(),
                )
            }
            _ => unreachable!(),
        }
        Self {
            input: Input::Ordinary(MetadataCommandEnvelope::new(id, payload)),
            topology: self.topology,
        }
    }
    pub(in crate::node_runtime::pg_store) fn test_remote_stream_part_terminal(
        &self,
    ) -> &crate::metadata_command::CommitStreamPartCommand {
        let Input::Ordinary(envelope) = &self.input else {
            panic!("ordinary terminal")
        };
        assert!(envelope.verify_checksum());
        let MetadataCommandPayload::CommitStreamPart(command) = envelope.payload() else {
            panic!("UploadPart terminal")
        };
        command
    }
}

impl<'a> RemoteStreamPartPreparationQuery<'a> {
    pub(in crate::node_runtime) fn decode(
        bytes: &'a [u8],
        topology: &PgTopology,
    ) -> Result<Self, StorageRpcPayloadError> {
        let request = wire::decode_request(bytes)?;
        let snapshot = RemoteStreamPartSnapshotQuery::decode(request.snapshot_request, topology)?;
        Ok(Self {
            snapshot,
            request,
            bytes,
        })
    }
    pub(in crate::node_runtime) fn snapshot_query(&self) -> &RemoteStreamPartSnapshotQuery<'a> {
        &self.snapshot
    }
    pub(in crate::node_runtime) fn capture_response(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPartSnapshotAuthority<'_, '_>,
    ) -> Result<Vec<u8>, Error> {
        let query = &self.snapshot;
        let route = query.route();
        let window = query.validated_window(pg, authority)?;
        let read = window.inspect_primary(pg, route.node, route.epoch)?;
        if *read.prefix() != query.prefix() {
            return Err(Error::PrefixDisagreement);
        }
        let snapshot = window.stream_part_finalize_snapshot(pg, route.node, query.expected())?;
        if wire::snapshot_digest(&snapshot).map_err(|e| Error::Window(e.to_string()))?
            != self.request.snapshot_sha256
        {
            return Err(Error::Window(
                "stream UploadPart terminal snapshot changed".into(),
            ));
        }
        let crate::StreamUploadTarget::UploadPart { part_number, .. } =
            snapshot.auth_snapshot.session.target
        else {
            unreachable!("validated UploadPart")
        };
        let input = crate::StreamPartFinalizeInput {
            upload_id: &snapshot.auth_snapshot.upload.upload_id,
            session_id: &snapshot.auth_snapshot.session.session_id,
            part_number,
            total_size: self.request.total_size,
            payload_crc64: self.request.payload_crc64,
        };
        let command = window.stream_part_terminal_command(
            &snapshot,
            &input,
            self.request.checksum.as_ref(),
            &self.request.proof,
            route.epoch,
        )?;
        let index = pg
            .max_metadata_command_log_index(route.epoch)?
            .checked_add(1)
            .and_then(MetadataCommandLogIndex::new)
            .ok_or_else(|| {
                Error::Window("stream UploadPart terminal command index exhausted".into())
            })?;
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(route.epoch, route.pg, index),
            MetadataCommandPayload::CommitStreamPart(Box::new(command)),
        );
        super::super::part::validate_in_open_transaction(pg, query.topology(), &command)
            .map_err(|e| Error::Window(e.to_string()))?;
        let context = ContextualCommand {
            input: Input::Ordinary(command),
            topology: query.topology().clone(),
        };
        context
            .observe_pending_inventory_in_open_transaction(pg, query.topology())
            .map_err(|e| Error::Window(e.to_string()))?;
        let encoded = context
            .encode_command()
            .map_err(|e| Error::Window(e.to_string()))?;
        let response = wire::encode_response(
            self.bytes,
            crate::storage_rpc::complete_applied::BorrowedRequest {
                node_id: route.node,
                epoch: route.epoch,
                pg_id: route.pg,
                checksum: encoded.checksum_crc64(),
                command: encoded.bytes(),
            },
        )
        .map_err(|e| Error::Window(e.to_string()))?;
        read.finish()?;
        authority.require_completed_capture(pg, query)?;
        authority.retain_prepared_command(pg, query, self.bytes, encoded.command_sha256())?;
        Ok(response)
    }
}
