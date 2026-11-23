// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! A descriptive terminal request can only execute through the admitted owner.
//! Its exact snapshot is reloaded before generating timestamps or command IDs.
use super::*;
use crate::metadata_command::MetadataCommandLogIndex;
use crate::node_runtime::pg_store::{
    PgStore, RemoteStreamPutSnapshotQuery, StagingWindowConfirmationError as Error,
};
use crate::node_runtime::server::RemoteStreamPutSnapshotAuthority;
use crate::storage_rpc::{complete_stream_put_prepare as wire, StorageRpcPayloadError};

#[path = "payload_staging_remote_stream_put_installation.rs"]
mod installation;
pub(in crate::node_runtime::pg_store) use installation::RemoteStreamPutInstallation;

pub(in crate::node_runtime) struct RemoteStreamPutPreparationQuery<'a> {
    snapshot: RemoteStreamPutSnapshotQuery<'a>,
    request: wire::Request<'a>,
    bytes: &'a [u8],
}

#[cfg(test)]
impl ContextualCommand {
    pub(in crate::node_runtime::pg_store) fn assert_remote_stream_put_terminal_for_test(
        &self,
        snapshot: &crate::StreamPutFinalizeStorageSnapshot,
        input: &crate::StreamPutCommitInput,
        times: std::ops::RangeInclusive<u64>,
    ) {
        let Input::Ordinary(envelope) = &self.input else {
            panic!("ordinary stream terminal")
        };
        let MetadataCommandPayload::CommitDirectPutObject(command) = envelope.payload() else {
            panic!("stream terminal")
        };
        assert!(envelope.verify_checksum());
        assert_eq!(command.object.bucket, snapshot.session.bucket);
        assert_eq!(command.object.key, snapshot.session.key);
        assert_eq!(command.object.generation_id, snapshot.generation_id);
        assert_eq!(
            command.generation_reservation_id,
            snapshot.session.session_id
        );
        assert_eq!(
            Some(&command.bucket_write_reservation),
            snapshot.session.bucket_write_reservation.as_ref()
        );
        assert_eq!(
            command.object.size,
            snapshot
                .staging_segments
                .iter()
                .map(|s| s.size)
                .sum::<u64>()
        );
        assert_eq!(command.object.version_id, input.version_id);
        assert_eq!(command.object.owner, input.owner);
        assert_eq!(command.object.acl_grants, input.acl_grants);
        assert_eq!(command.object.public_read, input.public_read);
        assert_eq!(command.object.encryption, input.encryption);
        assert_eq!(
            command.object.etag,
            crate::ObjectEtag::single_part(input.etag_crc64)
        );
        assert_eq!(command.object.tags, input.tags);
        assert_eq!(
            command.object.metadata_blob.as_ref(),
            Some(&input.metadata_blob)
        );
        assert_eq!(
            command.object.system_metadata_blob.as_ref(),
            Some(&input.system_metadata_blob)
        );
        assert_eq!(command.object.object_lock, input.object_lock);
        assert_eq!(command.write_sequence, 1);
        assert!(times.contains(&command.last_modified_millis));
        assert!(command.stale_payload.is_none());
        assert_eq!(command.segments.len(), snapshot.staging_segments.len());
        for (actual, source) in command.segments.iter().zip(&snapshot.staging_segments) {
            assert_eq!(actual.bucket, snapshot.session.bucket);
            assert_eq!(actual.key, snapshot.session.key);
            assert_eq!(actual.version_id, input.version_id);
            assert_eq!(actual.segment_index, source.segment_index);
            assert_eq!(actual.segment_vid, source.segment_vid);
            assert_eq!(actual.segment_okh, source.segment_okh);
            assert_eq!(actual.size, source.size);
            assert_eq!(actual.segment_crc64, source.segment_crc64);
            assert_eq!(
                actual.placement_cluster_epoch,
                source.placement_cluster_epoch
            );
            assert_eq!(actual.data_pg_id, source.data_pg_id);
            assert_eq!((actual.ec_k, actual.ec_m), (source.ec_k, source.ec_m));
            assert_eq!(actual.shard_integrity, source.shard_integrity);
        }
    }
}

impl<'a> RemoteStreamPutPreparationQuery<'a> {
    pub(in crate::node_runtime) fn decode(
        bytes: &'a [u8],
        topology: &PgTopology,
    ) -> Result<Self, StorageRpcPayloadError> {
        let request = wire::decode_request(bytes)?;
        let snapshot = RemoteStreamPutSnapshotQuery::decode(request.snapshot_request, topology)?;
        Ok(Self {
            snapshot,
            request,
            bytes,
        })
    }
    pub(in crate::node_runtime) fn snapshot_query(&self) -> &RemoteStreamPutSnapshotQuery<'a> {
        &self.snapshot
    }
    pub(in crate::node_runtime) fn capture_response(
        &self,
        pg: &PgStore,
        authority: &RemoteStreamPutSnapshotAuthority<'_, '_>,
    ) -> Result<Vec<u8>, Error> {
        let query = &self.snapshot;
        let route = query.route();
        let window = query.validated_window(pg, authority)?;
        let read = window.inspect_primary(pg, route.node, route.epoch)?;
        if *read.prefix() != query.prefix() {
            return Err(Error::PrefixDisagreement);
        }
        let snapshot = window.stream_put_finalize_snapshot(pg, route.node, query.expected())?;
        if wire::snapshot_digest(&snapshot).map_err(|e| Error::Window(e.to_string()))?
            != self.request.snapshot_sha256
        {
            return Err(Error::Window("stream PUT terminal snapshot changed".into()));
        }
        // Includes plaintext CRC, integrity witnesses, geometry and provisional
        // lineage. Cryptographic subject evidence remains the consuming sender's
        // responsibility; decoded bytes cannot prove an AEAD operation occurred.
        let command = window.stream_put_terminal_command(pg, &snapshot, &self.request.commit)?;
        let index = pg
            .max_metadata_command_log_index(route.epoch)?
            .checked_add(1)
            .and_then(MetadataCommandLogIndex::new)
            .ok_or_else(|| Error::Window("stream PUT terminal command index exhausted".into()))?;
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(route.epoch, route.pg, index),
            MetadataCommandPayload::CommitDirectPutObject(Box::new(command)),
        );
        super::super::object::validate_in_open_transaction(pg, query.topology(), &command)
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
