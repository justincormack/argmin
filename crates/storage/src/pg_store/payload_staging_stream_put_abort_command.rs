// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Exact ordinary abort construction for a retained stream. Read only:
//! the surrounding primary section and transaction must remain authoritative,
//! and the pending-slot transaction must repeat the same checks before effects.
use super::*;
use crate::metadata_command::{
    AbortStreamUploadCommand, MetadataCommandEnvelope, MetadataCommandLogIndex,
    MetadataCommandPayload,
};
use crate::node_runtime::traits::PgMetadataStore;

impl StagingWindowConfirmationRequest<'_> {
    pub(in crate::node_runtime::pg_store) fn stream_put_abort_command_in_transaction(
        &self,
        pg: &PgStore,
        node: NodeId,
        prefix: MetadataCommandReplicaState,
        expected: &crate::ExpectedStreamAppendState,
    ) -> Result<MetadataCommandEnvelope, StagingWindowConfirmationError> {
        let invalid = |why: &str| {
            StagingWindowConfirmationError::Window(format!("parked stream PUT abort: {why}"))
        };
        if pg.conn.is_autocommit() {
            return Err(invalid("requires the enclosing transaction"));
        }
        if self.subject.target != StagingTarget::StreamPut {
            return Err(invalid("requires a streamed PUT window"));
        }
        self.require_stream_put_snapshot_inputs(expected)?;
        self.stream_abort_command_in_transaction(pg, node, prefix, expected, invalid)
    }

    pub(in crate::node_runtime::pg_store) fn stream_part_abort_command_in_transaction(
        &self,
        pg: &PgStore,
        node: NodeId,
        prefix: MetadataCommandReplicaState,
        expected: &crate::ExpectedStreamAppendState,
    ) -> Result<MetadataCommandEnvelope, StagingWindowConfirmationError> {
        let invalid = |why: &str| {
            StagingWindowConfirmationError::Window(format!("parked UploadPart abort: {why}"))
        };
        if pg.conn.is_autocommit() {
            return Err(invalid("requires the enclosing transaction"));
        }
        self.require_stream_part_snapshot_inputs(expected)?;
        self.stream_abort_command_in_transaction(pg, node, prefix, expected, invalid)
    }

    fn stream_abort_command_in_transaction(
        &self,
        pg: &PgStore,
        node: NodeId,
        prefix: MetadataCommandReplicaState,
        expected: &crate::ExpectedStreamAppendState,
        invalid: impl Fn(&str) -> StagingWindowConfirmationError,
    ) -> Result<MetadataCommandEnvelope, StagingWindowConfirmationError> {
        let index = prefix
            .applied_log_index
            .checked_add(1)
            .and_then(MetadataCommandLogIndex::new)
            .ok_or_else(|| invalid("command index exhausted"))?;
        if pg.pg_id() != self.subject.object_pg.get()
            || prefix.cluster_epoch != self.window.participants.placement_epoch
            || pg.metadata_command_replica_state()? != prefix
            || pg.max_metadata_command_log_index(prefix.cluster_epoch)? != prefix.applied_log_index
        {
            return Err(StagingWindowConfirmationError::PrefixDisagreement);
        }
        sql::require_current_window(
            &pg.conn,
            self.subject,
            self.window,
            self.creation,
            self.topology,
        )
        .map_err(|error| invalid(&error.to_string()))?;
        if pg.stream_allocation_issuer(node)? != self.subject.issuer {
            return Err(invalid("issuer changed"));
        }
        let session = match expected {
            crate::ExpectedStreamAppendState::PutObject { .. } => {
                let owner = sql::load(&pg.conn, self.subject.object_pg, &self.subject.id.attempt)
                    .map_err(|error| invalid(&error.to_string()))?
                    .ok_or_else(|| invalid("owner missing"))?;
                preparation::validate_session(pg, &owner, expected)
                    .map_err(|error| invalid(&error.to_string()))?
            }
            crate::ExpectedStreamAppendState::UploadPart {
                session: captured, ..
            } => {
                // Cancellation does not require the enclosing upload to
                // remain available. The close validator checks the live
                // session, exact generation reservation and staged references.
                let session = pg
                    .get_stream_upload(&self.subject.id.attempt)
                    .map_err(|error| invalid(&error.to_string()))?;
                if !captured.has_same_append_authority(&session) {
                    return Err(invalid("session authority changed"));
                }
                session
            }
        };
        if session.next_segment_vid != self.window.start {
            return Err(invalid("allocator advanced past the parked cursor"));
        }
        let mut staged_segments = pg
            .list_stream_segments(&session.session_id)
            .map_err(|error| invalid(&error.to_string()))?;
        staged_segments.sort_by_key(|segment| segment.segment_index);
        let command = MetadataCommandEnvelope::new(
            MetadataCommandId::new(prefix.cluster_epoch, self.subject.object_pg, index),
            MetadataCommandPayload::AbortStreamUpload(Box::new(AbortStreamUploadCommand {
                bucket: session.bucket,
                key: session.key,
                session_id: session.session_id,
                staged_segments,
                stream_create_bucket_write_reservation: session.bucket_write_reservation,
            })),
        );
        // Use the same closure validator as apply: every selected reference,
        // the exact generation fence, and the obligations carried into cleanup.
        close::validate_in_open_transaction(pg, self.topology, &command)
            .map_err(|error| invalid(&error.to_string()))?;
        Ok(command)
    }
}
