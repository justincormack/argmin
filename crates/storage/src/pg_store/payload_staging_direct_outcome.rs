// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Response fields come from the retained command, not a later object lookup
//! or caller-selected DTO. The terminal owner authenticates this exact context.
use super::*;
use crate::metadata_command::ObjectPayloadReclaimCommand;
use crate::node_runtime::pg_store::CompleteTerminalHandoff;
use crate::{FinalizeDirectPutObjectOutcome, StoreError};

impl ContextualCommand {
    pub(in crate::node_runtime::pg_store) fn stream_part_outcome(
        &self,
        terminal: &CompleteTerminalHandoff<'_>,
    ) -> Result<crate::FinalizeStreamPartOutcome<()>, StoreError> {
        terminal.require_stream_part_result_context(self)?;
        let Input::Ordinary(envelope) = &self.input else {
            unreachable!("part publication requires an ordinary command")
        };
        let MetadataCommandPayload::CommitStreamPart(commit) = envelope.payload() else {
            unreachable!("part publication requires CommitStreamPart")
        };
        Ok(crate::FinalizeStreamPartOutcome {
            value: (),
            last_modified: commit.part.last_modified,
        })
    }

    pub(in crate::node_runtime::pg_store) fn stream_put_outcome(
        &self,
        terminal: &CompleteTerminalHandoff<'_>,
    ) -> Result<crate::FinalizeStreamPutOutcome<()>, StoreError> {
        terminal.require_stream_put_result_context(self)?;
        let Input::Ordinary(envelope) = &self.input else {
            unreachable!("StreamPutPublication requires an ordinary command")
        };
        let MetadataCommandPayload::CommitDirectPutObject(commit) = envelope.payload() else {
            unreachable!("StreamPutPublication requires CommitDirectPutObject")
        };
        // The coordinator's logical preparation value is deliberately not
        // manufactured here. All storage response fields come from this exact
        // committed command, never a replacement object or caller DTO.
        Ok(crate::FinalizeStreamPutOutcome {
            value: (),
            version_id: commit.object.version_id,
            encryption: commit.object.encryption.clone(),
            live_tags: commit.object.tags.clone(),
            live_size: commit.object.size,
            live_last_modified: commit.last_modified_millis,
            stale_generation_id: commit.stale_payload.as_ref().map(|payload| match payload {
                ObjectPayloadReclaimCommand::Segments(reclaim) => reclaim.generation_id,
                ObjectPayloadReclaimCommand::Multipart(reclaim) => reclaim.generation_id,
            }),
        })
    }

    pub(in crate::node_runtime::pg_store) fn direct_put_outcome(
        &self,
        terminal: &CompleteTerminalHandoff<'_>,
    ) -> Result<FinalizeDirectPutObjectOutcome, StoreError> {
        terminal.require_direct_result_context(self)?;
        let Input::Ordinary(envelope) = &self.input else {
            unreachable!("DirectPutPublication requires an ordinary command")
        };
        let MetadataCommandPayload::CommitDirectPutObject(commit) = envelope.payload() else {
            unreachable!("DirectPutPublication requires CommitDirectPutObject")
        };
        Ok(FinalizeDirectPutObjectOutcome {
            version_id: commit.object.version_id,
            encryption: commit.object.encryption.clone(),
            live_tags: commit.object.tags.clone(),
            live_size: commit.object.size,
            live_last_modified: commit.last_modified_millis,
            stale_generation_id: commit.stale_payload.as_ref().map(|payload| match payload {
                ObjectPayloadReclaimCommand::Segments(reclaim) => reclaim.generation_id,
                ObjectPayloadReclaimCommand::Multipart(reclaim) => reclaim.generation_id,
            }),
        })
    }
}
