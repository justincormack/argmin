// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Retained session/manifest command assembly, under the preparation snapshot.
use super::*;
use crate::metadata_command::{CommitDirectPutObjectCommand, ObjectPayloadReclaimCommand};

impl StagingWindowConfirmationRequest<'_> {
    pub(in crate::node_runtime::pg_store) fn stream_put_terminal_command(
        &self,
        pg: &PgStore,
        snapshot: &crate::StreamPutFinalizeStorageSnapshot,
        input: &crate::StreamPutCommitInput,
    ) -> Result<CommitDirectPutObjectCommand, StagingWindowConfirmationError> {
        let sequence = pg
            .next_object_write_sequence(self.subject.bucket.as_str(), self.subject.key.as_str())
            .map_err(|e| StagingWindowConfirmationError::Window(e.to_string()))?;
        self.assemble_stream_put_terminal(
            snapshot,
            input,
            sequence,
            crate::clock::current_time_millis(),
        )
    }

    /// Pure correspondence check shared by the authoritative builder and the
    /// owning reply decoder. Sequence/time originate at the admitted receiver;
    /// installation must additionally match its parked exact command identity.
    pub(in crate::node_runtime::pg_store) fn assemble_stream_put_terminal(
        &self,
        snapshot: &crate::StreamPutFinalizeStorageSnapshot,
        input: &crate::StreamPutCommitInput,
        write_sequence: u64,
        now: u64,
    ) -> Result<CommitDirectPutObjectCommand, StagingWindowConfirmationError> {
        let invalid = |why: &str| {
            StagingWindowConfirmationError::Window(format!("stream PUT terminal {why}"))
        };
        if self.subject.target != StagingTarget::StreamPut
            || snapshot.session.session_id != self.subject.id.attempt
            || snapshot.session.bucket != self.subject.bucket
            || snapshot.session.key != self.subject.key
            || snapshot.generation_id != self.subject.payload_generation
        {
            return Err(invalid("retained subject"));
        }
        if (input.versioning == crate::BucketVersioningState::Enabled) == input.version_id.is_null()
        {
            return Err(invalid("version selection"));
        }
        let subject = crate::ObjectEncryptionSubject::standard_object(
            self.subject.bucket_incarnation,
            &self.subject.bucket,
            &self.subject.key,
            self.subject.payload_generation,
            &snapshot.session.encryption,
        );
        if !subject.matches_committed_encryption(&input.encryption) {
            return Err(invalid("committed encryption binding"));
        }
        let size = snapshot
            .staging_segments
            .iter()
            .try_fold(0u64, |size, s| size.checked_add(s.size))
            .ok_or_else(|| invalid("size overflow"))?;
        let crc = snapshot
            .staging_segments
            .iter()
            .fold(checksum::crc64::checksum(&[]), |crc, s| {
                checksum::crc64::combine(crc, s.payload_crc64, s.size)
            });
        if crc != input.etag_crc64 {
            return Err(invalid("plaintext CRC64"));
        }
        for segment in &snapshot.staging_segments {
            let stored_size = self
                .window
                .geometry
                .codec
                .stored_size(segment.size)
                .ok_or_else(|| invalid("stored geometry"))?;
            segment
                .shard_integrity
                .as_ref()
                .ok_or_else(|| invalid("missing integrity witness"))?
                .validate(
                    crate::EcShape {
                        k: segment.ec_k,
                        m: segment.ec_m,
                    },
                    stored_size,
                    segment.segment_crc64,
                )
                .map_err(|e| invalid(&format!("integrity witness: {e}")))?;
        }
        let proof = snapshot
            .session
            .bucket_write_reservation
            .as_ref()
            .ok_or_else(|| invalid("creation reservation"))?
            .clone();
        let segments = snapshot
            .staging_segments
            .iter()
            .map(|s| crate::ObjectSegmentRecord {
                bucket: self.subject.bucket.clone(),
                key: self.subject.key.clone(),
                version_id: input.version_id,
                segment_index: s.segment_index,
                size: s.size,
                segment_crc64: s.segment_crc64,
                segment_okh: s.segment_okh,
                segment_vid: s.segment_vid,
                data_pg_id: s.data_pg_id,
                placement_cluster_epoch: s.placement_cluster_epoch,
                ec_k: s.ec_k,
                ec_m: s.ec_m,
                shard_integrity: s.shard_integrity.clone(),
            })
            .collect();
        let object = crate::PutLiveObjectReq {
            bucket: self.subject.bucket.clone(),
            key: self.subject.key.clone(),
            version_id: input.version_id,
            owner: input.owner.clone(),
            acl_grants: input.acl_grants.clone(),
            public_read: input.public_read,
            generation_id: self.subject.payload_generation,
            size,
            etag: crate::ObjectEtag::single_part(crc),
            ec: self.window.geometry.ec,
            layout: crate::ObjectLayout::Standard,
            tags: input.tags.clone(),
            metadata_blob: Some(input.metadata_blob.clone()),
            system_metadata_blob: Some(input.system_metadata_blob.clone()),
            object_lock: input.object_lock,
            encryption: input.encryption.clone(),
        };
        object.validate().map_err(|e| invalid(&e.to_string()))?;
        let stale_payload = if input.version_id.is_null() {
            snapshot.stale_payload.clone().map(|mut reclaim| {
                match &mut reclaim {
                    ObjectPayloadReclaimCommand::Segments(root) => root.created_at = now,
                    ObjectPayloadReclaimCommand::Multipart(root) => root.created_at = now,
                }
                reclaim
            })
        } else {
            None
        };
        if write_sequence == 0 {
            return Err(invalid("write sequence"));
        }
        Ok(CommitDirectPutObjectCommand {
            object,
            segments,
            generation_reservation_id: self.subject.id.attempt.clone(),
            write_sequence,
            last_modified_millis: now,
            stale_payload,
            bucket_write_reservation: proof,
        })
    }
}
