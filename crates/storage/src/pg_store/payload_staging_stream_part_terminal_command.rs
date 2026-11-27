// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only assembly from retained UploadPart facts, not proof acquisition.
use super::*;
use crate::metadata_command::CommitStreamPartCommand;

impl StagingWindowConfirmationRequest<'_> {
    pub(in crate::node_runtime::pg_store) fn stream_part_terminal_command(
        &self,
        snapshot: &crate::StreamUploadPartStorageSnapshot,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
        proof: &BucketWriteReservationProof,
        epoch: ClusterEpoch,
    ) -> Result<CommitStreamPartCommand, StagingWindowConfirmationError> {
        let invalid = |why: &str| {
            StagingWindowConfirmationError::Window(format!("stream UploadPart terminal {why}"))
        };
        let StagingTarget::UploadPart {
            upload_id,
            part_number,
            ..
        } = &self.subject.target
        else {
            return Err(invalid("target"));
        };
        if input.upload_id != upload_id
            || input.session_id != &self.subject.id.attempt
            || input.part_number != *part_number
        {
            return Err(invalid("request subject"));
        }
        let resource = StagingBucketResource::capture(
            proof,
            PgId::new(self.topology.bucket_pg_for(&self.subject.bucket)),
        );
        resource
            .validate(
                self.subject,
                UPLOAD_PART_STREAM_FINALIZE_BUCKET_WRITE_OPERATION_KIND,
            )
            .map_err(|e| invalid(&e.to_string()))?;
        if proof.cluster_epoch != epoch {
            return Err(invalid("finalization epoch"));
        }
        let staged = &snapshot.auth_snapshot.staging_segments;
        let size = staged
            .iter()
            .try_fold(0u64, |n, s| n.checked_add(s.size))
            .ok_or_else(|| invalid("size overflow"))?;
        let crc = staged
            .iter()
            .fold(checksum::crc64::checksum(&[]), |crc, s| {
                checksum::crc64::combine(crc, s.payload_crc64, s.size)
            });
        if input.total_size != size {
            return Err(invalid("size"));
        }
        if input.payload_crc64 != crc {
            return Err(invalid("plaintext CRC64"));
        }
        let generation = snapshot
            .existing_part
            .as_ref()
            .map_or(Some(0), |p| p.generation.checked_add(1))
            .ok_or_else(|| invalid("part generation exhausted"))?;
        let ec = self.window.geometry.ec;
        let segments = staged
            .iter()
            .map(|s| crate::MultipartPartSegmentRecord {
                bucket: self.subject.bucket.clone(),
                key: self.subject.key.clone(),
                upload_id: upload_id.clone(),
                version_id: crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64(),
                part_number: *part_number,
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
        Ok(CommitStreamPartCommand {
            bucket: self.subject.bucket.clone(),
            key: self.subject.key.clone(),
            session_id: self.subject.id.attempt.clone(),
            upload: snapshot.auth_snapshot.upload.clone(),
            part: crate::MultipartPartRecord {
                upload_id: upload_id.clone(),
                part_number: *part_number,
                generation,
                size,
                payload_crc64: crc,
                etag: crc.to_be_bytes().to_vec(),
                etag_kind: crate::EtagKind::Crc64,
                part_vid: self.subject.payload_generation,
                placement_cluster_epoch: staged
                    .first()
                    .map_or(epoch, |s| s.placement_cluster_epoch),
                ec_k: ec.k,
                ec_m: ec.m,
                last_modified: crate::clock::current_time_millis(),
                checksum: checksum.cloned(),
            },
            segments,
            existing_part: snapshot.existing_part.clone(),
            displaced_segments: snapshot.displaced_segments.clone(),
            bucket_write_reservation: proof.clone(),
        })
    }
}
