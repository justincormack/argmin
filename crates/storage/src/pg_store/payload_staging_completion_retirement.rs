// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only completion custody in the existing slot-removal transaction.
//! Applied identity and command-proof release belong to the enclosing holder.
use super::*;
use std::collections::BTreeMap;

#[path = "payload_staging_completion_cleanup_retirement.rs"]
mod cleanup;

pub(in super::super) fn require_completion_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), MultipartTerminalError> {
    require_selected_custody(pg, topology, envelope)?;
    cleanup::require_cleanup_custody(pg, topology, envelope)?;
    object::require_completion_displacement(pg, topology, envelope)?;
    Ok(())
}

pub(in super::super) fn require_selected_custody(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), MultipartTerminalError> {
    if pg.conn.is_autocommit() {
        return Err(MultipartTerminalError::TransactionRequired);
    }
    let MetadataCommandPayload::CommitMultipartObject(command) = envelope.payload() else {
        return Err(MultipartTerminalError::CommandBinding);
    };
    let object = &command.object;
    if !envelope.verify_checksum()
        || envelope.id().pg_id().get() != pg.pg_id
        || topology.object_pg_for(&object.bucket, &object.key) != pg.pg_id
        || !envelope.bucket_write_reservation_subject_matches(&command.bucket_write_reservation)
        || command.parts.is_empty()
        || command.parts.len() > 10_000
        || object.layout.parts_count() != Some(command.parts.len() as u32)
        || object.ec != (EcShape { k: 0, m: 0 })
        || command
            .parts
            .windows(2)
            .any(|parts| parts[0].part_number >= parts[1].part_number)
        || command
            .parts
            .iter()
            .try_fold(0_u64, |size, part| size.checked_add(part.size))
            != Some(object.size)
    {
        return Err(MultipartTerminalError::CommandBinding);
    }
    let high_water = pg.conn.query_row(
        "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        rusqlite::params![object.bucket, object.key], |row| row.get::<_, Option<u64>>(0),
    ).optional()?.flatten();
    if high_water.is_none_or(|value| value < object.generation_id.get()) {
        return Err(MultipartTerminalError::Owner);
    }
    let owners = sql::owners_for_upload(&pg.conn, PgId::new(pg.pg_id), &command.upload_id)?;
    if pg.conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM multipart_parts WHERE upload_id = ?1)",
        [&command.upload_id],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(MultipartTerminalError::Owner);
    }
    let mut selected = BTreeMap::<_, Vec<_>>::new();
    // Completion, displacement and reclaim completion transfer all selected
    // parts atomically. Empty retained parts have no destination row, so their
    // lifecycle permits Object or Reclaim, but never early unreferencing.
    let mut possible_destinations = 0b111_u8;
    for segment in &command.selected_streaming_segments {
        selected
            .entry(segment.part_number)
            .or_default()
            .push(segment);
    }
    for part in &command.parts {
        let mut matching = owners.iter().filter(|owner| {
            owner.subject.payload_generation == part.part_vid
                && matches!(owner.subject.target,
                StagingTarget::UploadPart { part_number, .. } if part_number == part.part_number)
        });
        let owner = matching.next().ok_or(MultipartTerminalError::Owner)?;
        if matching.next().is_some() {
            return Err(MultipartTerminalError::Owner);
        }
        owner.validate(topology)?;
        owner.subject.require_generation_high_water(high_water)?;
        let subject = &owner.subject;
        let ResourceResponsibility::ReleaseDue(finalization) = &owner.resources.finalization else {
            return Err(MultipartTerminalError::Owner);
        };
        let segments = selected.remove(&part.part_number).unwrap_or_default();
        let ec = EcShape {
            k: part.ec_k,
            m: part.ec_m,
        };
        let codec = object.encryption.payload_codec();
        if subject.bucket != object.bucket
            || subject.key != object.key
            || subject.bucket_incarnation
                != command
                    .bucket_write_reservation
                    .bucket_incarnation_generation
            || !command_follows(subject.id.introduction, envelope.id())
            || !matches!(&subject.target, StagingTarget::UploadPart { upload_id, upload_generation, .. }
                if *upload_id == command.upload_id && *upload_generation == object.generation_id)
            || part.bucket != object.bucket
            || part.key != object.key
            || part.version_id != object.version_id
            || part.data_pg_id
                != topology
                    .object_generation_multipart_part_data_pg(
                        &object.bucket,
                        &object.key,
                        object.generation_id,
                        part.part_number,
                    )
                    .get()
            || part.placement_cluster_epoch
                != segments
                    .first()
                    .map_or(finalization.identity.cluster_epoch, |segment| {
                        segment.placement_cluster_epoch
                    })
            || segments
                .iter()
                .try_fold(0_u64, |size, segment| size.checked_add(segment.size))
                != Some(part.size)
            || owner.windows.len() != segments.len() + 1
            || owner
                .windows
                .iter()
                .any(|window| window.geometry.ec != ec || window.geometry.codec != codec)
        {
            return Err(MultipartTerminalError::Manifest);
        }
        let destination = match owner.lifecycle {
            StagingLifecycle::Published => StagingDestination::Object {
                generation: object.generation_id,
                part_number: Some(part.part_number),
            },
            StagingLifecycle::Retiring(StagingRetirement::PublishedRetained) => {
                if matches!(
                    owner.references.first().map(|r| &r.destination),
                    Some(StagingDestination::Reclaim { .. })
                ) {
                    StagingDestination::Reclaim {
                        generation: object.generation_id,
                        part_number: Some(part.part_number),
                    }
                } else {
                    StagingDestination::Object {
                        generation: object.generation_id,
                        part_number: Some(part.part_number),
                    }
                }
            }
            StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced) => {
                StagingDestination::Object {
                    generation: object.generation_id,
                    part_number: Some(part.part_number),
                }
            }
            _ => return Err(MultipartTerminalError::Owner),
        };
        possible_destinations &= match owner.lifecycle {
            StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced) => 0b100,
            StagingLifecycle::Retiring(StagingRetirement::PublishedRetained)
                if owner.references.is_empty() =>
            {
                0b011
            }
            _ if matches!(destination, StagingDestination::Reclaim { .. }) => 0b010,
            _ => 0b001,
        };
        if possible_destinations == 0 {
            return Err(MultipartTerminalError::Owner);
        }
        let mut expected = Vec::with_capacity(segments.len());
        for (index, segment) in segments.iter().enumerate() {
            let window = &owner.windows[index];
            let stored_size = codec
                .stored_size(segment.size)
                .ok_or(MultipartTerminalError::Manifest)?;
            if segment.bucket != object.bucket
                || segment.key != object.key
                || segment.upload_id != command.upload_id
                || segment.version_id != object.version_id.to_u64()
                || segment.segment_index as usize != index
                || segment.segment_okh != window.segment_hash
                || segment.segment_vid != window.start
                || segment.size > window.geometry.logical_bound
                || segment.data_pg_id != window.participants.data_pg.get()
                || segment.placement_cluster_epoch != window.participants.placement_epoch
                || segment.ec_k != ec.k
                || segment.ec_m != ec.m
                || validate_segment_shard_integrity_for_profile(
                    object.encryption.payload_profile(),
                    segment.shard_integrity.as_ref(),
                    ec,
                    stored_size,
                    segment.segment_crc64,
                )
                .is_err()
            {
                return Err(MultipartTerminalError::Manifest);
            }
            expected.push(StagingReference {
                window_index: segment.segment_index,
                segment_hash: segment.segment_okh,
                physical_vid: segment.segment_vid,
                logical_size: segment.size,
                stored_size,
                destination: destination.clone(),
            });
        }
        if owner.lifecycle != StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced)
            && owner.references != expected
        {
            return Err(MultipartTerminalError::Owner);
        }
    }
    if !selected.is_empty() {
        return Err(MultipartTerminalError::Manifest);
    }
    Ok(())
}
