// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only custody check inside the exact slot-removal transaction. This is
//! not proof of application, bucket release, physical deletion or owner retirement.
//! The enclosing boundary authenticates Applied evidence and the complete slot.
use super::*;

#[path = "payload_staging_displaced_retirement.rs"]
mod displaced;

pub(in super::super) fn require_completion_displacement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), ObjectError> {
    if pg.conn.is_autocommit() {
        return Err(ObjectError::TransactionRequired);
    }
    let MetadataCommandPayload::CommitMultipartObject(command) = envelope.payload() else {
        return Err(ObjectError::CommandBinding);
    };
    if !envelope.verify_checksum()
        || envelope.id().pg_id().get() != pg.pg_id
        || topology.object_pg_for(&command.object.bucket, &command.object.key) != pg.pg_id
        || !envelope.bucket_write_reservation_subject_matches(&command.bucket_write_reservation)
    {
        return Err(ObjectError::CommandBinding);
    }
    if let Some(reclaim) = &command.stale_payload {
        displaced::require_displacement(pg, topology, envelope, reclaim)?;
    }
    Ok(())
}

/// Reclaim-root removal is not owner retirement. Exact application is checked
/// separately; the retained complete root manifest must still be covered after
/// its selected references have been removed.
pub(in super::super) fn require_reclaim_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), ObjectError> {
    if pg.conn.is_autocommit() {
        return Err(ObjectError::TransactionRequired);
    }
    let MetadataCommandPayload::DeleteObjectPayloadReclaim(command) = envelope.payload() else {
        return Err(ObjectError::CommandBinding);
    };
    if !envelope.verify_checksum()
        || envelope.id().pg_id().get() != pg.pg_id
        || topology.object_pg_for(&command.bucket, &command.key) != pg.pg_id
    {
        return Err(ObjectError::CommandBinding);
    }
    displaced::require_displacement(pg, topology, envelope, &command.payload)
}

pub(in super::super) fn require_direct_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), ObjectError> {
    if pg.conn.is_autocommit() {
        return Err(ObjectError::TransactionRequired);
    }
    let MetadataCommandPayload::CommitDirectPutObject(command) = envelope.payload() else {
        return Err(ObjectError::CommandBinding);
    };
    let target = match command.bucket_write_reservation.operation_kind.as_str() {
        PUT_OBJECT_DIRECT_COMMIT_BUCKET_WRITE_OPERATION_KIND => StagingTarget::DirectPut,
        PUT_OBJECT_STREAM_CREATE_BUCKET_WRITE_OPERATION_KIND => StagingTarget::StreamPut,
        _ => return Err(ObjectError::CommandBinding),
    };
    if !envelope.verify_checksum() || envelope.id().pg_id().get() != pg.pg_id {
        return Err(ObjectError::CommandBinding);
    }
    let owner = sql::load(
        &pg.conn,
        PgId::new(pg.pg_id),
        &command.generation_reservation_id,
    )?
    .ok_or(ObjectError::LiveResponsibility)?;
    owner.validate(topology)?;
    let subject = &owner.subject;
    let ResourceResponsibility::ReleaseDue(creation) = &owner.resources.creation else {
        return Err(ObjectError::LiveResponsibility);
    };
    let expected_windows = match target {
        StagingTarget::DirectPut if command.segments.len() == 1 => 1,
        StagingTarget::StreamPut => command.segments.len() + 1,
        _ => return Err(ObjectError::CommandBinding),
    };
    if subject.target != target
        || subject.bucket != command.object.bucket
        || subject.key != command.object.key
        || subject.payload_generation != command.object.generation_id
        || subject.object_pg != envelope.id().pg_id()
        || !command_follows(subject.id.introduction, envelope.id())
        || command.object.layout != ObjectLayout::Standard
        || owner.windows.len() != expected_windows
        || owner.windows.iter().any(|window| {
            window.geometry.ec != command.object.ec
                || window.geometry.codec != command.object.encryption.payload_codec()
        })
        || command
            .segments
            .iter()
            .try_fold(0_u64, |sum, segment| sum.checked_add(segment.size))
            != Some(command.object.size)
        || StagingBucketResource::capture(
            &command.bucket_write_reservation,
            PgId::new(topology.bucket_pg_for(&subject.bucket)),
        )
        .identity
            != creation.identity
    {
        return Err(ObjectError::CommandBinding);
    }
    let high_water = pg.conn.query_row(
        "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        rusqlite::params![subject.bucket, subject.key], |row| row.get::<_, Option<u64>>(0),
    ).optional()?.flatten();
    subject.require_generation_high_water(high_water)?;
    if let Some(reclaim) = &command.stale_payload {
        displaced::require_displacement(pg, topology, envelope, reclaim)?;
    }
    let mut expected = command
        .segments
        .iter()
        .enumerate()
        .map(|(index, segment)| owner.selected_object_reference(command, index, segment))
        .collect::<Result<Vec<_>, _>>()?;
    // An absence retry can follow another command's Object -> Reclaim ->
    // unreferenced transition. Never mistake that for loss of this owner: the
    // immutable window and exact release responsibilities must still survive.
    match owner.lifecycle {
        StagingLifecycle::Published => {}
        StagingLifecycle::Retiring(StagingRetirement::PublishedRetained) => {
            // Retirement can start while the selected Object reference is
            // still live; later displacement changes only its destination.
            if matches!(
                owner
                    .references
                    .first()
                    .map(|reference| &reference.destination),
                Some(StagingDestination::Reclaim { .. })
            ) {
                for reference in &mut expected {
                    reference.destination = StagingDestination::Reclaim {
                        generation: subject.payload_generation,
                        part_number: None,
                    };
                }
            }
        }
        StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced) => {
            // Structural validation requires no references in this state.
            return Ok(());
        }
        _ => return Err(ObjectError::LiveResponsibility),
    }
    if owner.references != expected {
        return Err(ObjectError::SelectedPrefix);
    }
    Ok(())
}

/// Deletion/marker terminal custody, not an assertion that the object must
/// still be absent or that a marker must still be current. Later commands may
/// legitimately change either; exact Applied evidence belongs to the enclosing
/// slot transaction. Any displaced payload must retain its independent owner.
pub(in super::super) fn require_deletion_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), ObjectError> {
    use crate::metadata_command::{DeleteObjectVersionMode, DeleteObjectVersionTarget};
    if pg.conn.is_autocommit() {
        return Err(ObjectError::TransactionRequired);
    }
    let (bucket, key, proof, reclaim) = match envelope.payload() {
        MetadataCommandPayload::DeleteObjectVersion(command) => {
            let reclaim = match &command.target {
                DeleteObjectVersionTarget::Live { payload, .. } => Some(payload),
                DeleteObjectVersionTarget::DeleteMarker { .. }
                    if command.mode == DeleteObjectVersionMode::Specific =>
                {
                    None
                }
                _ => return Err(ObjectError::CommandBinding),
            };
            (
                &command.bucket,
                &command.key,
                &command.bucket_write_reservation,
                reclaim,
            )
        }
        MetadataCommandPayload::InsertDeleteMarker(command) => (
            &command.bucket,
            &command.key,
            &command.bucket_write_reservation,
            command.stale_payload.as_ref(),
        ),
        _ => return Err(ObjectError::CommandBinding),
    };
    if !envelope.verify_checksum()
        || envelope.id().pg_id().get() != pg.pg_id
        || topology.object_pg_for(bucket, key) != pg.pg_id
        || proof.bucket_incarnation_generation == 0
        || !envelope.bucket_write_reservation_subject_matches(proof)
    {
        return Err(ObjectError::CommandBinding);
    }
    if let Some(reclaim) = reclaim {
        displaced::require_displacement(pg, topology, envelope, reclaim)?;
    }
    Ok(())
}
