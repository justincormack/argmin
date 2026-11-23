// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only part custody under the slot-removal transaction. Exact
//! application and confirmed release belong to the enclosing terminal holder.
//! Replacement transfers cleanup responsibility, never physical deletion rights.
use super::*;

pub(in super::super) fn require_first_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), PartError> {
    let MetadataCommandPayload::CommitStreamPart(command) = envelope.payload() else {
        return Err(PartError::CommandBinding);
    };
    if command.existing_part.is_some()
        || !command.displaced_segments.is_empty()
        || command.part.generation != 0
    {
        return Err(PartError::CommandBinding);
    }
    require_publication_retirement(pg, topology, envelope).map(|_| ())
}

pub(in super::super) fn require_replacement_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), PartError> {
    let current = require_publication_retirement(pg, topology, envelope)?;
    let MetadataCommandPayload::CommitStreamPart(command) = envelope.payload() else {
        unreachable!("validated publication")
    };
    let part = command
        .existing_part
        .as_ref()
        .ok_or(PartError::CommandBinding)?;
    if part.generation.checked_add(1) != Some(command.part.generation) {
        return Err(PartError::CommandBinding);
    }
    // Resolve by exact logical identity even when there are no selected shards.
    // Absence is not successful cleanup: this terminal cannot retire the owner.
    let old = sql::owner_for_part(
        &pg.conn,
        PgId::new(pg.pg_id),
        &command.bucket,
        &command.key,
        part,
    )?;
    old.validate(topology)?;
    if old.subject.id == current.subject.id
        || old.subject.payload_generation == current.subject.payload_generation
        || old.subject.bucket != current.subject.bucket
        || old.subject.key != current.subject.key
        || old.subject.bucket_incarnation != current.subject.bucket_incarnation
        || old.subject.target != current.subject.target
        || old.subject.payload_generation != part.part_vid
        || old.lifecycle != StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced)
        || !old.references.is_empty()
    {
        return Err(PartError::DisplacedOwner);
    }
    validate_generation_fence(pg, &old)?;
    require_unreferenced_manifest(
        &old,
        part,
        &command.displaced_segments,
        command.upload.encryption.payload_codec(),
    )
}

/// Exact immutable manifest after replacement or whole-upload abort. Reference
/// removal never permits dropping the selected windows or their unused tail.
pub(in super::super) fn require_unreferenced_manifest(
    owner: &StagingOwnerRecord,
    part: &MultipartPartRecord,
    segments: &[MultipartPartSegmentRecord],
    codec: crate::SegmentPayloadCodec,
) -> Result<(), PartError> {
    if owner.lifecycle != StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced)
        || !owner.references.is_empty()
    {
        return Err(PartError::DisplacedOwner);
    }
    require_part_geometry(owner, part, segments, codec)?;
    require_segments(owner, segments, codec)
}

fn require_publication_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<StagingOwnerRecord, PartError> {
    if pg.conn.is_autocommit() {
        return Err(PartError::TransactionRequired);
    }
    let MetadataCommandPayload::CommitStreamPart(command) = envelope.payload() else {
        return Err(PartError::CommandBinding);
    };
    if !envelope.verify_checksum()
        || envelope.id().pg_id().get() != pg.pg_id
        || !envelope.bucket_write_reservation_subject_matches(&command.bucket_write_reservation)
    {
        return Err(PartError::CommandBinding);
    }
    let owner = sql::load(&pg.conn, PgId::new(pg.pg_id), &command.session_id)?
        .ok_or(PartError::LiveResponsibility)?;
    owner.validate(topology)?;
    let subject = &owner.subject;
    let ResourceResponsibility::ReleaseDue(finalization) = &owner.resources.finalization else {
        return Err(PartError::LiveResponsibility);
    };
    if subject.bucket != command.bucket
        || subject.key != command.key
        || subject.bucket_incarnation
            != command
                .bucket_write_reservation
                .bucket_incarnation_generation
        || subject.payload_generation != command.part.part_vid
        || !matches!(&subject.target, StagingTarget::UploadPart { upload_id, upload_generation, part_number }
            if *upload_id == command.upload.upload_id && *upload_generation == command.upload.object_generation_id
                && *part_number == command.part.part_number)
        || !command_follows(subject.id.introduction, envelope.id())
        || StagingBucketResource::capture(
            &command.bucket_write_reservation,
            PgId::new(topology.bucket_pg_for(&command.bucket)),
        )
        .identity
            != finalization.identity
        || !matches!(
            owner.lifecycle,
            StagingLifecycle::Published
                | StagingLifecycle::Retiring(
                    StagingRetirement::PublishedRetained | StagingRetirement::PublishedUnreferenced
                )
        )
    {
        return Err(PartError::CommandBinding);
    }
    validate_generation_fence(pg, &owner)?;
    require_part_geometry(
        &owner,
        &command.part,
        &command.segments,
        command.upload.encryption.payload_codec(),
    )?;
    // Part -> Object -> Reclaim -> unreferenced is legal after publication.
    // Structural validation binds the current destination, while this check
    // retains the original immutable selected-manifest identity throughout.
    require_published_manifest(&owner, command)?;
    Ok(owner)
}

/// Bind an already structurally validated terminal owner to the authenticated
/// finalizer, independently of later destination transfers or reference removal.
pub(in super::super) fn require_published_manifest(
    owner: &StagingOwnerRecord,
    source: &CommitStreamPartCommand,
) -> Result<(), PartError> {
    require_segments(
        owner,
        &source.segments,
        source.upload.encryption.payload_codec(),
    )
}

fn require_part_geometry(
    owner: &StagingOwnerRecord,
    part: &MultipartPartRecord,
    segments: &[MultipartPartSegmentRecord],
    codec: crate::SegmentPayloadCodec,
) -> Result<(), PartError> {
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &owner.subject.target
    else {
        return Err(PartError::CommandBinding);
    };
    let ResourceResponsibility::ReleaseDue(finalization) = &owner.resources.finalization else {
        return Err(PartError::LiveResponsibility);
    };
    if part.upload_id != *upload_id
        || part.part_number != *part_number
        || part.part_vid != owner.subject.payload_generation
        || owner.windows.iter().any(|window| {
            window.geometry.ec
                != (EcShape {
                    k: part.ec_k,
                    m: part.ec_m,
                })
                || window.geometry.codec != codec
        })
        || segments
            .iter()
            .try_fold(0_u64, |size, segment| size.checked_add(segment.size))
            != Some(part.size)
        || part.placement_cluster_epoch
            != segments
                .first()
                .map_or(finalization.identity.cluster_epoch, |segment| {
                    segment.placement_cluster_epoch
                })
    {
        return Err(PartError::DisplacedOwner);
    }
    Ok(())
}

fn require_segments(
    owner: &StagingOwnerRecord,
    segments: &[MultipartPartSegmentRecord],
    codec: crate::SegmentPayloadCodec,
) -> Result<(), PartError> {
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &owner.subject.target
    else {
        return Err(PartError::CommandBinding);
    };
    if owner.windows.len() != segments.len() + 1 {
        return Err(PartError::SelectedPrefix);
    }
    for (index, segment) in segments.iter().enumerate() {
        let window = &owner.windows[index];
        if segment.bucket != owner.subject.bucket
            || segment.key != owner.subject.key
            || segment.upload_id != *upload_id
            || segment.part_number != *part_number
            || segment.version_id != MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64()
            || segment.segment_index as usize != index
            || segment.segment_okh != window.segment_hash
            || segment.segment_vid != window.start
            || segment.size > window.geometry.logical_bound
            || segment.data_pg_id != window.participants.data_pg.get()
            || segment.placement_cluster_epoch != window.participants.placement_epoch
            || segment.ec_k != window.geometry.ec.k
            || segment.ec_m != window.geometry.ec.m
            || window.geometry.codec != codec
        {
            return Err(PartError::SelectedPrefix);
        }
        if let Some(reference) = owner.references.get(index) {
            if reference.window_index != segment.segment_index
                || reference.segment_hash != segment.segment_okh
                || reference.physical_vid != segment.segment_vid
                || reference.logical_size != segment.size
                || Some(reference.stored_size) != window.geometry.codec.stored_size(segment.size)
            {
                return Err(PartError::SelectedPrefix);
            }
        }
    }
    Ok(())
}
