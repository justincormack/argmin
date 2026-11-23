// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only whole-upload abort custody inside the paired slot-removal
//! transaction. Exact applied identity and confirmed command-proof release are
//! supplied by the enclosing terminal holder, never inferred from missing rows.
use super::*;

pub(in super::super) fn require_abort_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), MultipartTerminalError> {
    if pg.conn.is_autocommit() {
        return Err(MultipartTerminalError::TransactionRequired);
    }
    let MetadataCommandPayload::AbortMultipartUpload(command) = envelope.payload() else {
        return Err(MultipartTerminalError::CommandBinding);
    };
    let proof = &command.bucket_write_reservation;
    let upload = &command.cleanup.upload;
    let pg_id = PgId::new(pg.pg_id);
    if !envelope.verify_checksum()
        || envelope.id().pg_id() != pg_id
        || topology.object_pg_for(&command.bucket, &command.key) != pg.pg_id
        || !envelope.bucket_write_reservation_subject_matches(proof)
        || !command.has_consistent_subject()
        || !matches!(
            upload.state,
            UploadState::InProgress | UploadState::Aborting
        )
    {
        return Err(MultipartTerminalError::CommandBinding);
    }
    let high_water = pg.conn.query_row(
        "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        rusqlite::params![upload.bucket, upload.key], |row| row.get::<_, Option<u64>>(0),
    ).optional()?.flatten();
    if high_water.is_none_or(|value| value < upload.object_generation_id.get()) {
        return Err(MultipartTerminalError::Owner);
    }
    let owners = sql::owners_for_upload(&pg.conn, pg_id, &upload.upload_id)?;
    for owner in &owners {
        validate_owner(
            owner,
            upload,
            envelope.id(),
            proof.bucket_incarnation_generation,
            topology,
            high_water,
        )?;
        if !matches!(
            owner.lifecycle,
            StagingLifecycle::Retiring(
                StagingRetirement::Unpublished | StagingRetirement::PublishedUnreferenced
            )
        ) || !owner.references.is_empty()
        {
            return Err(MultipartTerminalError::Owner);
        }
        let live: bool = pg.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM stream_uploads WHERE session_id = ?1)
             OR EXISTS(SELECT 1 FROM stream_upload_segments WHERE session_id = ?1)
             OR EXISTS(SELECT 1 FROM object_generation_reservations WHERE reservation_id = ?1)",
            [&owner.subject.id.attempt],
            |row| row.get(0),
        )?;
        if live {
            return Err(MultipartTerminalError::Owner);
        }
    }

    // Consume the complete partition, not just segments reachable from listed
    // part/session rows. Extra or duplicate subjects must fail closed too.
    let mut parts = std::collections::BTreeMap::<_, Vec<_>>::new();
    for segment in &command.cleanup.streaming_segments {
        parts
            .entry(segment.part_number)
            .or_default()
            .push(segment.clone());
    }
    let mut numbers = BTreeSet::new();
    let mut attempts = BTreeSet::new();
    for record in &command.cleanup.parts {
        if !numbers.insert(record.part_number) {
            return Err(MultipartTerminalError::Manifest);
        }
        let owner = sql::owner_for_part(&pg.conn, pg_id, &upload.bucket, &upload.key, record)?;
        validate_owner(
            &owner,
            upload,
            envelope.id(),
            proof.bucket_incarnation_generation,
            topology,
            high_water,
        )?;
        if !attempts.insert(owner.subject.id.attempt.clone()) {
            return Err(MultipartTerminalError::Owner);
        }
        part::require_unreferenced_manifest(
            &owner,
            record,
            &parts.remove(&record.part_number).unwrap_or_default(),
            upload.encryption.payload_codec(),
        )?;
    }
    if !parts.is_empty() {
        return Err(MultipartTerminalError::Manifest);
    }

    let mut sessions = std::collections::BTreeMap::<_, Vec<_>>::new();
    for segment in &command.cleanup.stream_upload_segments {
        sessions
            .entry(segment.session_id.clone())
            .or_default()
            .push(segment);
    }
    for session in &command.cleanup.stream_uploads {
        let owner = owners
            .iter()
            .find(|owner| owner.subject.id.attempt == session.session_id)
            .ok_or(MultipartTerminalError::Owner)?;
        let StagingTarget::UploadPart { part_number, .. } = owner.subject.target else {
            return Err(MultipartTerminalError::Owner);
        };
        if !attempts.insert(session.session_id.clone())
            || session.bucket != upload.bucket
            || session.key != upload.key
            || session.bucket_incarnation_generation != owner.subject.bucket_incarnation
            || session.target
                != (StreamUploadTarget::UploadPart {
                    upload_id: upload.upload_id.clone(),
                    part_number,
                })
            || session.encryption != upload.encryption
            || owner.lifecycle != StagingLifecycle::Retiring(StagingRetirement::Unpublished)
        {
            return Err(MultipartTerminalError::Owner);
        }
        let segments = sessions.remove(&session.session_id).unwrap_or_default();
        if owner.windows.len() != segments.len() + 1 {
            return Err(MultipartTerminalError::Manifest);
        }
        for (index, segment) in segments.iter().enumerate() {
            if segment.segment_index as usize != index {
                return Err(MultipartTerminalError::Manifest);
            }
            owner.selected_stream_reference(segment)?;
        }
    }
    if !sessions.is_empty() {
        return Err(MultipartTerminalError::Manifest);
    }
    let live: bool = pg.conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM multipart_parts WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM multipart_part_segments WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM stream_uploads WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM object_generation_reservations WHERE reservation_id = ?1)",
        [&upload.upload_id],
        |row| row.get(0),
    )?;
    if live {
        return Err(MultipartTerminalError::Owner);
    }
    Ok(())
}
