// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Omitted/unfinished custody after completion, never physical deletion rights.
use super::*;

pub(super) fn require_cleanup_custody(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), MultipartTerminalError> {
    let MetadataCommandPayload::CommitMultipartObject(command) = envelope.payload() else {
        return Err(MultipartTerminalError::CommandBinding);
    };
    let object = &command.object;
    let high_water = pg.conn.query_row(
        "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        rusqlite::params![object.bucket, object.key], |row| row.get::<_, Option<u64>>(0),
    ).optional()?.flatten();
    let owners = sql::owners_for_upload(&pg.conn, PgId::new(pg.pg_id), &command.upload_id)?;
    let selected: BTreeSet<_> = command
        .parts
        .iter()
        .map(|part| (part.part_number, part.part_vid.get()))
        .collect();
    let mut attempts = BTreeSet::new();
    for owner in &owners {
        owner.validate(topology)?;
        let subject = &owner.subject;
        subject.require_generation_high_water(high_water)?;
        let StagingTarget::UploadPart {
            upload_id,
            upload_generation,
            part_number,
        } = &subject.target
        else {
            return Err(MultipartTerminalError::Owner);
        };
        if subject.bucket != object.bucket
            || subject.key != object.key
            || subject.bucket_incarnation
                != command
                    .bucket_write_reservation
                    .bucket_incarnation_generation
            || *upload_id != command.upload_id
            || *upload_generation != object.generation_id
            || !command_follows(subject.id.introduction, envelope.id())
            || owner
                .windows
                .iter()
                .any(|window| window.geometry.codec != object.encryption.payload_codec())
        {
            return Err(MultipartTerminalError::Owner);
        }
        if selected.contains(&(*part_number, subject.payload_generation.get())) {
            attempts.insert(subject.id.attempt.clone());
        } else if !matches!(
            owner.lifecycle,
            StagingLifecycle::Retiring(
                StagingRetirement::Unpublished | StagingRetirement::PublishedUnreferenced
            )
        ) || !owner.references.is_empty()
        {
            return Err(MultipartTerminalError::Owner);
        }
        if pg.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM stream_uploads WHERE session_id = ?1)
             OR EXISTS(SELECT 1 FROM stream_upload_segments WHERE session_id = ?1)
             OR EXISTS(SELECT 1 FROM object_generation_reservations WHERE reservation_id = ?1)",
            [&subject.id.attempt],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(MultipartTerminalError::Owner);
        }
    }
    let mut segments = BTreeMap::<_, Vec<_>>::new();
    for segment in &command.omitted_streaming_segments {
        segments
            .entry(segment.part_number)
            .or_default()
            .push(segment.clone());
    }
    let mut numbers: BTreeSet<_> = command.parts.iter().map(|part| part.part_number).collect();
    for part in &command.omitted_parts {
        if !numbers.insert(part.part_number) {
            return Err(MultipartTerminalError::Manifest);
        }
        let mut matching = owners.iter().filter(|owner| owner.subject.payload_generation == part.part_vid
            && matches!(owner.subject.target, StagingTarget::UploadPart { part_number, .. } if part_number == part.part_number));
        let owner = matching.next().ok_or(MultipartTerminalError::Owner)?;
        if matching.next().is_some() {
            return Err(MultipartTerminalError::Owner);
        }
        if !attempts.insert(owner.subject.id.attempt.clone()) {
            return Err(MultipartTerminalError::Owner);
        }
        part::require_unreferenced_manifest(
            owner,
            part,
            &segments.remove(&part.part_number).unwrap_or_default(),
            object.encryption.payload_codec(),
        )?;
    }
    if !segments.is_empty() {
        return Err(MultipartTerminalError::Manifest);
    }
    let mut streaming = BTreeMap::<_, Vec<_>>::new();
    for segment in &command.stream_upload_segments {
        streaming
            .entry(segment.session_id.clone())
            .or_default()
            .push(segment);
    }
    for session in &command.stream_uploads {
        let owner = owners
            .iter()
            .find(|owner| owner.subject.id.attempt == session.session_id)
            .ok_or(MultipartTerminalError::Owner)?;
        let StagingTarget::UploadPart { part_number, .. } = owner.subject.target else {
            return Err(MultipartTerminalError::Owner);
        };
        let encryption_subject = crate::types::ObjectEncryptionSubject::standard_object(
            owner.subject.bucket_incarnation,
            &object.bucket,
            &object.key,
            object.generation_id,
            &session.encryption,
        );
        if !attempts.insert(session.session_id.clone())
            || session.bucket != object.bucket
            || session.key != object.key
            || session.bucket_incarnation_generation != owner.subject.bucket_incarnation
            || session.target
                != (StreamUploadTarget::UploadPart {
                    upload_id: command.upload_id.clone(),
                    part_number,
                })
            || !encryption_subject
                .authorizes_multipart_terminal_encryption(&session.encryption, &object.encryption)
            || owner.lifecycle != StagingLifecycle::Retiring(StagingRetirement::Unpublished)
        {
            return Err(MultipartTerminalError::Owner);
        }
        let segments = streaming.remove(&session.session_id).unwrap_or_default();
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
    if !streaming.is_empty() {
        return Err(MultipartTerminalError::Manifest);
    }
    if pg.conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM multipart_parts WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM multipart_part_segments WHERE upload_id = ?1 AND version_id = ?2)
         OR EXISTS(SELECT 1 FROM stream_uploads WHERE upload_id = ?1)
         OR EXISTS(SELECT 1 FROM object_generation_reservations WHERE reservation_id = ?1)",
        rusqlite::params![
            command.upload_id,
            crate::MULTIPART_PART_SEGMENT_STAGING_VERSION_ID.to_u64() as i64
        ],
        |row| row.get::<_, bool>(0),
    )? {
        return Err(MultipartTerminalError::Owner);
    }
    Ok(())
}
