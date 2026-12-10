// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Ordinary unpublished release/abort transaction component. Not yet called by
//! production dispatch: owner introduction, mandatory command descriptors and
//! the remaining terminal/custody transitions must activate together.
//!
//! This closes allocation and retains cleanup responsibility, not deletion
//! authority or a cleanup receipt. The enclosing acceptance boundary handles
//! exact already-applied commands; an absent session/reservation or terminal
//! owner alone cannot certify replay of an arbitrary command. Finalization
//! abandonment (with its separate proof) is a different transition.

use super::*;
use crate::metadata_command::{
    AbortStreamUploadCommand, MetadataCommandEnvelope, MetadataCommandPayload,
    ReleaseObjectGenerationCommand,
};
use crate::node_runtime::pg_store::PgStore;
use crate::node_runtime::traits::PgMetadataStore;
use crate::{MetadataError, StreamUploadState, StreamUploadTarget};
use rusqlite::OptionalExtension;

#[derive(Debug, thiserror::Error)]
pub(in super::super) enum CloseError {
    #[error("staging closure requires the enclosing command transaction")]
    TransactionRequired,
    #[error("staging closure does not bind the exact unpublished owner and command")]
    CommandBinding,
    #[error("staging closure has missing or changed live responsibility")]
    LiveResponsibility,
    #[error("staging closure disagrees with the retained selected prefix")]
    SelectedPrefix,
    #[error(transparent)]
    Invariant(#[from] StagingInvariant),
    #[error(transparent)]
    Persistence(#[from] sql::PersistenceError),
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    #[error(transparent)]
    Database(#[from] rusqlite::Error),
}

enum Closure<'a> {
    Direct(&'a ReleaseObjectGenerationCommand),
    Stream(&'a AbortStreamUploadCommand),
}

impl<'a> Closure<'a> {
    fn from_envelope(envelope: &'a MetadataCommandEnvelope) -> Result<Self, CloseError> {
        match envelope.payload() {
            MetadataCommandPayload::ReleaseObjectGeneration(command) => Ok(Self::Direct(command)),
            MetadataCommandPayload::AbortStreamUpload(command) => Ok(Self::Stream(command)),
            _ => Err(CloseError::CommandBinding),
        }
    }

    fn subject(&self) -> (&BucketName, &ObjectKey, &SessionId) {
        match self {
            Self::Direct(command) => (&command.bucket, &command.key, &command.reservation_id),
            Self::Stream(command) => (&command.bucket, &command.key, &command.session_id),
        }
    }

    fn validate_live(&self, pg: &PgStore, owner: &StagingOwnerRecord) -> Result<(), CloseError> {
        let subject = &owner.subject;
        if self.subject() != (&subject.bucket, &subject.key, &subject.id.attempt) {
            return Err(CloseError::CommandBinding);
        }
        let generation = pg.get_object_generation_reservation(
            &subject.bucket,
            &subject.key,
            &subject.id.attempt,
        )?;
        if generation != subject.payload_generation {
            return Err(CloseError::LiveResponsibility);
        }
        let high_water = pg.conn.query_row(
            "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
            rusqlite::params![subject.bucket, subject.key], |row| row.get::<_, Option<u64>>(0),
        ).optional()?.flatten();
        subject.require_generation_high_water(high_water)?;
        match (self, &subject.target) {
            (Self::Direct(_), StagingTarget::DirectPut) => {
                match pg.get_stream_upload(&subject.id.attempt) {
                    Err(MetadataError::StreamSessionNotFound { .. }) => Ok(()),
                    Err(error) => Err(error.into()),
                    Ok(_) => Err(CloseError::LiveResponsibility),
                }
            }
            (
                Self::Stream(command),
                StagingTarget::StreamPut | StagingTarget::UploadPart { .. },
            ) => Self::validate_stream(pg, owner, command),
            _ => Err(CloseError::CommandBinding),
        }
    }

    fn validate_stream(
        pg: &PgStore,
        owner: &StagingOwnerRecord,
        command: &AbortStreamUploadCommand,
    ) -> Result<(), CloseError> {
        let subject = &owner.subject;
        let session = pg.get_stream_upload(&subject.id.attempt)?;
        let target_matches = match (&subject.target, &session.target) {
            (StagingTarget::StreamPut, StreamUploadTarget::PutObject) => true,
            (
                StagingTarget::UploadPart {
                    upload_id,
                    part_number,
                    ..
                },
                StreamUploadTarget::UploadPart {
                    upload_id: session_upload,
                    part_number: session_part,
                },
            ) => upload_id == session_upload && part_number == session_part,
            _ => false,
        };
        // Parent MPU existence/availability is not a cleanup prerequisite. This
        // closes only the exact session/part generation; it cannot remove a
        // previously committed part or adopt another upload's responsibility.
        let proof_matches = match (
            &subject.target,
            &session.bucket_write_reservation,
            &owner.resources.creation,
        ) {
            (StagingTarget::StreamPut, Some(proof), ResourceResponsibility::Live(resource)) => {
                StagingBucketResource::capture(proof, resource.release_pg).identity
                    == resource.identity
                    && command
                        .stream_create_bucket_write_reservation
                        .as_ref()
                        .is_some_and(|captured| captured.has_same_stable_identity(proof))
            }
            (StagingTarget::UploadPart { .. }, None, ResourceResponsibility::ReleaseDue(_)) => {
                command.stream_create_bucket_write_reservation.is_none()
            }
            _ => false,
        };
        let current = owner.windows.last().ok_or(CloseError::LiveResponsibility)?;
        if !target_matches
            || !proof_matches
            || session.bucket != subject.bucket
            || session.key != subject.key
            || session.bucket_incarnation_generation != subject.bucket_incarnation
            || session.state != StreamUploadState::InProgress
            || pg.load_stream_allocation_issuer(&subject.id.attempt)? != subject.issuer
            || (session.next_segment_vid != current.start
                && session.next_segment_vid != current.end)
            || owner
                .windows
                .iter()
                .any(|window| window.geometry.codec != session.encryption.payload_codec())
        {
            return Err(CloseError::LiveResponsibility);
        }
        let mut segments = pg.list_stream_segments(&subject.id.attempt)?;
        segments.sort_by_key(|segment| segment.segment_index);
        if segments != command.staged_segments || segments.len() != owner.references.len() {
            return Err(CloseError::SelectedPrefix);
        }
        for (segment, reference) in segments.iter().zip(&owner.references) {
            if owner.selected_stream_reference(segment)? != *reference {
                return Err(CloseError::SelectedPrefix);
            }
        }
        Ok(())
    }

    fn apply_live(&self, pg: &PgStore) -> Result<(), MetadataError> {
        match self {
            Self::Direct(command) => pg.apply_release_object_generation_command(command),
            Self::Stream(command) => pg.apply_abort_stream_upload_command(command),
        }
    }
}

fn prepare_in_open_transaction<'a>(
    pg: &PgStore,
    configured_topology: &PgTopology,
    envelope: &'a MetadataCommandEnvelope,
) -> Result<(Closure<'a>, StagingOwnerRecord, StagingOwnerRecord), CloseError> {
    if pg.conn.is_autocommit() {
        return Err(CloseError::TransactionRequired);
    }
    let bound = Closure::from_envelope(envelope)?;
    let owner = sql::load(&pg.conn, PgId::new(pg.pg_id), bound.subject().2)?
        .ok_or(CloseError::LiveResponsibility)?;
    owner.validate(configured_topology)?;
    if !envelope.verify_checksum()
        || envelope.id().pg_id() != owner.subject.object_pg
        || !command_follows(owner.subject.id.introduction, envelope.id())
        || owner.lifecycle != StagingLifecycle::Active
    {
        return Err(CloseError::CommandBinding);
    }
    bound.validate_live(pg, &owner)?;
    let closed = owner.closed_unpublished()?;
    closed.validate(configured_topology)?;
    Ok((bound, owner, closed))
}

/// Observation only. Application repeats these checks in its own transaction.
pub(super) fn validate_in_open_transaction(
    pg: &PgStore,
    configured_topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), CloseError> {
    prepare_in_open_transaction(pg, configured_topology, envelope).map(|_| ())
}

/// A local observation, not permission to apply or retire an abort.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::node_runtime::pg_store) enum OrdinaryAbortTarget {
    StreamPut,
    UploadPart,
}

impl OrdinaryAbortTarget {
    fn from_owner(owner: &StagingOwnerRecord) -> Result<Self, CloseError> {
        match owner.subject.target {
            StagingTarget::StreamPut => Ok(Self::StreamPut),
            StagingTarget::UploadPart { .. } => Ok(Self::UploadPart),
            StagingTarget::DirectPut => Err(CloseError::CommandBinding),
        }
    }
}

pub(super) fn inspect_pending_stream_abort(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
    terminal: super::super::MetadataCommandStartupDisposition,
) -> Result<OrdinaryAbortTarget, CloseError> {
    use super::super::MetadataCommandStartupDisposition as Terminal;
    if !matches!(
        envelope.payload(),
        MetadataCommandPayload::AbortStreamUpload(_)
    ) {
        return Err(CloseError::CommandBinding);
    }
    match terminal {
        Terminal::Absent => {
            let (_, owner, _) = prepare_in_open_transaction(pg, topology, envelope)?;
            OrdinaryAbortTarget::from_owner(&owner)
        }
        Terminal::Applied { .. } => inspect_stream_retirement(pg, topology, envelope),
        Terminal::Abandoned { .. } => Err(CloseError::CommandBinding),
    }
}

/// Read-only custody after an exactly applied Direct PUT release. Removing the
/// generation reservation closes allocation; it does not retire its cleanup
/// owner, physical window or bucket-proof responsibility. Applied evidence is
/// authenticated separately by the enclosing pending-slot removal transaction.
pub(super) fn require_direct_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), CloseError> {
    if pg.conn.is_autocommit() {
        return Err(CloseError::TransactionRequired);
    }
    let MetadataCommandPayload::ReleaseObjectGeneration(command) = envelope.payload() else {
        return Err(CloseError::CommandBinding);
    };
    if !envelope.verify_checksum() || envelope.id().pg_id().get() != pg.pg_id {
        return Err(CloseError::CommandBinding);
    }
    let owner = sql::load(&pg.conn, PgId::new(pg.pg_id), &command.reservation_id)?
        .ok_or(CloseError::LiveResponsibility)?;
    owner.validate(topology)?;
    if owner.subject.target != StagingTarget::DirectPut
        || owner.subject.bucket != command.bucket
        || owner.subject.key != command.key
        || !command_follows(owner.subject.id.introduction, envelope.id())
        || owner.lifecycle != StagingLifecycle::Retiring(StagingRetirement::Unpublished)
    {
        return Err(CloseError::CommandBinding);
    }
    let high_water = pg.conn.query_row(
        "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        rusqlite::params![owner.subject.bucket, owner.subject.key], |row| row.get::<_, Option<u64>>(0),
    ).optional()?.flatten();
    owner.subject.require_generation_high_water(high_water)?;
    Ok(())
}

/// Ordinary abort's exact applied command may surrender its slot only to the
/// closed owner, never to absence of the live session or an empty manifest.
/// Source-bearing finalizer abandonment has a separate custody boundary.
pub(super) fn require_stream_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), CloseError> {
    inspect_stream_retirement(pg, topology, envelope).map(|_| ())
}

fn inspect_stream_retirement(
    pg: &PgStore,
    topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<OrdinaryAbortTarget, CloseError> {
    if pg.conn.is_autocommit() {
        return Err(CloseError::TransactionRequired);
    }
    let MetadataCommandPayload::AbortStreamUpload(command) = envelope.payload() else {
        return Err(CloseError::CommandBinding);
    };
    if !envelope.verify_checksum() || envelope.id().pg_id().get() != pg.pg_id {
        return Err(CloseError::CommandBinding);
    }
    let owner = sql::load(&pg.conn, PgId::new(pg.pg_id), &command.session_id)?
        .ok_or(CloseError::LiveResponsibility)?;
    owner.validate(topology)?;
    let subject = &owner.subject;
    if subject.bucket != command.bucket
        || subject.key != command.key
        || !command_follows(subject.id.introduction, envelope.id())
        || owner.lifecycle != StagingLifecycle::Retiring(StagingRetirement::Unpublished)
    {
        return Err(CloseError::CommandBinding);
    }
    match (
        &subject.target,
        &command.stream_create_bucket_write_reservation,
        &owner.resources.creation,
    ) {
        (StagingTarget::StreamPut, Some(proof), ResourceResponsibility::ReleaseDue(resource))
            if StagingBucketResource::capture(
                proof,
                PgId::new(topology.bucket_pg_for(&command.bucket)),
            )
            .identity
                == resource.identity => {}
        (StagingTarget::UploadPart { .. }, None, ResourceResponsibility::ReleaseDue(_)) => {}
        _ => return Err(CloseError::LiveResponsibility),
    }
    // Always include the unused window, including a zero-segment abort. Index
    // order is checked independently so duplicates cannot hide an omitted row.
    if owner.windows.len() != command.staged_segments.len() + 1 {
        return Err(CloseError::SelectedPrefix);
    }
    for (index, segment) in command.staged_segments.iter().enumerate() {
        if segment.segment_index as usize != index {
            return Err(CloseError::SelectedPrefix);
        }
        owner.selected_stream_reference(segment)?;
    }
    let high_water = pg.conn.query_row(
        "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        rusqlite::params![subject.bucket, subject.key], |row| row.get::<_, Option<u64>>(0),
    ).optional()?.flatten();
    subject.require_generation_high_water(high_water)?;
    let live: bool = pg.conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM stream_uploads WHERE session_id = ?1)
         OR EXISTS(SELECT 1 FROM stream_upload_segments WHERE session_id = ?1)
         OR EXISTS(SELECT 1 FROM object_generation_reservations WHERE reservation_id = ?1)",
        [&subject.id.attempt],
        |row| row.get(0),
    )?;
    if live {
        return Err(CloseError::LiveResponsibility);
    }
    OrdinaryAbortTarget::from_owner(&owner)
}

pub(in super::super) fn apply_in_open_transaction(
    pg: &PgStore,
    configured_topology: &PgTopology,
    envelope: &MetadataCommandEnvelope,
) -> Result<(), CloseError> {
    let (bound, owner, closed) = prepare_in_open_transaction(pg, configured_topology, envelope)?;
    let checked = owner.validate(configured_topology)?;
    let checked_closed = closed.validate(configured_topology)?;
    let savepoint = sql::CommandApplySavepoint::begin(pg)?;
    let result = (|| {
        bound.apply_live(pg)?;
        sql::close_unpublished(
            pg,
            owner.subject.object_pg,
            configured_topology,
            &checked,
            &checked_closed,
        )?;
        Ok(())
    })();
    savepoint.finish(result)
}
