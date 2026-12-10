// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Complete-context protection inventory, not installation or physical authority.
//! Current v13 slots cannot authenticate the context; the coordinated carrier
//! switch must bind these indexes to the complete command in one transaction.

use super::super::close::OrdinaryAbortTarget;
use super::{ContextError, ContextualCommand, Input};
use crate::metadata_command::MetadataCommandPayload;
#[cfg(test)]
use crate::node_runtime::pg_store::PendingShardScavengerReferencePages;
use crate::node_runtime::pg_store::{MetadataCommandStartupDisposition, PgStore};
use crate::node_runtime::traits::PgMetadataStore;
use crate::types::ShardScavengerPayloadReference;
use crate::{PgTopology, StoreError};
use rusqlite::OptionalExtension;

#[path = "payload_staging_context_retention.rs"]
mod retention;

pub(in super::super::super) use retention::ContextPendingRetention;

pub(in super::super::super) struct ContextPendingInventory {
    pub(super) retention: ContextPendingRetention,
    pub(super) payload: Vec<ShardScavengerPayloadReference>,
}

/// Minted only alongside the exact pending context in its held read snapshot.
/// Command syntax (especially absence of a proof) cannot establish this subject.
pub(in crate::node_runtime::pg_store) struct RetainedMixedContenderSubject {
    ordinary_abort: Option<OrdinaryAbortTarget>,
}

impl RetainedMixedContenderSubject {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime::pg_store) fn is_upload_part_abort(&self) -> bool {
        self.ordinary_abort == Some(OrdinaryAbortTarget::UploadPart)
    }

    pub(in crate::node_runtime::pg_store) fn confirms_context(
        &self,
        context: &ContextualCommand,
    ) -> bool {
        match (self.ordinary_abort, context.ordinary_stream_abort()) {
            (Some(OrdinaryAbortTarget::UploadPart), Some(abort)) => {
                abort.stream_create_bucket_write_reservation.is_none()
            }
            (Some(OrdinaryAbortTarget::StreamPut), Some(abort)) => {
                abort.stream_create_bucket_write_reservation.is_some()
            }
            (None, None) => true,
            _ => false,
        }
    }
}

impl ContextualCommand {
    fn ordinary_stream_abort(&self) -> Option<&crate::metadata_command::AbortStreamUploadCommand> {
        let Input::Ordinary(command) = &self.input else {
            return None;
        };
        match command.payload() {
            MetadataCommandPayload::AbortStreamUpload(abort) => Some(abort),
            _ => None,
        }
    }

    pub(in crate::node_runtime::pg_store) fn inspect_pending_contender_subject(
        &self,
        pg: &PgStore,
        terminal: MetadataCommandStartupDisposition,
    ) -> Result<RetainedMixedContenderSubject, StoreError> {
        if let Input::Ordinary(command) = &self.input {
            if matches!(
                command.payload(),
                MetadataCommandPayload::AbortStreamUpload(_)
            ) {
                pg.require_usable_connection()?;
                let target = super::super::close::inspect_pending_stream_abort(
                    pg,
                    &self.topology,
                    command,
                    terminal,
                )
                .map_err(|error| incomplete(&error.to_string()))?;
                return Ok(RetainedMixedContenderSubject {
                    ordinary_abort: Some(target),
                });
            }
        }
        self.inspect_mixed_contender_subject(pg)
    }

    pub(in crate::node_runtime::pg_store) fn inspect_mixed_contender_subject(
        &self,
        pg: &PgStore,
    ) -> Result<RetainedMixedContenderSubject, StoreError> {
        use super::super::StagingTarget;
        pg.require_usable_connection()?;
        if pg.conn.is_autocommit() || self.id().pg_id().get() != pg.pg_id() {
            return Err(incomplete(
                "mixed contender subject requires its pending snapshot",
            ));
        }
        if let Input::AbandonedPart(candidate) = &self.input {
            use super::super::{StagingLifecycle, StagingRetirement};
            let crate::metadata_command::MetadataCommandPayload::AbortStreamUpload(abort) =
                candidate.command().payload()
            else {
                return Err(incomplete("mixed finalizer requires stream cleanup"));
            };
            // Empty syntax also describes already-published cleanup. Only the
            // exact retained owner and selected part in this snapshot establish
            // the covered lineage, including exact applied-slot retries.
            let owner = load_retained_owner(
                pg,
                &self.topology,
                &abort.bucket,
                &abort.key,
                &abort.session_id,
            )?;
            let bound = candidate
                .bind(&self.topology)
                .map_err(|error| incomplete(&error.to_string()))?;
            let (_, source_envelope, _) = bound.inputs();
            super::super::abandonment::require_source_owner_subject(&owner, source_envelope)
                .map_err(|error| incomplete(&error.to_string()))?;
            let published_part = if matches!(
                owner.lifecycle,
                StagingLifecycle::Published
                    | StagingLifecycle::Retiring(StagingRetirement::PublishedUnreferenced)
                    | StagingLifecycle::Retiring(StagingRetirement::PublishedRetained)
            ) {
                let crate::metadata_command::MetadataCommandPayload::CommitStreamPart(source) =
                    source_envelope.payload()
                else {
                    unreachable!()
                };
                super::super::part::require_published_manifest(&owner, source)
                    .map_err(|error| incomplete(&error.to_string()))?;
                let reclaimed_part = owner.lifecycle == StagingLifecycle::Retiring(StagingRetirement::PublishedRetained)
                    && pg.get_multipart_reclaim(&source.bucket, &source.key, source.upload.object_generation_id)
                        .is_ok_and(|root| root.is_some_and(|root| {
                            let expected = crate::types::MultipartReclaimPartRecord {
                                part_number: source.part.part_number,
                                segments: source.segments.iter().map(|segment| crate::types::MultipartReclaimPartSegmentRecord {
                                    part_number: segment.part_number, segment_index: segment.segment_index,
                                    segment_okh: segment.segment_okh, segment_vid: segment.segment_vid,
                                    data_pg_id: segment.data_pg_id, ec: crate::EcShape { k: segment.ec_k, m: segment.ec_m },
                                }).collect(),
                            };
                            root.bucket == source.bucket && root.key == source.key
                                && root.generation_id == source.upload.object_generation_id
                                && root.parts.iter().filter(|part| part.part_number == source.part.part_number).eq(std::iter::once(&expected))
                                && owner.references.iter().all(|reference| matches!(reference.destination,
                                    super::super::StagingDestination::Reclaim { generation, part_number }
                                    if generation == root.generation_id && part_number == Some(source.part.part_number)))
                        }));
                let completed_object = owner.lifecycle == StagingLifecycle::Published
                    && completed_object_version(pg, source).is_some_and(|object| {
                        let part = &source.part;
                        let expected = crate::types::ObjectPartRecord {
                            bucket: source.bucket.clone(), key: source.key.clone(), version_id: object.version_id,
                            part_number: part.part_number, size: part.size, payload_crc64: part.payload_crc64,
                            etag: part.etag.clone(), etag_kind: part.etag_kind, part_vid: part.part_vid,
                            placement_cluster_epoch: part.placement_cluster_epoch, ec_k: part.ec_k, ec_m: part.ec_m,
                            data_pg_id: self.topology.object_generation_multipart_part_data_pg(&source.bucket, &source.key, object.generation_id, part.part_number).get(),
                            checksum: part.checksum.clone(),
                        };
                        let mut segments = source.segments.clone();
                        for segment in &mut segments { segment.version_id = object.version_id.to_u64(); }
                        pg.get_object_parts(&source.bucket, &source.key, object.version_id).is_ok_and(|parts| parts.iter().filter(|p| p.part_number == part.part_number).eq(std::iter::once(&expected)))
                            && pg.get_multipart_part_segments(&source.bucket, &source.key, object.version_id, part.part_number).is_ok_and(|actual| actual == segments)
                            && owner.references.iter().all(|reference| matches!(reference.destination,
                                super::super::StagingDestination::Object { generation, part_number }
                                if generation == object.generation_id && part_number == Some(part.part_number)))
                    });
                // A Published owner can also belong to a completed object.
                // Require the exact selected part or a newer replacement, including
                // empty payloads whose references cannot identify a destination.
                abort.staged_segments.is_empty()
                    && matches!(&owner.subject.target, StagingTarget::UploadPart { upload_id, part_number, .. }
                        if *upload_id == source.upload.upload_id && *part_number == source.part.part_number)
                    && owner.subject.payload_generation == source.part.part_vid
                    && (reclaimed_part
                        || completed_object
                        || (pg
                            .get_multipart_part(&source.upload.upload_id, source.part.part_number)
                            .is_ok_and(|part| match owner.lifecycle {
                                StagingLifecycle::Published => part == source.part,
                                StagingLifecycle::Retiring(
                                    StagingRetirement::PublishedUnreferenced,
                                ) => {
                                    part.part_vid.get() > source.part.part_vid.get()
                                        && owner.references.is_empty()
                                }
                                _ => false,
                            })
                            && owner.references.iter().all(|reference| {
                                matches!(
                                    reference.destination,
                                    super::super::StagingDestination::Part { .. }
                                )
                            })))
            } else {
                false
            };
            if !matches!(owner.subject.target, StagingTarget::UploadPart { .. })
                || (!published_part
                    && (!matches!(
                        owner.lifecycle,
                        StagingLifecycle::Active
                            | StagingLifecycle::Retiring(StagingRetirement::Unpublished)
                    ) || owner.windows.len() != abort.staged_segments.len() + 1))
            {
                return Err(incomplete(
                    "mixed finalizer requires retained unpublished, selected, displaced, completed-object or reclaim custody",
                ));
            }
            for segment in &abort.staged_segments {
                owner
                    .selected_stream_reference(segment)
                    .map_err(|error| incomplete(&error.to_string()))?;
            }
        }
        if self.ordinary_stream_abort().is_some() {
            return Err(incomplete(
                "ordinary abort requires its exact pending disposition",
            ));
        }
        Ok(RetainedMixedContenderSubject {
            ordinary_abort: None,
        })
    }
}

/// Freely copyable diagnostics, not reference identities or encoded indexes.
/// These observations may outlive preparation without retaining installable
/// inventory. Installation must rederive that inventory in its own transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in super::super::super) struct PendingInventoryObservation {
    pub(in super::super::super) payload_reference_count: usize,
    pub(in super::super::super) route_dependency_count: usize,
    pub(in super::super::super) has_future_window: bool,
}

impl ContextPendingInventory {
    pub(super) fn observation(&self) -> PendingInventoryObservation {
        PendingInventoryObservation {
            payload_reference_count: self.payload.len(),
            route_dependency_count: self.retention.route_dependency_count(),
            has_future_window: self.retention.has_future_window(),
        }
    }
}

// Exact physical reference/route observations and owned encoding belong only
// to owner-local component/format tests, never the production preparation API.
#[cfg(test)]
impl ContextPendingInventory {
    pub(in super::super::super) fn retention(&self) -> &ContextPendingRetention {
        &self.retention
    }

    pub(in super::super::super) fn payload(&self) -> &[ShardScavengerPayloadReference] {
        &self.payload
    }

    /// Same compact page grammar as current slots. Future/unselected windows
    /// stay in their separate protection index, never masquerading as readable
    /// placed payload. This method has no SQL effects or slot installer.
    pub(in super::super::super) fn encode_reference_pages(
        &self,
    ) -> Result<PendingShardScavengerReferencePages, StoreError> {
        PgStore::encode_pending_payload_reference_pages(&self.payload)
    }
}

pub(super) fn derive(
    context: &ContextualCommand,
    pg: &PgStore,
    topology: &PgTopology,
) -> Result<ContextPendingInventory, ContextError> {
    derive_inner(context, pg, topology, false)
}

// Startup inspection cannot require a live session after terminal application.
// Only this read-only path uses the retained owner's immutable window geometry;
// fresh installation keeps its existing live-session requirements.
pub(super) fn derive_retained(
    context: &ContextualCommand,
    pg: &PgStore,
    topology: &PgTopology,
) -> Result<ContextPendingInventory, ContextError> {
    derive_inner(context, pg, topology, true)
}

fn derive_inner(
    context: &ContextualCommand,
    pg: &PgStore,
    topology: &PgTopology,
    retained: bool,
) -> Result<ContextPendingInventory, ContextError> {
    pg.require_usable_connection()?;
    let retention = retention::derive(context, topology)?;
    if context.id().pg_id().get() != pg.pg_id() {
        return Err(ContextError::CommandPg);
    }
    if pg.conn.is_autocommit() {
        return Err(ContextError::InventoryTransaction);
    }
    let payload = match &context.input {
        Input::AbandonedPart(candidate) => {
            candidate.bind(topology)?.pending_payload_references()?
        }
        Input::Ordinary(command) if retained => retained_payload(pg, topology, command.payload())?,
        Input::Described(candidate) if retained => {
            let bound = candidate.bind(topology)?;
            if let crate::metadata_command::MetadataCommandPayload::AppendStreamSegment(_) =
                candidate.command().payload()
            {
                let protection = bound.pending_protection();
                let (_, _, subject, _) = protection.index_inputs();
                let owner = load_retained_owner(
                    pg,
                    topology,
                    &subject.bucket,
                    &subject.key,
                    &subject.id.attempt,
                )?;
                if owner.subject != *subject {
                    return Err(
                        incomplete("retained append owner differs from captured subject").into(),
                    );
                }
            }
            retained_payload(pg, topology, candidate.command().payload())?
        }
        Input::Ordinary(command) => pg.pending_command_payload_references(command.payload())?,
        Input::Described(candidate) => {
            pg.pending_command_payload_references(candidate.command().payload())?
        }
    };
    for reference in &payload {
        let data_pg = match reference {
            ShardScavengerPayloadReference::Placed(reference) => reference.data_pg_id,
            ShardScavengerPayloadReference::ProtectionOnly(reference) => reference.data_pg_id,
            ShardScavengerPayloadReference::StagingProtection(_) => {
                return Err(incomplete("future scope cannot be selected payload").into());
            }
        };
        if !topology.contains_pg(crate::PgId::new(data_pg)) {
            return Err(incomplete("payload data PG is outside configured topology").into());
        }
    }
    Ok(ContextPendingInventory { retention, payload })
}

/// Use the durable completion-upload index, not a scan of the key's versions or
/// a reference destination (which is absent for a selected empty part).
fn completed_object_version(
    pg: &PgStore,
    source: &crate::metadata_command::CommitStreamPartCommand,
) -> Option<crate::LiveObjectRecord> {
    let replay = pg
        .get_multipart_completion_replay(&source.bucket, &source.key, &source.upload.upload_id)
        .ok()??;
    let crate::StoredObject::Live(object) = pg
        .get_object_version(&source.bucket, &source.key, replay.version_id)
        .ok()?
    else {
        return None;
    };
    if object.generation_id != source.upload.object_generation_id
        || !matches!(object.layout, crate::ObjectLayout::MultipartManifest { .. })
    {
        return None;
    }
    let current = pg.get_object_meta(&source.bucket, &source.key).ok()?;
    if matches!(&current, crate::StoredObject::Live(live) if live.version_id == object.version_id)
        || (object.version_id != crate::VersionId::Null && object.became_noncurrent_at.is_some())
    {
        Some(object)
    } else {
        None
    }
}

fn load_retained_owner(
    pg: &PgStore,
    topology: &PgTopology,
    bucket: &crate::BucketName,
    key: &crate::ObjectKey,
    session: &crate::SessionId,
) -> Result<super::super::StagingOwnerRecord, StoreError> {
    let owner = super::super::sql::load(&pg.conn, crate::PgId::new(pg.pg_id()), session)
        .map_err(|e| incomplete(&e.to_string()))?
        .ok_or_else(|| incomplete("missing retained owner for pending stream payload"))?;
    owner
        .validate(topology)
        .map_err(|e| incomplete(&e.to_string()))?;
    if owner.subject.bucket != *bucket
        || owner.subject.key != *key
        || owner.subject.id.attempt != *session
        || matches!(owner.subject.target, super::super::StagingTarget::DirectPut)
    {
        return Err(incomplete(
            "crossed retained owner for pending stream payload",
        ));
    }
    let high_water = pg.conn.query_row(
        "SELECT max_committed_generation FROM object_write_counters WHERE bucket = ?1 AND key = ?2",
        rusqlite::params![bucket, key], |row| row.get::<_, Option<u64>>(0),
    ).optional().map_err(|e| incomplete(&e.to_string()))?.flatten();
    owner
        .subject
        .require_generation_high_water(high_water)
        .map_err(|e| incomplete(&e.to_string()))?;
    Ok(owner)
}

fn retained_payload(
    pg: &PgStore,
    topology: &PgTopology,
    payload: &crate::metadata_command::MetadataCommandPayload,
) -> Result<Vec<ShardScavengerPayloadReference>, StoreError> {
    use crate::metadata_command::MetadataCommandPayload;
    let (bucket, key, session, segments) = match payload {
        MetadataCommandPayload::AppendStreamSegment(append) => (
            &append.bucket,
            &append.key,
            &append.segment.session_id,
            std::slice::from_ref(&append.segment),
        ),
        MetadataCommandPayload::AbortStreamUpload(abort) => (
            &abort.bucket,
            &abort.key,
            &abort.session_id,
            abort.staged_segments.as_slice(),
        ),
        _ => return pg.pending_command_payload_references(payload),
    };
    if segments.is_empty() {
        return Ok(Vec::new());
    }
    let owner = load_retained_owner(pg, topology, bucket, key, session)?;
    segments
        .iter()
        .map(|segment| {
            let selected = owner
                .selected_stream_reference(segment)
                .map_err(|e| incomplete(&e.to_string()))?;
            Ok(ShardScavengerPayloadReference::Placed(
                crate::types::ShardScavengerPlacedShardSetReference {
                    data_pg_id: segment.data_pg_id,
                    okh: segment.segment_okh,
                    generation_id: segment.segment_vid,
                    placement_cluster_epoch: segment.placement_cluster_epoch,
                    stored_size: selected.stored_size,
                    crc64: segment.segment_crc64,
                    ec: crate::EcShape {
                        k: segment.ec_k,
                        m: segment.ec_m,
                    },
                    shard_integrity: segment.shard_integrity.clone(),
                },
            ))
        })
        .collect()
}

#[cfg(test)]
pub(super) fn derive_retention_for_test(
    context: &ContextualCommand,
    topology: &PgTopology,
) -> Result<ContextPendingRetention, ContextError> {
    retention::derive(context, topology)
}

fn incomplete(reason: &str) -> StoreError {
    StoreError::ShardScavengerScanIncomplete {
        context: "derive pending command payload inventory",
        errors: reason.to_owned(),
    }
}
