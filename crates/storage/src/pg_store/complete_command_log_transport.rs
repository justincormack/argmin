// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Request-bound interpretation of complete retained-log responses. The wire
//! owner frames borrowed bytes; only this context owner decodes commands.
//! Observations never grant recovery admission or publication/cleanup custody.

use super::*;
use crate::metadata_command::abandoned_command_log_bytes;
use crate::storage_rpc::{complete_log_range as wire, StorageRpcPayloadError};

pub(in crate::node_runtime) struct CompleteLogRangeRequest<'a> {
    pg_id: PgId,
    epoch: ClusterEpoch,
    first: MetadataCommandLogIndex,
    last: MetadataCommandLogIndex,
    topology: &'a PgTopology,
}

/// Validated read observation. Complete contexts stay private to the durable
/// owner; this is neither recovery admission nor an installable envelope.
/// The covered interval is retained even for empty/sparse pages, so a caller
/// cannot mistake a budget-reduced read for coverage of its original request.
#[derive(Debug)]
pub(in crate::node_runtime) struct CompleteLogPage {
    pg_id: PgId,
    epoch: ClusterEpoch,
    topology: PgTopology,
    first: MetadataCommandLogIndex,
    last: MetadataCommandLogIndex,
    entries: Vec<CompleteCommandLogEntry>,
}

impl CompleteLogPage {
    pub(in crate::node_runtime) fn covered_range(
        &self,
    ) -> (MetadataCommandLogIndex, MetadataCommandLogIndex) {
        (self.first, self.last)
    }

    pub(in crate::node_runtime) fn len(&self) -> usize {
        self.entries.len()
    }

    /// An observation for an exact one-position read, not a pending command
    /// or recovery authority. A tombstone cannot reconstruct applied bytes.
    pub(in crate::node_runtime::pg_store) fn into_single_applied(
        self,
        permit: crate::node_runtime::pg_store::command_log::complete_pending_inspection::UploadPartAppliedLogPermit,
    ) -> Option<ContextualCommand> {
        let id = permit.id();
        if (self.pg_id, self.epoch, self.first, self.last)
            != (
                id.pg_id(),
                id.cluster_epoch(),
                id.log_index(),
                id.log_index(),
            )
            || self.entries.len() != 1
        {
            return None;
        }
        let entry = self.entries.into_iter().next()?;
        if entry.id != id {
            return None;
        }
        match entry.kind {
            CompleteCommandLogEntryKind::Applied(context) => Some(*context),
            CompleteCommandLogEntryKind::Abandoned { .. } => None,
        }
    }

    /// Check a candidate same-epoch suffix between two independently observed
    /// states. The CRC-linked log is not exact-byte authentication, and this
    /// observation cannot by itself authorize reopening a parked append.
    #[allow(dead_code)] // Candidate only; parked append still requires exact prefix equality.
    pub(in crate::node_runtime::pg_store) fn require_unrelated_version_reservation_suffix(
        &self,
        topology: &PgTopology,
        bucket: &BucketName,
        key: &ObjectKey,
        parked: MetadataCommandReplicaState,
        fresh: MetadataCommandReplicaState,
    ) -> Result<(), StorageRpcPayloadError> {
        self.check_version_reservation_suffix(
            topology,
            (bucket, key),
            parked,
            fresh,
            self.first.get(),
            &self.entries,
        )
    }

    /// Compare independent observations of the complete inclusive
    /// [parked, fresh] interval. The original append's exact digest must come
    /// from its retained terminal command, not from either log response.
    /// This checks content only; the caller still has to acquire both pages
    /// under the correct admission, serialization and immutable deadline.
    #[allow(dead_code)] // Candidate only; no changed-prefix authority is minted here.
    pub(in crate::node_runtime::pg_store) fn require_witnessed_parked_suffix(
        &self,
        witness: &Self,
        topology: &PgTopology,
        subject: (&BucketName, &ObjectKey),
        parked: (MetadataCommandReplicaState, [u8; 32]),
        fresh: MetadataCommandReplicaState,
    ) -> Result<(), StorageRpcPayloadError> {
        let (parked, original_sha256) = parked;
        let Some((anchor, suffix)) = self.entries.split_first() else {
            return Err(invalid("parked append suffix anchor"));
        };
        if self.first.get() != parked.applied_log_index
            || anchor.id.log_index() != self.first
            || anchor.log_hash != parked.applied_log_hash
            || anchor.post_state_digest != Some(parked.state_digest)
            || applied_command_sha256(anchor)? != original_sha256
        {
            return Err(invalid("parked append suffix anchor"));
        }
        // Bound work before re-encoding additional rows. Both inputs have
        // already passed the complete-log decoder's entry and byte limits.
        self.check_version_reservation_suffix(
            topology,
            subject,
            parked,
            fresh,
            self.first.get() + 1,
            suffix,
        )?;
        if self.pg_id != witness.pg_id
            || self.epoch != witness.epoch
            || self.topology != witness.topology
            || self.covered_range() != witness.covered_range()
            || self.len() != witness.len()
        {
            return Err(invalid("parked append suffix witness scope or coverage"));
        }
        for (primary, witness) in self.entries.iter().zip(&witness.entries) {
            if primary.id != witness.id
                || primary.previous_log_hash != witness.previous_log_hash
                || primary.log_hash != witness.log_hash
                || primary.pre_state_digest != witness.pre_state_digest
                || primary.post_state_digest != witness.post_state_digest
                || applied_command_sha256(primary)? != applied_command_sha256(witness)?
            {
                return Err(invalid("parked append suffix witness disagreement"));
            }
        }
        Ok(())
    }

    fn check_version_reservation_suffix(
        &self,
        topology: &PgTopology,
        (bucket, key): (&BucketName, &ObjectKey),
        parked: MetadataCommandReplicaState,
        fresh: MetadataCommandReplicaState,
        first: u64,
        entries: &[CompleteCommandLogEntry],
    ) -> Result<(), StorageRpcPayloadError> {
        if &self.topology != topology
            || topology.object_pg_for(bucket, key) != self.pg_id.get()
            || parked.cluster_epoch != self.epoch
            || fresh.cluster_epoch != self.epoch
            || parked.applied_log_index.checked_add(1) != Some(first)
            || first > self.last.get()
            || fresh.applied_log_index != self.last.get()
            || entries.len() as u64 != self.last.get() - first + 1
        {
            return Err(invalid("parked append suffix scope or coverage"));
        }

        let mut hash = parked.applied_log_hash;
        let mut digest = parked.state_digest;
        for (index, entry) in (first..=self.last.get()).zip(entries) {
            if entry.id.log_index().get() != index
                || entry.previous_log_hash != hash
                || entry.pre_state_digest != Some(digest)
            {
                return Err(invalid("parked append suffix continuity"));
            }
            let CompleteCommandLogEntryKind::Applied(context) = &entry.kind else {
                return Err(invalid("parked append suffix command family or subject"));
            };
            if !context.is_version_reservation_for_other_object(bucket, key) {
                return Err(invalid("parked append suffix command family or subject"));
            }
            hash = entry.log_hash;
            digest = entry
                .post_state_digest
                .ok_or_else(|| invalid("parked append suffix continuity"))?;
        }
        if hash != fresh.applied_log_hash || digest != fresh.state_digest {
            return Err(invalid("parked append suffix endpoint"));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn entries(&self) -> &[CompleteCommandLogEntry] {
        &self.entries
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn into_entries(self) -> Vec<CompleteCommandLogEntry> {
        self.entries
    }
}

fn applied_command_sha256(
    entry: &CompleteCommandLogEntry,
) -> Result<[u8; 32], StorageRpcPayloadError> {
    let CompleteCommandLogEntryKind::Applied(context) = &entry.kind else {
        return Err(invalid("parked append suffix expected applied command"));
    };
    // The decoder already verified canonical byte-for-byte round trip.
    context
        .encode_command()
        .map(|encoded| encoded.command_sha256())
        .map_err(|_| StorageRpcPayloadError::InvalidMetadataCommandEnvelope)
}

fn invalid(reason: &'static str) -> StorageRpcPayloadError {
    StorageRpcPayloadError::InvalidResponseEnvelope(reason)
}

fn charge(total: &mut usize, size: usize) -> Result<(), StorageRpcPayloadError> {
    if size > MAX_VALIDATED_COMMAND_BYTES - *total {
        return Err(invalid("complete log response validation byte budget"));
    }
    *total += size;
    Ok(())
}

impl<'a> CompleteLogRangeRequest<'a> {
    pub(in crate::node_runtime) fn new(
        pg_id: PgId,
        epoch: ClusterEpoch,
        first: MetadataCommandLogIndex,
        last: MetadataCommandLogIndex,
        topology: &'a PgTopology,
    ) -> Result<Self, StorageRpcPayloadError> {
        if !topology.contains_pg(pg_id)
            || last.get() < first.get()
            || last.get() - first.get()
                >= crate::storage_rpc::STORAGE_RPC_MAX_METADATA_COMMAND_LOG_ENTRY_RANGE_ENTRIES
            || i64::try_from(last.get()).is_err()
            || i64::try_from(epoch.get()).is_err()
        {
            return Err(invalid("complete log response request scope"));
        }
        Ok(Self {
            pg_id,
            epoch,
            first,
            last,
            topology,
        })
    }

    pub(in crate::node_runtime) fn read_response(
        &self,
        pg: &PgStore,
        node_id: u32,
    ) -> Result<Vec<u8>, CompleteLogReadError> {
        if pg.pg_id != self.pg_id.get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "read complete log response PG",
            }
            .into());
        }
        let entries = pg.retained_complete_metadata_command_log_entries(
            node_id,
            self.epoch,
            self.first,
            self.last,
            self.topology,
        )?;
        self.encode_response(&entries)
    }

    /// A held-section observation must return no page if its immutable
    /// receiver deadline expires during row validation or serialization.
    pub(in crate::node_runtime) fn read_response_until(
        &self,
        pg: &PgStore,
        node_id: u32,
        deadline: Instant,
    ) -> Result<Vec<u8>, CompleteLogReadError> {
        if pg.pg_id != self.pg_id.get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "read complete log response PG",
            }
            .into());
        }
        let deadline = Some(deadline);
        let entries = pg.retained_complete_metadata_command_log_entries_with_deadline(
            node_id,
            self.epoch,
            self.first,
            self.last,
            self.topology,
            deadline,
        )?;
        self.encode_response_with_deadline(&entries, deadline)
    }

    pub(in crate::node_runtime) fn decode_page(
        &self,
        bytes: &[u8],
    ) -> Result<CompleteLogPage, StorageRpcPayloadError> {
        Ok(CompleteLogPage {
            pg_id: self.pg_id,
            epoch: self.epoch,
            topology: self.topology.clone(),
            first: self.first,
            last: self.last,
            entries: self.decode_response(bytes)?,
        })
    }

    pub(in crate::node_runtime) fn decode_exact_page(
        &self,
        bytes: &[u8],
    ) -> Result<CompleteLogPage, StorageRpcPayloadError> {
        let page = self.decode_page(bytes)?;
        if page.len() as u64 != self.last.get() - self.first.get() + 1 {
            return Err(invalid("incomplete retained log coverage"));
        }
        Ok(page)
    }

    fn validate(
        &self,
        entry: &CompleteCommandLogEntry,
        checksum: u64,
        previous: Option<&CompleteCommandLogEntry>,
    ) -> Result<(), StorageRpcPayloadError> {
        let id = entry.id;
        if id.pg_id() != self.pg_id
            || id.cluster_epoch() != self.epoch
            || id.log_index() < self.first
            || id.log_index() > self.last
        {
            return Err(invalid("complete log response entry subject/range"));
        }
        if let CompleteCommandLogEntryKind::Applied(context) = &entry.kind {
            if context.id() != id
                || entry.pre_state_digest.is_none()
                || entry.post_state_digest.is_none()
            {
                return Err(invalid("complete log response applied identity/digests"));
            }
        }
        if metadata_command_log_hash(
            self.epoch,
            self.pg_id,
            id.log_index(),
            entry.previous_log_hash.value(),
            checksum,
        ) != entry.log_hash
            || (id.log_index().get() == 1 && entry.previous_log_hash.value() != 0)
        {
            return Err(invalid("complete log response row hash"));
        }
        if let Some(previous) = previous {
            if previous.id.log_index() >= id.log_index()
                || (previous.id.log_index().get().checked_add(1) == Some(id.log_index().get())
                    && previous.log_hash != entry.previous_log_hash)
            {
                return Err(invalid("complete log response ordering/hash link"));
            }
        }
        Ok(())
    }

    pub(in super::super::super) fn encode_response(
        &self,
        entries: &[CompleteCommandLogEntry],
    ) -> Result<Vec<u8>, CompleteLogReadError> {
        self.encode_response_with_deadline(entries, None)
    }

    fn encode_response_with_deadline(
        &self,
        entries: &[CompleteCommandLogEntry],
        deadline: Option<Instant>,
    ) -> Result<Vec<u8>, CompleteLogReadError> {
        if entries.len() as u64 > self.last.get() - self.first.get() + 1 {
            return Err(invalid("complete log response count exceeds request").into());
        }
        let mut encoder = wire::Encoder::new();
        let mut previous = None;
        let mut total = 0;
        for entry in entries {
            require_read_deadline(deadline)?;
            let encoded;
            let kind = match &entry.kind {
                CompleteCommandLogEntryKind::Applied(context) => {
                    encoded = context
                        .encode_command()
                        .map_err(|_| StorageRpcPayloadError::InvalidMetadataCommandEnvelope)?;
                    if encoded.topology() != self.topology {
                        return Err(invalid("complete log response encoder topology").into());
                    }
                    charge(&mut total, encoded.bytes().len())?;
                    self.validate(entry, encoded.checksum_crc64(), previous)?;
                    wire::WireKind::Applied {
                        checksum: encoded.checksum_crc64(),
                        bytes: encoded.bytes(),
                    }
                }
                CompleteCommandLogEntryKind::Abandoned {
                    original_command_checksum,
                    original_command_sha256,
                } => {
                    let bytes = abandoned_command_log_bytes(
                        entry.id,
                        *original_command_checksum,
                        *original_command_sha256,
                    );
                    charge(&mut total, bytes.len())?;
                    self.validate(entry, checksum::crc64::checksum(&bytes), previous)?;
                    wire::WireKind::Abandoned {
                        checksum: *original_command_checksum,
                        sha256: *original_command_sha256,
                    }
                }
            };
            encoder = encoder.push(wire::WireEntry {
                log_index: entry.id.log_index().get(),
                previous_log_hash: entry.previous_log_hash,
                log_hash: entry.log_hash,
                pre_state_digest: entry.pre_state_digest,
                post_state_digest: entry.post_state_digest,
                kind,
            })?;
            previous = Some(entry);
        }
        require_read_deadline(deadline)?;
        Ok(encoder.finish())
    }

    pub(in super::super::super) fn decode_response(
        &self,
        bytes: &[u8],
    ) -> Result<Vec<CompleteCommandLogEntry>, StorageRpcPayloadError> {
        let rows = wire::decode(bytes)?;
        if rows.len() as u64 > self.last.get() - self.first.get() + 1 {
            return Err(invalid("complete log response count exceeds request"));
        }
        let mut entries = Vec::with_capacity(rows.len());
        let mut total = 0;
        for row in rows {
            let id = MetadataCommandId::new(
                self.epoch,
                self.pg_id,
                MetadataCommandLogIndex::new(row.log_index).expect("wire rejects zero"),
            );
            if id.log_index() < self.first || id.log_index() > self.last {
                return Err(invalid("complete log response entry subject/range"));
            }
            let (kind, checksum) = match row.kind {
                wire::WireKind::Applied { checksum, bytes } => {
                    charge(&mut total, bytes.len())?;
                    let context = ContextualCommand::decode_command(bytes, checksum, self.topology)
                        .map_err(|_| StorageRpcPayloadError::InvalidMetadataCommandEnvelope)?;
                    (
                        CompleteCommandLogEntryKind::Applied(Box::new(context)),
                        checksum,
                    )
                }
                wire::WireKind::Abandoned { checksum, sha256 } => {
                    let bytes = abandoned_command_log_bytes(id, checksum, sha256);
                    charge(&mut total, bytes.len())?;
                    (
                        CompleteCommandLogEntryKind::Abandoned {
                            original_command_checksum: checksum,
                            original_command_sha256: sha256,
                        },
                        checksum::crc64::checksum(&bytes),
                    )
                }
            };
            let entry = CompleteCommandLogEntry {
                id,
                previous_log_hash: row.previous_log_hash,
                log_hash: row.log_hash,
                pre_state_digest: row.pre_state_digest,
                post_state_digest: row.post_state_digest,
                kind,
            };
            self.validate(&entry, checksum, entries.last())?;
            entries.push(entry);
        }
        Ok(entries)
    }
}
