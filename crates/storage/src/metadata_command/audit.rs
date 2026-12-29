// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Read-only projection for disposable workload fixtures. No command or
//! authority escapes the storage decoder.

use super::*;

pub struct CommandObservation {
    pub epoch: u64,
    pub pg: u32,
    pub index: u64,
    pub checksum: u64,
    pub hash: u64,
    pub kind: &'static str,
    pub publication: Option<Publication>,
    pub request_id: Option<String>,
}

pub enum Publication {
    Put(BucketName, ObjectKey, Option<SerializedMetadataBlob>),
    Delete(BucketName, ObjectKey),
}

pub fn inspect_command(bytes: &[u8], previous: u64) -> Result<CommandObservation, &'static str> {
    let header =
        decode_metadata_command_log_entry_header(bytes).map_err(|_| "invalid command header")?;
    let id = header.id();
    let checksum = checksum::crc64::checksum(bytes);
    let hash = metadata_command_log_hash(
        id.cluster_epoch(),
        id.pg_id(),
        id.log_index(),
        previous,
        checksum,
    );
    let (kind, publication, request_id) = match header.kind() {
        MetadataCommandLogEntryKind::Abandoned { .. } => ("Abandoned", None, None),
        MetadataCommandLogEntryKind::Applied => {
            let command = decode_metadata_command_envelope_inner(bytes)
                .map_err(|_| "invalid applied command")?;
            let kind = command.payload().kind_name();
            let request_id = command
                .payload()
                .primary_bucket_write_reservation_proof()
                .and_then(|proof| crate::publication_request::extract(&proof.reservation_id))
                .map(str::to_owned);
            let publication = match command.payload {
                MetadataCommandPayload::CommitDirectPutObject(c) => Some(Publication::Put(
                    c.object.bucket,
                    c.object.key,
                    c.object.metadata_blob,
                )),
                MetadataCommandPayload::DeleteObjectVersion(c) => {
                    Some(Publication::Delete(c.bucket, c.key))
                }
                _ => None,
            };
            (kind, publication, request_id)
        }
    };
    Ok(CommandObservation {
        epoch: id.cluster_epoch().get(),
        pg: id.pg_id().get(),
        index: id.log_index().get(),
        checksum,
        hash: hash.value(),
        kind,
        publication,
        request_id,
    })
}
