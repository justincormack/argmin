// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Shared durable derivation behind a receiver-minted exact-source authority.
use super::*;
use crate::metadata_command::MetadataCommandLogIndex;
use crate::node_runtime::pg_store::payload_staging::ContextError;
use crate::node_runtime::pg_store::{MetadataCommandStartupDisposition, PgStore};
use crate::node_runtime::server::RemotePartPreparationAuthority;
use crate::storage_rpc::{complete_abandoned_part_prepare as wire, complete_applied};

impl PgStore {
    pub(in crate::node_runtime) fn prepare_remote_abandoned_part(
        &self,
        authority: &RemotePartPreparationAuthority<'_, '_>,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<Vec<u8>, crate::node_runtime::pg_store::AbandonedPartPreparationError> {
        self.capture_remote_abandoned_part(
            authority,
            #[cfg(test)]
            hook,
        )
        .map_err(Into::into)
    }

    fn capture_remote_abandoned_part(
        &self,
        authority: &RemotePartPreparationAuthority<'_, '_>,
        #[cfg(test)] mut hook: impl FnMut(&'static str),
    ) -> Result<Vec<u8>, ContextError> {
        authority.require_store(self)?;
        let snapshot = self.command_build_snapshot()?;
        let retained = self
            .load_complete_pending_in_open_transaction(
                authority.node().as_u32(),
                authority.topology(),
            )?
            .ok_or(ContextError::Encoding(
                "abandoned part source slot is absent",
            ))?;
        let source = retained
            .context
            .encode_command()
            .map_err(|_| ContextError::Encoding("abandoned part source encoding"))?;
        authority.require_source(
            self,
            source.id(),
            source.command_sha256(),
            source.checksum_crc64(),
            source.topology(),
        )?;
        if retained.observation.publication_started
            || !matches!(
                retained.observation.terminal,
                MetadataCommandStartupDisposition::Abandoned { .. }
            )
        {
            return Err(ContextError::Encoding(
                "abandoned part requires exact unstarted tombstone/slot",
            ));
        }
        let prefix = self.metadata_command_replica_state()?;
        if prefix.cluster_epoch != source.id().cluster_epoch() {
            return Err(ContextError::ReissuePosition);
        }
        let index = prefix
            .applied_log_index
            .checked_add(1)
            .and_then(MetadataCommandLogIndex::new)
            .ok_or(ContextError::ReissuePosition)?;
        let id = MetadataCommandId::new(prefix.cluster_epoch, source.id().pg_id(), index);
        let cleanup = source.capture_receiver_part_cleanup(authority, self, id)?;
        #[cfg(test)]
        hook("after capture");
        snapshot.finish()?;
        authority.require_source(
            self,
            source.id(),
            source.command_sha256(),
            source.checksum_crc64(),
            source.topology(),
        )?;
        let encoded = cleanup
            .encode_command()
            .map_err(|_| ContextError::Encoding("abandoned part cleanup encoding"))?;
        let response = wire::encode_response(
            authority.request(),
            prefix,
            complete_applied::BorrowedRequest {
                node_id: authority.node(),
                epoch: id.cluster_epoch(),
                pg_id: id.pg_id(),
                checksum: encoded.checksum_crc64(),
                command: encoded.bytes(),
            },
            authority.cutoff(),
        )
        .map_err(|_| ContextError::Encoding("abandoned part response encoding"))?;
        authority.require_store(self)?;
        Ok(response)
    }
}
