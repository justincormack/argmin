// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One atomic source-slot -> source-bearing cleanup replacement. This is not a
//! generic reissue: custody must come from the admitted owning pair (embedded)
//! or the exact connection-owned preparation (remote receiver).

use super::*;
use crate::node_runtime::pg_store::AbandonedPartInstallation;
use crate::node_runtime::server::RemotePartInstallationAuthority;
use crate::storage_rpc::complete_abandoned_part_prepare as wire;

// Closed admission choices; only existing owning attempts can construct them.
enum Gate<'a, 'held> {
    Embedded {
        request: &'a CompletePublicationRequest<'held>,
        authority: &'a EmbeddedPublicationAuthority<'held>,
        attempt: &'a AbandonedPartInstallation<'a, 'held>,
    },
    Remote(&'a RemotePartInstallationAuthority<'held>),
}

struct Replacement<'a, 'held> {
    source: &'a EncodedContextualCommand<'a>,
    cleanup: EncodedContextualCommand<'a>,
    prefix: MetadataCommandReplicaState,
    gate: Gate<'a, 'held>,
}

impl Gate<'_, '_> {
    fn node(&self) -> u32 {
        match self {
            Self::Embedded { request, .. } => request.node_id().as_u32(),
            Self::Remote(authority) => authority.node().as_u32(),
        }
    }
    fn require_effect(&self, pg: &PgStore) -> Result<(), StoreError> {
        match self {
            Self::Embedded {
                request,
                authority,
                attempt,
            } => {
                attempt.require_request(request)?;
                authority.require_abandoned_part_installation(attempt)?;
                authority.require_effect(pg, request)
            }
            Self::Remote(authority) => authority.require_store(pg),
        }
    }
}

impl CompletePublicationRequest<'_> {
    pub(in crate::node_runtime) fn install_abandoned_part(
        &self,
        pg: &PgStore,
        authority: &EmbeddedPublicationAuthority<'_>,
        attempt: &AbandonedPartInstallation<'_, '_>,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompletePublicationError> {
        Replacement {
            source: &self.command,
            cleanup: attempt
                .cleanup()
                .map_err(Failure::from)
                .map_err(CompletePublicationError)?,
            prefix: attempt.prefix(),
            gate: Gate::Embedded {
                request: self,
                authority,
                attempt,
            },
        }
        .install(
            pg,
            #[cfg(test)]
            hook,
        )
    }
}

impl PgStore {
    pub(in crate::node_runtime) fn install_remote_abandoned_part(
        &self,
        authority: &RemotePartInstallationAuthority<'_>,
        #[cfg(test)] hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompletePublicationError> {
        authority.require_store(self)?;
        let malformed = |_| {
            CompletePublicationError(Failure::Store(StoreError::RouteCapabilitySubjectMismatch {
                operation: "abandoned part retained preparation encoding",
            }))
        };
        let request = wire::decode_request(authority.request()).map_err(malformed)?;
        let invalid_context = |_| StoreError::RouteCapabilitySubjectMismatch {
            operation: "abandoned part retained context encoding",
        };
        let source = ContextualCommand::decode_command(
            request.source,
            request.source_checksum,
            authority.topology(),
        )
        .map_err(invalid_context)?;
        let request = wire::encode_request(request).map_err(malformed)?;
        let response = request
            .decode_response(authority.response())
            .map_err(malformed)?;
        let cleanup = ContextualCommand::decode_command(
            response.command.command,
            response.command.checksum,
            authority.topology(),
        )
        .map_err(invalid_context)?;
        let source = source.encode_command().map_err(invalid_context)?;
        let cleanup = cleanup.encode_command().map_err(invalid_context)?;
        authority.require_source(
            self,
            source.id(),
            source.command_sha256(),
            source.checksum_crc64(),
            source.topology(),
        )?;
        if cleanup.bytes() != response.command.command
            || cleanup.command_sha256() != response.command_sha256
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "abandoned part canonical cleanup",
            }
            .into());
        }
        Replacement {
            source: &source,
            cleanup,
            prefix: response.prefix,
            gate: Gate::Remote(authority),
        }
        .install(
            self,
            #[cfg(test)]
            hook,
        )
    }
}

impl Replacement<'_, '_> {
    fn install(
        &self,
        pg: &PgStore,
        #[cfg(test)] mut hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<(), CompletePublicationError> {
        let require_effect = || self.gate.require_effect(pg);
        pg.require_usable_connection()?;
        require_effect()?;
        if !pg.conn.is_autocommit() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "abandoned part replacement inside caller transaction",
            }
            .into());
        }
        let cleanup = &self.cleanup;
        let source = &self.source;
        let transaction =
            MetadataTransaction::begin(pg, "begin abandoned part pending replacement")?;
        let result = (|| -> Result<(), Failure> {
            let node = self.gate.node();
            let conflict = || StoreError::MetadataCommandLogConflict {
                node_id: node,
                pg_id: pg.pg_id(),
                cluster_epoch: source.id().cluster_epoch(),
                log_index: source.id().log_index().get(),
            };
            let pending = pg
                .load_complete_pending_in_open_transaction(node, source.topology())?
                .ok_or_else(conflict)?;
            let current = pending.context.encode_command().map_err(|_| conflict())?;
            if current.bytes() == cleanup.bytes() {
                // The inspection above revalidated exact scope and all indexes,
                // using retained state even if cleanup has already applied.
                // Never rewrite a started marker or repair damaged protection.
                require_effect()?;
            } else {
                if current.bytes() != source.bytes()
                    || pending.observation.publication_started
                    || !matches!(
                        pending.observation.terminal,
                        MetadataCommandStartupDisposition::Abandoned { .. }
                    )
                    || pg.metadata_command_replica_state()? != self.prefix
                    || cleanup.inspect_terminal_in_open_transaction(pg, node)?
                        != MetadataCommandStartupDisposition::Absent
                {
                    return Err(conflict().into());
                }
                match &self.gate {
                    Gate::Embedded { attempt, .. } => {
                        attempt.require_fresh_closure(pg, node, &current)?
                    }
                    Gate::Remote(authority) => {
                        let fresh =
                            current.rederive_receiver_part_cleanup(authority, pg, cleanup.id())?;
                        let fresh = fresh.encode_command().map_err(|_| conflict())?;
                        if fresh.bytes() != cleanup.bytes() {
                            return Err(conflict().into());
                        }
                    }
                }
                let scope = PendingInstallationTransaction::new(pg);
                let replacement = PendingInstallation::Complete {
                    direct: None,
                    command: cleanup,
                    topology: source.topology(),
                };
                let projection = replacement.prepare(&scope, node)?;
                let PendingShardScavengerReferencePages {
                    placed_reference_count,
                    placed_pages,
                    reclaim_reference_count,
                    reclaim_pages,
                } = projection.pages();
                let mut update = pg.conn.prepare_cached(
                    "UPDATE metadata_command_pending_slot SET cluster_epoch = ?1, pg_id = ?2, log_index = ?3, command_checksum = ?4, command_bytes = ?5, scope_bucket = ?6, publication_started = 0, placed_segment_reference_count = ?7, reclaim_reference_count = ?8 WHERE singleton = 0 AND cluster_epoch = ?9 AND pg_id = ?10 AND log_index = ?11 AND command_checksum = ?12 AND command_bytes = ?13 AND scope_bucket = ?14 AND publication_started = 0"
                ).map_err(|e| database("prepare abandoned part pending replacement", e))?;
                #[cfg(test)]
                hook("before-effect")?;
                require_effect()?;
                let changed = update
                    .execute(params![
                        cleanup.id().cluster_epoch().get() as i64,
                        cleanup.id().pg_id().get(),
                        cleanup.id().log_index().get() as i64,
                        cleanup.checksum_crc64() as i64,
                        cleanup.bytes(),
                        cleanup.scope_bucket(),
                        *placed_reference_count,
                        *reclaim_reference_count,
                        source.id().cluster_epoch().get() as i64,
                        source.id().pg_id().get(),
                        source.id().log_index().get() as i64,
                        source.checksum_crc64() as i64,
                        source.bytes(),
                        source.scope_bucket(),
                    ])
                    .map_err(|e| database("replace abandoned part pending slot", e))?;
                if changed != 1 {
                    return Err(conflict().into());
                }
                drop(update);
                #[cfg(test)]
                hook("after-slot")?;
                pg.replace_pending_placed_reference_pages(*placed_reference_count, placed_pages)?;
                pg.replace_pending_reclaim_reference_pages(
                    *reclaim_reference_count,
                    reclaim_pages,
                )?;
                projection.install(pg)?;
            }
            #[cfg(test)]
            hook("before-commit")?;
            require_effect()?;
            Ok(())
        })();
        finish_transaction(
            transaction,
            result,
            "commit abandoned part pending replacement",
        )?;
        #[cfg(test)]
        hook("after-commit")?;
        Ok(())
    }
}
