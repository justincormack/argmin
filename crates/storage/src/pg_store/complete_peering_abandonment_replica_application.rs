// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Inspect one complete successor in a read-only snapshot under authenticated
//! peer admission. Applying the successor is still a test-only candidate.

use super::*;
#[cfg(test)]
use crate::node_runtime::pg_store::metadata_transaction::{
    with_rollback_error, MetadataTransaction,
};
#[cfg(test)]
use payload_staging::ApplicationError;
use payload_staging::{ContextError, EncodedContextualCommand};

#[derive(Clone, Copy)]
pub(in crate::node_runtime::pg_store) struct PeeringReplicaInput<'a> {
    pub(in crate::node_runtime::pg_store) node: NodeId,
    pub(in crate::node_runtime::pg_store) topology: &'a PgTopology,
    pub(in crate::node_runtime::pg_store) source: &'a ContextualCommand,
    pub(in crate::node_runtime::pg_store) successor: &'a ContextualCommand,
    pub(in crate::node_runtime::pg_store) report: PendingMetadataCommandRecovery,
    pub(in crate::node_runtime::pg_store) tip: PgMetadataProof,
    pub(in crate::node_runtime::pg_store) deadline: Instant,
    pub(in crate::node_runtime::pg_store) fence: AdmittedRouteEffectFence,
}

const OPERATION: &str = "apply Peering abandonment replica successor";

/// Read-only classification of one exact complete successor, not a lease,
/// dispatch acknowledgement or authority to skip receiver-side revalidation.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::node_runtime::pg_store) enum PeeringReplicaRestartProgress {
    HistoricalTip(MetadataCommandReplicaState),
    Applied(MetadataCommandReplicaState),
}

struct PeeringReplicaEvidence<'a> {
    input: PeeringReplicaInput<'a>,
    encoded_source: EncodedContextualCommand<'a>,
    encoded: EncodedContextualCommand<'a>,
}

fn context_error(error: ContextError) -> StoreError {
    match error {
        ContextError::Abandonment(payload_staging::AbandonmentError::Store(error)) => error,
        other => StoreError::ShardScavengerScanIncomplete {
            context: OPERATION,
            errors: other.to_string(),
        },
    }
}

#[cfg(test)]
fn application_error(error: ApplicationError) -> StoreError {
    match error {
        ApplicationError::Abandonment(payload_staging::AbandonmentError::Store(error)) => error,
        other => StoreError::ShardScavengerScanIncomplete {
            context: OPERATION,
            errors: other.to_string(),
        },
    }
}

impl PgStore {
    #[cfg(test)]
    pub(in crate::node_runtime) fn apply_received_peering_replica_delivery(
        &self,
        authority: &crate::node_runtime::server::ReceivedPeeringReplicaAuthority<'_>,
    ) -> Result<MetadataCommandReplicaState, StoreError> {
        let (request, topology, deadline, fence) = authority.require_store(self)?;
        with_replica_input(request, topology, deadline, fence, |input| {
            self.test_apply_peering_abandonment_replica(input, |_| Ok(()))
        })
    }

    pub(in crate::node_runtime) fn inspect_received_peering_replica_progress(
        &self,
        authority: &crate::node_runtime::server::ReceivedPeeringReplicaProbe<'_>,
    ) -> Result<crate::storage_rpc::complete_peering_replica_delivery::Progress, StoreError> {
        use crate::storage_rpc::complete_peering_replica_delivery::Progress;
        let (request, topology, deadline, fence) = authority.require_store(self)?;
        with_replica_input(request, topology, deadline, fence, |input| {
            match self.inspect_peering_replica_progress(input)? {
                PeeringReplicaRestartProgress::HistoricalTip(state)
                    if state == request.old_prefix =>
                {
                    Ok(Progress::HistoricalTip)
                }
                PeeringReplicaRestartProgress::Applied(state) => Ok(Progress::Applied(state)),
                _ => Err(StoreError::RouteCapabilitySubjectMismatch {
                    operation: OPERATION,
                }),
            }
        })
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_apply_peering_abandonment_replica(
        &self,
        input: PeeringReplicaInput<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, StoreError> {
        let mut work = PrefixValidationWork::new(input.deadline, input.fence);
        let evidence = self.prepare_peering_replica_evidence(input, &mut work)?;
        let node_id = evidence.input.node.as_u32();
        let destination = evidence.input.fence.cluster_epoch();
        let identity = TerminalCommandIdentity::complete(&evidence.encoded);
        let application = evidence
            .encoded
            .application(evidence.input.topology)
            .map_err(application_error)?;

        // Declare before the SQL owner so unwind tears down SQL first.
        let mut replacement = None;
        let transaction =
            MetadataTransaction::begin(self, "begin Peering abandonment replica apply")?;
        let mut hook = hook;
        let result = (|| {
            let old = match self.classify_peering_replica_in_transaction(&evidence, &mut work)? {
                PeeringReplicaRestartProgress::Applied(state) => return Ok((state, None)),
                PeeringReplicaRestartProgress::HistoricalTip(state) => state,
            };
            hook("before-reset")?;
            self.require_unpinned_peering_retirement_history()?;
            work.check()?;
            // Unaccepted/replayed input cannot rotate the allocator. Once
            // replacement begins, SQL rollback does not revive its old identity.
            replacement = Some(self.allocation_lifetime.begin_replacement()?);
            self.complete_prefix_validation.invalidate();
            self.update_metadata_command_replica_state_preserving_digest(
                destination,
                0,
                0,
                old.state_digest,
            )?;
            hook("after-reset")?;
            work.check()?;
            application
                .apply_peering_abandonment_in_open_transaction(self, node_id, &work)
                .map_err(application_error)?;
            work.check()?;
            let record = self.record_metadata_command_identity_applied_inner(node_id, &identity)?;
            hook("before-commit")?;
            work.check()?;
            Ok((record.state, Some(record.digest_revision)))
        })();
        let (state, fresh) = match result {
            Ok(result) => {
                transaction.commit("commit Peering abandonment replica apply")?;
                result
            }
            Err(error) => return Err(with_rollback_error(error, transaction.rollback())),
        };
        if let Some(revision) = fresh {
            self.mark_metadata_state_digest_clean_at_revision(revision);
            replacement
                .expect("fresh apply must own replacement")
                .complete()?;
            hook("after-commit")?;
        }
        Ok(state)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_inspect_peering_replica_progress(
        &self,
        input: PeeringReplicaInput<'_>,
    ) -> Result<PeeringReplicaRestartProgress, StoreError> {
        self.inspect_peering_replica_progress(input)
    }

    fn inspect_peering_replica_progress(
        &self,
        input: PeeringReplicaInput<'_>,
    ) -> Result<PeeringReplicaRestartProgress, StoreError> {
        let mut work = PrefixValidationWork::new(input.deadline, input.fence);
        let evidence = self.prepare_peering_replica_evidence(input, &mut work)?;
        let snapshot = self.command_build_snapshot().map_err(snapshot_error)?;
        let progress = self.classify_peering_replica_in_transaction(&evidence, &mut work)?;
        snapshot.finish().map_err(snapshot_error)?;
        work.check()?;
        Ok(progress)
    }

    fn prepare_peering_replica_evidence<'a>(
        &self,
        input: PeeringReplicaInput<'a>,
        work: &mut PrefixValidationWork,
    ) -> Result<PeeringReplicaEvidence<'a>, StoreError> {
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        work.check()?;
        self.require_usable_connection()?;
        let destination = input.fence.cluster_epoch();
        let pg = PgId::new(self.pg_id);
        let pending = input.report.pending();
        if !self.conn.is_autocommit()
            || input.node == input.report.reporting_node_id()
            || input.successor.id()
                != MetadataCommandId::new(destination, pg, MetadataCommandLogIndex::new(1).unwrap())
            || input.source.id().pg_id() != pg
            || !input.source.is_reported_upload_part_finalization()
            || input.source.id().cluster_epoch() != pending.cluster_epoch()
            || input.source.id().log_index().get() != pending.log_index()
            || pending.cluster_epoch() >= destination
        {
            return Err(mismatch());
        }
        let encoded_source = input.source.encode_command().map_err(|_| mismatch())?;
        if encoded_source.checksum_crc64() != pending.command_checksum()
            || encoded_source.command_sha256() != pending.command_sha256()
            || encoded_source.topology() != input.topology
        {
            return Err(mismatch());
        }
        input
            .successor
            .require_peering_restart_source(pending)
            .map_err(context_error)?;
        let encoded = input.successor.encode_command().map_err(|_| mismatch())?;
        if encoded.topology() != input.topology {
            return Err(mismatch());
        }
        work.row(encoded.bytes().len())?;
        Ok(PeeringReplicaEvidence {
            input,
            encoded_source,
            encoded,
        })
    }

    fn classify_peering_replica_in_transaction(
        &self,
        evidence: &PeeringReplicaEvidence<'_>,
        work: &mut PrefixValidationWork,
    ) -> Result<PeeringReplicaRestartProgress, StoreError> {
        let input = &evidence.input;
        let node_id = input.node.as_u32();
        let destination = input.fence.cluster_epoch();
        let id = input.successor.id();
        let identity = TerminalCommandIdentity::complete(&evidence.encoded);
        let conflict = || identity.conflict(node_id, self.pg_id);
        work.check()?;
        self.charge_peering_restart_terminal_evidence(
            input.report.pending().cluster_epoch(),
            work,
        )?;
        let settled = self.metadata_command_replica_state()?;
        if settled.cluster_epoch != destination {
            let old = self
                .validate_peering_abandonment_source_in_transaction(
                    input.topology,
                    input.source,
                    &SourceInspection {
                        node: input.node,
                        report: input.report,
                        tip: input.tip,
                        fence: input.fence,
                        deadline: input.deadline,
                    },
                    work,
                )
                .map_err(|error| match error {
                    CompleteSettledPrefixError::Store(error) => error,
                    other => StoreError::ShardScavengerScanIncomplete {
                        context: OPERATION,
                        errors: other.to_string(),
                    },
                })?;
            input
                .successor
                .require_peering_restart_custody(self, node_id, false, work)
                .map_err(context_error)?;
            work.check()?;
            return Ok(PeeringReplicaRestartProgress::HistoricalTip(old));
        }

        self.require_empty_peering_replica_pending(work, conflict)?;
        self.charge_peering_restart_terminal_evidence(destination, work)?;
        self.validate_complete_prefix_storage(node_id, input.topology, &settled, Some(work))?;
        let Some((false, 0, applied_hash)) =
            self.exact_terminal_metadata_command(node_id, &identity)?
        else {
            return Err(conflict());
        };
        if settled.applied_log_index != 1 || settled.applied_log_hash.value() != applied_hash {
            return Err(conflict());
        }
        // A receipt alone cannot certify the bridge's pre-state digest.
        let link = self.query_row_cached_optional(
            "SELECT pre_state_digest, post_state_digest FROM metadata_command_log
             WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = 1",
            params![destination.get() as i64, self.pg_id],
            "inspect Peering abandonment replica bridge digests",
            |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
        )?;
        if link
            != Some((
                Some(input.tip.state_digest().value() as i64),
                Some(settled.state_digest.value() as i64),
            ))
            || metadata_command_log_hash(
                destination,
                id.pg_id(),
                id.log_index(),
                0,
                identity.record(false).0,
            )
            .value()
                != applied_hash
        {
            return Err(conflict());
        }
        self.require_exact_peering_tombstone_at_tip(
            node_id,
            &evidence.encoded_source,
            input.tip,
            work,
        )?;
        input
            .successor
            .require_peering_restart_custody(self, node_id, true, work)
            .map_err(context_error)?;
        work.check()?;
        Ok(PeeringReplicaRestartProgress::Applied(settled))
    }
}

fn with_replica_input<T>(
    request: crate::storage_rpc::complete_peering_replica_delivery::Request<'_>,
    topology: &PgTopology,
    deadline: Instant,
    fence: AdmittedRouteEffectFence,
    action: impl FnOnce(PeeringReplicaInput<'_>) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let successor =
        ContextualCommand::decode_command(request.successor, request.successor_checksum, topology)
            .map_err(|_| StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            })?;
    let source = successor
        .peering_replica_source(request.source.pending())
        .map_err(context_error)?;
    action(PeeringReplicaInput {
        node: request.route.node,
        topology,
        source,
        successor: &successor,
        report: request.source,
        tip: PgMetadataProof::from_carriers(
            request.old_prefix.applied_log_index,
            request.old_prefix.applied_log_hash,
            request.old_prefix.state_digest,
        ),
        deadline,
        fence,
    })
}

fn snapshot_error(error: MetadataError) -> StoreError {
    StoreError::ShardScavengerScanIncomplete {
        context: "inspect Peering abandonment replica restart progress",
        errors: error.to_string(),
    }
}
