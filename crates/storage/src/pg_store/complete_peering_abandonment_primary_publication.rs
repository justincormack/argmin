// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! First publication under the same authenticated primary section that
//! installed the Peering bridge. Restart admission and replica transport
//! must return through their own authenticated boundaries.

use super::*;
use crate::node_runtime::clients::UnixStorageNodeClient;
use crate::node_runtime::pg_store::metadata_transaction::{
    with_rollback_error, MetadataTransaction,
};
use crate::node_runtime::pg_store::payload_staging::EncodedContextualCommand;
use crate::node_runtime::pg_store::{ApplicationObservation, CompleteApplicationSendError};
use crate::storage_rpc::complete_peering_replica_delivery::PreparedRequest;

const OPERATION: &str = "mark Peering abandonment primary publication started";

#[path = "complete_peering_abandonment_primary_application.rs"]
mod application;
pub(in crate::node_runtime::pg_store) use application::PeeringFinalizerReleasePermit;

/// Observed the exact marker commit. It borrows the installed command and
/// hence the original selected section; it says nothing about any replica.
pub(in crate::node_runtime) struct PublishedPeeringPrimary<'a, 'section, 'route> {
    installed: &'a InstalledPeeringPrimary<'section, 'route>,
}

impl<'section, 'route> PublishedPeeringPrimary<'_, 'section, 'route> {
    pub(in crate::node_runtime) fn identity(&self) -> PendingMetadataCommandObservation {
        self.installed.successor.identity
    }

    pub(in crate::node_runtime) fn replica_delivery(
        &self,
        recipient: NodeId,
    ) -> Result<PeeringReplicaDelivery<'_, 'section, 'route>, StoreError> {
        self.installed.require_replica_member(recipient)?;
        Ok(PeeringReplicaDelivery {
            installed: self.installed,
            recipient,
        })
    }
}

impl<'a, 'section, 'route> PublishedPeeringPrimary<'a, 'section, 'route> {
    pub(super) fn for_applied_restart(
        installed: &'a InstalledPeeringPrimary<'section, 'route>,
    ) -> Result<Self, StoreError> {
        if !matches!(installed.authority, PrimaryWork::Restarted(section) if section.report().phase() == PeeringSuccessorPhase::Applied)
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: OPERATION,
            });
        }
        Ok(Self { installed })
    }
}

/// Sender-side evidence, not receiver admission. There is no constructor
/// from a standalone envelope, reported prefix, or asserted marker flag.
pub(in crate::node_runtime) struct PeeringReplicaDelivery<'a, 'section, 'route> {
    installed: &'a InstalledPeeringPrimary<'section, 'route>,
    recipient: NodeId,
}

pub(in crate::node_runtime) struct PeeringReplicaDeliverySubject<'a> {
    pub(in crate::node_runtime) pg: PgId,
    pub(in crate::node_runtime) epoch: ClusterEpoch,
    pub(in crate::node_runtime) topology: &'a PgTopology,
    pub(in crate::node_runtime) report: PendingMetadataCommandRecovery,
    pub(in crate::node_runtime) cluster: &'a str,
    pub(in crate::node_runtime) authority: crate::control_plane::AuthorityIncarnation,
    pub(in crate::node_runtime) cohort: [u8; 32],
    pub(in crate::node_runtime) sender_deadline: Instant,
}

#[derive(Clone, Copy)]
pub(super) enum RemoteProgress {
    Unsent,
    Unconfirmed,
    Applied(MetadataCommandReplicaState),
}

/// Only the marked owner can create an attempt. The client cannot supply
/// bytes or assign confirmation to another delivery.
pub(in crate::node_runtime) struct PeeringReplicaRemoteAttempt<'a> {
    delivery: &'a PeeringReplicaDelivery<'a, 'a, 'a>,
    client: &'a UnixStorageNodeClient,
    prepared: PreparedRequest,
    deadline: Instant,
    previous: RemoteProgress,
}

impl PeeringReplicaRemoteAttempt<'_> {
    pub(in crate::node_runtime) fn require_client(
        &self,
        client: &UnixStorageNodeClient,
    ) -> Result<(), StoreError> {
        if !std::ptr::eq(self.client, client) {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "dispatch exact Peering replica delivery",
            });
        }
        self.delivery
            .installed
            .authority
            .require_replica_client(self.delivery.recipient, client)?;
        if crate::clock::current_time_millis()
            >= self.delivery.cutoff().portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "dispatch exact Peering replica delivery",
            });
        }
        Ok(())
    }

    pub(in crate::node_runtime) fn bytes(&self) -> &[u8] {
        self.prepared.bytes()
    }

    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(in crate::node_runtime) fn not_sent(
        self,
        error: StoreError,
    ) -> CompleteApplicationSendError {
        self.delivery.set_progress(self.previous);
        CompleteApplicationSendError::NotSent(error)
    }

    pub(in crate::node_runtime) fn confirm(
        self,
        response: &[u8],
    ) -> Result<MetadataCommandReplicaState, CompleteApplicationSendError> {
        let state = self
            .prepared
            .decode_confirmation(response)
            .map_err(|error| {
                CompleteApplicationSendError::Unconfirmed(
                    StoreError::ShardScavengerScanIncomplete {
                        context: "confirm exact Peering replica delivery",
                        errors: error.to_string(),
                    },
                )
            })?;
        self.delivery.set_progress(RemoteProgress::Applied(state));
        Ok(state)
    }
}

impl PeeringReplicaDelivery<'_, '_, '_> {
    fn progress(&self) -> RemoteProgress {
        self.installed
            .replica_progress
            .borrow()
            .get(&self.recipient)
            .copied()
            .unwrap_or(RemoteProgress::Unsent)
    }

    fn set_progress(&self, progress: RemoteProgress) {
        self.installed
            .replica_progress
            .borrow_mut()
            .insert(self.recipient, progress);
    }

    pub(in crate::node_runtime) fn remote_observation(&self) -> ApplicationObservation {
        match self.progress() {
            RemoteProgress::Unsent => ApplicationObservation::NoAttemptObserved,
            RemoteProgress::Unconfirmed => ApplicationObservation::Unconfirmed,
            RemoteProgress::Applied(_) => ApplicationObservation::Applied,
        }
    }

    pub(in crate::node_runtime) fn send_remote(
        &self,
        client: &UnixStorageNodeClient,
    ) -> Result<MetadataCommandReplicaState, CompleteApplicationSendError> {
        self.installed
            .authority
            .require_replica_client(self.recipient, client)
            .map_err(CompleteApplicationSendError::NotSent)?;
        let previous = self.progress();
        if let RemoteProgress::Applied(state) = previous {
            return Ok(state);
        }
        let (_, _, _, deadline, _) = self.installed.inputs();
        let prepared = self
            .prepare_remote_payload()
            .map_err(CompleteApplicationSendError::NotSent)?;
        // Default to uncertainty before handing the attempt to transport.
        // Only a proven pre-send failure may restore the earlier observation.
        self.set_progress(RemoteProgress::Unconfirmed);
        client.send_peering_replica_delivery(PeeringReplicaRemoteAttempt {
            delivery: self,
            client,
            prepared,
            deadline,
            previous,
        })
    }

    /// Serialize the real candidate without minting receiver admission.
    pub(in crate::node_runtime) fn test_prepare_remote_payload(
        &self,
    ) -> Result<PreparedRequest, StoreError> {
        self.prepare_remote_payload()
    }

    fn prepare_remote_payload(&self) -> Result<PreparedRequest, StoreError> {
        let subject = self.require_primary()?;
        let cutoff = self.cutoff();
        let check_deadline = || {
            if Instant::now() >= subject.sender_deadline
                || crate::clock::current_time_millis() >= cutoff.portable_wall_valid_until_ms
            {
                return Err(StoreError::OperationDeadlineExceeded {
                    context: "prepare Peering abandonment replica payload",
                });
            }
            Ok(())
        };
        check_deadline()?;
        let successor = &self.installed.successor;
        let prepared = crate::storage_rpc::complete_peering_replica_delivery::Request {
            route: crate::storage_rpc::complete_settled_prefix::Request {
                node: self.recipient,
                epoch: subject.epoch,
                pg: subject.pg,
                deadline: cutoff,
                topology: crate::storage_rpc::complete_settled_prefix::topology_digest(
                    subject.topology,
                ),
            },
            authority: subject.authority,
            cohort: subject.cohort,
            source: subject.report,
            old_prefix: self.installed.old_prefix,
            successor_checksum: successor.identity.command_checksum(),
            successor_sha256: successor.identity.command_sha256(),
            successor: &successor.bytes,
        }
        .prepare()
        .map_err(validation_error)?;
        self.installed.require_replica_member(self.recipient)?;
        check_deadline()?;
        Ok(prepared)
    }

    pub(in crate::node_runtime) fn recipient(&self) -> NodeId {
        self.recipient
    }

    pub(in crate::node_runtime) fn require_primary(
        &self,
    ) -> Result<PeeringReplicaDeliverySubject<'_>, StoreError> {
        self.installed.require_replica_member(self.recipient)?;
        let (topology, report, _, sender_deadline, _) = self.installed.inputs();
        let (cluster, incarnation, cohort) =
            self.installed
                .signed_cohort()
                .ok_or(StoreError::RouteCapabilitySubjectMismatch {
                    operation: "deliver Peering successor without signed primary selection",
                })?;
        Ok(PeeringReplicaDeliverySubject {
            pg: PgId::new(self.installed.pg.pg_id()),
            epoch: self.installed.successor.identity.cluster_epoch(),
            topology,
            report,
            cluster,
            authority: incarnation,
            cohort,
            sender_deadline,
        })
    }

    pub(in crate::node_runtime) fn cutoff(&self) -> StorageRpcOperationDeadline {
        self.installed.delivery_cutoff
    }

    pub(in crate::node_runtime) fn apply_admitted_replica(
        &self,
        authority: &crate::node_runtime::server::PeeringReplicaWriteAuthority<'_>,
        hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<MetadataCommandReplicaState, StoreError> {
        let (replica, deadline, fence) = authority.require_delivery(self)?;
        let installed = self.installed;
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: "deliver exact Peering abandonment successor",
        };
        let (topology, report, tip, _, _) = installed.inputs();
        let work = PrefixValidationWork::new(deadline, fence);
        work.check()?;
        let identity = installed.successor.identity;
        let bytes = installed.successor.bytes.as_slice();
        if checksum::sha256::digest(bytes) != identity.command_sha256() {
            return Err(mismatch());
        }
        let successor =
            ContextualCommand::decode_command(bytes, identity.command_checksum(), topology)
                .map_err(|_| mismatch())?;
        let source = successor
            .peering_replica_source(report.pending())
            .map_err(with_context_error)?;
        work.check()?;
        replica.test_apply_peering_abandonment_replica(
            super::super::PeeringReplicaFixtureInputs {
                node: self.recipient,
                topology,
                source,
                successor: &successor,
                report,
                tip,
                deadline,
                fence,
            },
            hook,
        )
    }
}

fn validation_error(error: impl std::fmt::Display) -> StoreError {
    StoreError::ShardScavengerScanIncomplete {
        context: OPERATION,
        errors: error.to_string(),
    }
}

fn with_context_error(error: ContextError) -> StoreError {
    match error {
        ContextError::Abandonment(payload_staging::AbandonmentError::Store(error)) => error,
        other => validation_error(other),
    }
}

impl<'section, 'route> InstalledPeeringPrimary<'section, 'route> {
    fn require_exact_primary_marker(
        &self,
        encoded: &EncodedContextualCommand<'_>,
        node: u32,
    ) -> Result<bool, StoreError> {
        match self.exact_primary_marker(encoded)? {
            Some(0) => Ok(false),
            Some(1) => Ok(true),
            _ => Err(TerminalCommandIdentity::complete(encoded).conflict(node, self.pg.pg_id)),
        }
    }

    fn exact_primary_marker(
        &self,
        encoded: &EncodedContextualCommand<'_>,
    ) -> Result<Option<i64>, StoreError> {
        let id = encoded.id();
        self.pg.query_row_cached_optional(
            "SELECT publication_started FROM metadata_command_pending_slot
             WHERE singleton = 0 AND cluster_epoch = ?1 AND pg_id = ?2 AND log_index = 1
               AND command_checksum = ?3 AND command_bytes = ?4 AND scope_bucket = ?5",
            params![
                id.cluster_epoch().get() as i64,
                id.pg_id().get(),
                self.successor.identity.command_checksum() as i64,
                self.successor.bytes.as_slice(),
                encoded.scope_bucket(),
            ],
            "inspect exact Peering primary publication marker",
            |row| row.get::<_, i64>(0),
        )
    }

    pub(in crate::node_runtime) fn test_start_publication(
        &self,
        mut hook: impl FnMut(&'static str) -> Result<(), StoreError>,
    ) -> Result<PublishedPeeringPrimary<'_, 'section, 'route>, StoreError> {
        let pg = self.pg;
        let authority = self.authority;
        let (topology, report, tip, deadline, fence) = self.inputs();
        let node = report.reporting_node_id().as_u32();
        let original = report.pending();
        let expected = self.successor.identity;
        let mismatch = || StoreError::RouteCapabilitySubjectMismatch {
            operation: OPERATION,
        };
        pg.require_usable_connection()?;
        authority.require_effect(pg)?;
        if !pg.conn.is_autocommit() {
            return Err(mismatch());
        }
        let mut work = PrefixValidationWork::new(deadline, fence);
        work.row(self.successor.bytes.len())?;
        // The holder supplies the exact bytes returned by successful
        // installation, not a fresh projection of whichever slot is present.
        let successor = ContextualCommand::decode_command(
            &self.successor.bytes,
            expected.command_checksum(),
            topology,
        )
        .map_err(|_| mismatch())?;
        successor
            .require_peering_restart_source(original)
            .map_err(with_context_error)?;
        let encoded = successor.encode_command().map_err(|_| mismatch())?;
        let id = encoded.id();
        if encoded.bytes() != self.successor.bytes
            || encoded.checksum_crc64() != expected.command_checksum()
            || encoded.command_sha256() != expected.command_sha256()
            || id.cluster_epoch() != self.successor.state.cluster_epoch
            || id.log_index().get() != 1
        {
            return Err(mismatch());
        }
        let identity = TerminalCommandIdentity::complete(&encoded);
        let conflict = || identity.conflict(node, pg.pg_id);
        let source = successor
            .peering_replica_source(original)
            .map_err(with_context_error)?;
        let source = source.encode_command().map_err(|_| mismatch())?;
        let application = encoded.application(topology).map_err(validation_error)?;

        let transaction = MetadataTransaction::begin(pg, "begin Peering primary publication")?;
        let result = (|| {
            authority.require_effect(pg)?;
            work.check()?;
            let state = pg.metadata_command_replica_state()?;
            if state != self.successor.state
                || state.applied_log_index != 0
                || state.applied_log_hash != MetadataCommandLogHash::genesis()
                || state.state_digest != tip.state_digest()
            {
                return Err(conflict());
            }
            pg.charge_peering_restart_terminal_evidence(original.cluster_epoch(), &mut work)?;
            pg.validate_complete_prefix_storage(node, topology, &state, Some(&mut work))?;
            pg.require_exact_peering_tombstone_at_tip(node, &source, tip, &mut work)?;
            // Compare the blob inside SQLite. A crossed row's arbitrary
            // bytes need not be copied or decoded just to reject it.
            let started = self.require_exact_primary_marker(&encoded, node)?;
            if let PrimaryWork::Restarted(section) = authority {
                let matches_selection = match section.report().phase() {
                    PeeringSuccessorPhase::Installed => !started,
                    PeeringSuccessorPhase::PublicationStarted => started,
                    PeeringSuccessorPhase::Applied => false,
                };
                if !matches_selection {
                    return Err(conflict());
                }
            }
            encoded.require_retained_pending_indexes_with_work(pg, node, topology, Some(&work))?;
            successor
                .require_peering_restart_custody(pg, node, false, &work)
                .map_err(with_context_error)?;
            if started {
                // A lost reply in this held section does not re-run the trial
                // or rewrite the marker, but must prove fresh exact custody.
                work.check()?;
                authority.require_effect(pg)?;
                return Ok(false);
            }

            hook("before-trial")?;
            pg.require_unpinned_peering_retirement_history()?;
            work.check()?;
            authority.require_effect(pg)?;
            let trial = MetadataTransaction::begin(pg, "trial Peering primary publication")?;
            let result = (|| {
                application
                    .apply_peering_abandonment_in_open_transaction(pg, node, &work)
                    .map_err(validation_error)?;
                work.check()?;
                hook("after-trial")
            })();
            match result {
                Ok(()) => trial.rollback()?,
                Err(error) => return Err(with_rollback_error(error, trial.rollback())),
            }
            hook("before-marker")?;
            authority.require_effect(pg)?;
            work.check()?;
            let changed = pg.execute_cached(
                "UPDATE metadata_command_pending_slot SET publication_started = 1
                 WHERE singleton = 0 AND cluster_epoch = ?1 AND pg_id = ?2 AND
                       log_index = 1 AND command_checksum = ?3 AND command_bytes = ?4 AND
                       scope_bucket = ?5 AND publication_started = 0",
                params![
                    id.cluster_epoch().get() as i64,
                    id.pg_id().get(),
                    expected.command_checksum() as i64,
                    self.successor.bytes.as_slice(),
                    encoded.scope_bucket()
                ],
                OPERATION,
            )?;
            if changed != 1 {
                return Err(conflict());
            }
            hook("before-commit")?;
            authority.require_effect(pg)?;
            work.check()?;
            Ok(true)
        })();
        let fresh = match result {
            Ok(fresh) => {
                transaction.commit("commit Peering primary publication marker")?;
                fresh
            }
            Err(error) => return Err(with_rollback_error(error, transaction.rollback())),
        };
        if fresh {
            hook("after-commit")?;
        }
        Ok(PublishedPeeringPrimary { installed: self })
    }
}
