// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! A bounded read result, not physical authority. Only the consuming terminal
//! handoff combines it with original publication custody. No descriptor escapes.

use super::*;
use crate::cluster::{CompleteFanoutRoute, EmbeddedPublicationSection};
use crate::node_client::{UnixStorageNodeClient, UnixStorageNodeMetadataCommandSession};
use crate::node_runtime::pg_store::{
    StagingWindowConfirmationError as Error, StagingWindowConfirmationObservation as Observation,
    StagingWindowConfirmationRequest,
};
use crate::types::AdmittedRouteEffectFence;
use crate::{ClusterEpoch, StoreError};
use std::time::Instant;

pub(in crate::node_runtime::pg_store) struct CapturedWindowRead {
    observation: Observation,
    deadline: Instant,
    portable_cutoff_ms: u64,
    fence: AdmittedRouteEffectFence,
    epoch: ClusterEpoch,
    remote_session: Option<crate::node_client::MetadataCommandSessionIdentity>,
    descriptor: super::super::super::StagingWindowInspectionDescription,
}

impl ContextualCommand {
    pub(in crate::node_runtime::pg_store) fn require_remote_append_installation(
        &self,
        previous: &StagingWindowConfirmationRequest<'_>,
        id: crate::metadata_command::MetadataCommandId,
        expected: &crate::metadata_command::AppendStreamSegmentCommand,
        placement: crate::node_runtime::payload_placement::PayloadPlacementInput<'_>,
        cutoff: u64,
    ) -> Result<(), Error> {
        let Input::Described(candidate) = &self.input else {
            return Err(Error::Window(
                "remote append installation context kind".into(),
            ));
        };
        let crate::metadata_command::MetadataCommandPayload::AppendStreamSegment(actual) =
            candidate.command().payload()
        else {
            return Err(Error::Window(
                "remote append installation command kind".into(),
            ));
        };
        if self.id() != id || actual.as_ref() != expected {
            return Err(Error::Window(
                "remote append installation command correspondence".into(),
            ));
        }
        let bound = candidate
            .bind(&self.topology)
            .map_err(|e| Error::Window(e.to_string()))?;
        previous.require_append_successor(
            &bound.pending_protection().confirmation_request(),
            placement,
            id.cluster_epoch(),
            cutoff,
        )
    }
}

impl CapturedWindowRead {
    pub(in crate::node_runtime::pg_store) fn stream_part_eof_expected(
        &self,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<crate::types::ExpectedStreamAppendState, Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .stream_part_eof_expected(expected)
    }

    pub(in crate::node_runtime::pg_store) fn capture_parked_put_abort_reply(
        &self,
        topology: &crate::PgTopology,
        expected: &crate::ExpectedStreamAppendState,
        reply: crate::storage_rpc::complete_applied::BorrowedRequest<'_>,
    ) -> Result<super::ContextualCommand, Error> {
        self.capture_parked_abort_reply(topology, expected, reply, false)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn capture_parked_part_abort_reply(
        &self,
        topology: &crate::PgTopology,
        expected: &crate::ExpectedStreamAppendState,
        reply: crate::storage_rpc::complete_applied::BorrowedRequest<'_>,
    ) -> Result<super::ContextualCommand, Error> {
        self.capture_parked_abort_reply(topology, expected, reply, true)
    }

    fn capture_parked_abort_reply(
        &self,
        topology: &crate::PgTopology,
        expected: &crate::ExpectedStreamAppendState,
        reply: crate::storage_rpc::complete_applied::BorrowedRequest<'_>,
        part: bool,
    ) -> Result<super::ContextualCommand, Error> {
        use crate::metadata_command::MetadataCommandPayload;
        self.require_valid()?;
        let invalid = || {
            Error::Window(if part {
                "parked UploadPart abort reply command correspondence".into()
            } else {
                "parked PUT abort reply command correspondence".into()
            })
        };
        let context =
            super::ContextualCommand::decode_command(reply.command, reply.checksum, topology)
                .map_err(|e| Error::Window(e.to_string()))?;
        let super::Input::Ordinary(envelope) = &context.input else {
            return Err(invalid());
        };
        let MetadataCommandPayload::AbortStreamUpload(abort) = envelope.payload() else {
            return Err(invalid());
        };
        let (session, proof_matches) = match (part, expected) {
            (false, crate::ExpectedStreamAppendState::PutObject { session, .. }) => (
                session,
                abort
                    .stream_create_bucket_write_reservation
                    .as_ref()
                    .zip(session.bucket_write_reservation.as_ref())
                    .is_some_and(|(actual, expected)| actual.has_same_stable_identity(expected)),
            ),
            (true, crate::ExpectedStreamAppendState::UploadPart { session, .. }) => (
                session,
                session.bucket_write_reservation.is_none()
                    && abort.stream_create_bucket_write_reservation.is_none(),
            ),
            _ => return Err(invalid()),
        };
        if envelope.id().pg_id() != reply.pg_id
            || envelope.id().cluster_epoch() != self.epoch
            || Some(envelope.id().log_index().get())
                != self.observation.prefix.applied_log_index.checked_add(1)
            || abort.session_id != session.session_id
            || abort.bucket != session.bucket
            || abort.key != session.key
            || !abort.has_consistent_segment_subjects()
            || !proof_matches
        {
            return Err(invalid());
        }
        Ok(context)
    }

    pub(in crate::node_runtime::pg_store) fn stream_put_eof_expected(
        &self,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<crate::types::ExpectedStreamAppendState, Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .stream_put_eof_expected(expected)
    }

    /// Rebind only after confirming the original frontier on the same held
    /// primary connection. A moved prefix needs the original terminal command
    /// and a complete, independently witnessed, unrelated suffix.
    pub(in crate::node_runtime::pg_store) fn reconfirm_parked_append<'anchor>(
        &mut self,
        released: &crate::node_client::CompletePrimaryReleaseReceipt,
        route: &CompleteFanoutRoute<'_>,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        (deadline, cutoff): (Instant, crate::storage_rpc::StorageRpcOperationDeadline),
        anchor: impl FnOnce() -> Result<
            crate::node_runtime::pg_store::CompletePublicationRequest<'anchor>,
            Error,
        >,
    ) -> Result<(), Error> {
        self.require_valid()?;
        let identity = self.remote_session.as_ref().ok_or_else(|| {
            Error::Window("parked re-entry requires a previously confirmed remote section".into())
        })?;
        released.require_identity(identity)?;
        let deadline = deadline.min(self.deadline);
        let cutoff = crate::storage_rpc::StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: cutoff
                .portable_wall_valid_until_ms
                .min(self.portable_cutoff_ms),
        };
        let window = self.descriptor.request(route.topology())?;
        let (fresh, deadline, cutoff) = route.inspect_staging_window_remote_with_cutoff(
            &window,
            client,
            session,
            deadline,
            Some(cutoff),
            #[cfg(test)]
            |_| {},
        )?;
        self.require_valid()?;
        route.require_valid()?;
        if fresh.witness != self.observation.witness {
            return Err(Error::PrefixDisagreement);
        }
        if fresh.prefix != self.observation.prefix {
            use crate::metadata_command::MetadataCommandLogIndex;
            use crate::storage_rpc::{
                complete_held_log as log, complete_settled_prefix as wire,
                complete_window_primary as primary_wire,
            };
            let parked = self.observation.prefix;
            let anchor = anchor()?;
            if fresh.witness.is_none()
                || parked.cluster_epoch != route.epoch()
                || fresh.prefix.cluster_epoch != parked.cluster_epoch
                || fresh.prefix.applied_log_index <= parked.applied_log_index
                || anchor.id().cluster_epoch() != parked.cluster_epoch
                || anchor.id().pg_id() != route.pg_id()
                || anchor.id().log_index().get() != parked.applied_log_index
            {
                return Err(Error::PrefixDisagreement);
            }
            let first = anchor.id().log_index();
            let last = MetadataCommandLogIndex::new(fresh.prefix.applied_log_index)
                .ok_or(Error::PrefixDisagreement)?;
            // Keep the freshly acquired section exclusively borrowed across
            // both range reads and the final primary frontier inspection.
            let mut held =
                session.borrow_complete_primary(client, route.pg_id(), route.epoch(), deadline)?;
            let scope = wire::Request {
                node: route.primary(),
                epoch: route.epoch(),
                pg: route.pg_id(),
                deadline: cutoff,
                topology: wire::topology_digest(route.topology()),
            };
            let witness = route.inspect_remote_append_witness_log(first, last, deadline, cutoff)?;
            let primary = held.inspect_held_primary_log(
                client,
                log::Request {
                    route: scope,
                    first,
                    last,
                },
            )?;
            primary
                .require_witnessed_parked_suffix(
                    &witness,
                    route.topology(),
                    window.object_subject(),
                    (parked, anchor.command_sha256()),
                    fresh.prefix,
                )
                .map_err(|error| Error::UnverifiedPrefixAdvance(error.to_string()))?;
            self.require_valid()?;
            route.require_valid()?;
            let descriptor = window.encode_descriptor()?;
            let reconciled = held.inspect_window_primary(
                primary_wire::Request {
                    route: scope,
                    descriptor: &descriptor,
                },
                fresh.witness,
            )?;
            if reconciled != fresh.prefix {
                return Err(Error::PrefixDisagreement);
            }
        }
        self.require_valid()?;
        route.require_valid()?;
        if Instant::now() >= deadline
            || crate::clock::current_time_millis() >= cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "parked append original inspection cutoff",
            }
            .into());
        }
        self.remote_session = Some(session.identity());
        self.observation = fresh;
        self.deadline = deadline;
        self.portable_cutoff_ms = cutoff.portable_wall_valid_until_ms;
        Ok(())
    }

    /// Consuming terminal handoff only: the publication owner has already
    /// confirmed every member and keeps the original route and command cutoff.
    pub(in crate::node_runtime::pg_store) fn into_remote_session_identity(
        self,
    ) -> Option<crate::node_client::MetadataCommandSessionIdentity> {
        self.remote_session
    }
    pub(in crate::node_runtime::pg_store) fn require_stream_put_contender_owner(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<(), Error> {
        self.require_valid()?;
        if self.remote_session.is_some() {
            return Err(Error::Window(
                "embedded contender cannot replace a remote window session".into(),
            ));
        }
        // A contender may advance the prefix, but cannot substitute the waiting
        // stream's exact durable owner, window, session or generation.
        self.descriptor
            .request(topology)?
            .stream_put_finalize_snapshot(pg, node, expected)?;
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn require_stream_part_contender_owner(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<(), Error> {
        self.require_valid()?;
        if self.remote_session.is_some() {
            return Err(Error::Window(
                "embedded contender cannot replace a remote window session".into(),
            ));
        }
        // Inspect a contender without adopting changed session/MPU authority or
        // advancing the waiting request's settled-prefix observation.
        self.descriptor
            .request(topology)?
            .stream_part_finalize_snapshot(pg, node, expected)?;
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn require_stream_put_terminal_snapshot(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        snapshot: &crate::StreamPutFinalizeStorageSnapshot,
    ) -> Result<(), Error> {
        self.require_valid()?;
        // An uncertain exact retry may already occupy the pending slot. Keep
        // the captured applied prefix, but do not require an empty slot here.
        if pg.metadata_command_replica_state()? != self.observation.prefix {
            return Err(Error::PrefixDisagreement);
        }
        let expected = crate::types::ExpectedStreamAppendState::PutObject {
            session: snapshot.session.clone(),
            generation_id: snapshot.generation_id,
        };
        let current = self
            .descriptor
            .request(topology)?
            .stream_put_finalize_snapshot(pg, node, &expected)?;
        if current != *snapshot {
            return Err(Error::Window("stream PUT terminal snapshot changed".into()));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn stream_put_terminal_command(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        request: &crate::node_runtime::pg_store::CompletePublicationRequest<'_>,
        snapshot: &crate::StreamPutFinalizeStorageSnapshot,
        input: &crate::StreamPutCommitInput,
    ) -> Result<crate::metadata_command::CommitDirectPutObjectCommand, Error> {
        let expected = crate::types::ExpectedStreamAppendState::PutObject {
            session: snapshot.session.clone(),
            generation_id: snapshot.generation_id,
        };
        let current = self.stream_put_finalize_snapshot(
            pg,
            request.node_id(),
            request.topology(),
            &expected,
        )?;
        if current != *snapshot {
            return Err(Error::Window("stream PUT terminal snapshot changed".into()));
        }
        self.descriptor
            .request(request.topology())?
            .stream_put_terminal_command(pg, snapshot, input)
    }

    pub(in crate::node_runtime::pg_store) fn require_stream_part_terminal_snapshot(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        snapshot: &crate::StreamUploadPartStorageSnapshot,
    ) -> Result<(), Error> {
        self.require_valid()?;
        // An exact uncertain retry may occupy the slot. Validate the original
        // applied prefix and all snapshot facts without requiring an empty slot.
        if pg.metadata_command_replica_state()? != self.observation.prefix {
            return Err(Error::PrefixDisagreement);
        }
        let expected = crate::types::ExpectedStreamAppendState::UploadPart {
            session: snapshot.auth_snapshot.session.clone(),
            upload: Box::new(snapshot.auth_snapshot.upload.clone()),
            part_generation_id: snapshot.part_generation_id,
        };
        let current = self
            .descriptor
            .request(topology)?
            .stream_part_finalize_snapshot(pg, node, &expected)?;
        if current != *snapshot {
            return Err(Error::Window(
                "stream UploadPart terminal snapshot changed".into(),
            ));
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn stream_part_terminal_command(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        request: &crate::node_runtime::pg_store::CompletePublicationRequest<'_>,
        snapshot: &crate::StreamUploadPartStorageSnapshot,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
        proof: &crate::metadata_command::BucketWriteReservationProof,
    ) -> Result<crate::metadata_command::CommitStreamPartCommand, Error> {
        let expected = crate::types::ExpectedStreamAppendState::UploadPart {
            session: snapshot.auth_snapshot.session.clone(),
            upload: Box::new(snapshot.auth_snapshot.upload.clone()),
            part_generation_id: snapshot.part_generation_id,
        };
        let current = self.stream_part_finalize_snapshot(
            pg,
            request.node_id(),
            request.topology(),
            &expected,
        )?;
        if current != *snapshot {
            return Err(Error::Window(
                "stream UploadPart terminal snapshot changed".into(),
            ));
        }
        self.descriptor
            .request(request.topology())?
            .stream_part_terminal_command(
                snapshot,
                input,
                checksum,
                proof,
                request.id().cluster_epoch(),
            )
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_refresh_evidence(
        &self,
        topology: &crate::PgTopology,
    ) -> (
        crate::metadata_command::MetadataCommandReplicaState,
        Vec<u8>,
        Instant,
        u64,
    ) {
        (
            self.observation.prefix,
            self.descriptor
                .request(topology)
                .unwrap()
                .encode_descriptor()
                .unwrap(),
            self.deadline,
            self.portable_cutoff_ms,
        )
    }
    /// The post-file session differs from the original physical confirmation
    /// session. Its identity comes from acknowledged custody, never reconnect.
    pub(in crate::node_runtime::pg_store) fn reinspect_direct_prefix_remote(
        &mut self,
        route: &CompleteFanoutRoute<'_>,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        identity: &crate::node_client::MetadataCommandSessionIdentity,
        deadline: Instant,
        cutoff: crate::storage_rpc::StorageRpcOperationDeadline,
    ) -> Result<(), Error> {
        self.require_valid()?;
        if self.remote_session.is_none() {
            return Err(Error::Window(
                "remote reinspection requires remote window custody".into(),
            ));
        }
        session.require_identity(identity)?;
        let cutoff = crate::storage_rpc::StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: cutoff
                .portable_wall_valid_until_ms
                .min(self.portable_cutoff_ms),
        };
        let (observation, _, _) = route.inspect_staging_window_remote_with_cutoff(
            &self.descriptor.request(route.topology())?,
            client,
            session,
            deadline.min(self.deadline),
            Some(cutoff),
            #[cfg(test)]
            |_| {},
        )?;
        self.require_valid()?;
        session.require_identity(identity)?;
        if Instant::now() >= deadline
            || crate::clock::current_time_millis() >= cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "remote direct reinspection original cutoff",
            }
            .into());
        }
        if observation.witness != self.observation.witness {
            return Err(Error::PrefixDisagreement);
        }
        // No descriptor, physical session, deadline, fence or issuer changes.
        self.observation = observation;
        Ok(())
    }

    /// Reconfirm only the observation after another command has settled. Keep
    /// the exact descriptor, issuer, both original cutoffs and effect fence.
    /// No new physical allocation or write authority is created.
    pub(in crate::node_runtime::pg_store) fn reinspect_stream_prefix_remote(
        &mut self,
        route: &CompleteFanoutRoute<'_>,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
    ) -> Result<(), Error> {
        self.require_valid()?;
        let identity = self.remote_session.as_ref().ok_or_else(|| {
            Error::Window("remote stream reinspection requires remote window custody".into())
        })?;
        session.require_identity(identity)?;
        let (observation, _, _) = route.inspect_staging_window_remote_with_cutoff(
            &self.descriptor.request(route.topology())?,
            client,
            session,
            self.deadline,
            Some(self.publication_cutoff()),
            #[cfg(test)]
            |_| {},
        )?;
        self.require_valid()?;
        session.require_identity(identity)?;
        if observation.witness != self.observation.witness {
            return Err(Error::PrefixDisagreement);
        }
        // Refresh only logical-prefix evidence, never physical allocation,
        // descriptor, session identity, issuer or either immutable cutoff.
        self.observation = observation;
        Ok(())
    }

    /// Embedded equivalent, without changing the origin transport.
    pub(in crate::node_runtime::pg_store) fn reinspect_prefix_embedded(
        &mut self,
        section: &EmbeddedPublicationSection<'_>,
        topology: &crate::PgTopology,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.require_valid()?;
        if self.remote_session.is_some() {
            return Err(Error::Window(
                "embedded reinspection cannot replace a remote window session".into(),
            ));
        }
        let request = self.descriptor.request(topology)?;
        let observation =
            section.reinspect_staging_window(&request, deadline.min(self.deadline))?;
        self.require_valid()?;
        self.observation = observation;
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn require_stream_part_terminal_response(
        &self,
        topology: &crate::PgTopology,
        snapshot: &crate::StreamUploadPartStorageSnapshot,
        input: &crate::StreamPartFinalizeInput<'_>,
        checksum: Option<&crate::ChecksumBytes>,
        proof: &crate::metadata_command::BucketWriteReservationProof,
        terminal: (
            crate::metadata_command::MetadataCommandId,
            &crate::metadata_command::CommitStreamPartCommand,
        ),
    ) -> Result<(), Error> {
        let (id, command) = terminal;
        self.require_valid()?;
        if id.cluster_epoch() != self.epoch
            || self.observation.prefix.applied_log_index.checked_add(1)
                != Some(id.log_index().get())
        {
            return Err(Error::Window(
                "remote UploadPart terminal command position".into(),
            ));
        }
        let mut expected = self
            .descriptor
            .request(topology)?
            .stream_part_terminal_command(snapshot, input, checksum, proof, self.epoch)?;
        // Only the receiver selects this timestamp. Its section-local retained
        // preparation digest must also match at installation, not merely this
        // descriptive response comparison.
        expected.part.last_modified = command.part.last_modified;
        if command != &expected {
            return Err(Error::Window(
                "remote UploadPart terminal command correspondence".into(),
            ));
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn require_stream_put_terminal_response(
        &self,
        topology: &crate::PgTopology,
        snapshot: &crate::StreamPutFinalizeStorageSnapshot,
        input: &crate::StreamPutCommitInput,
        id: crate::metadata_command::MetadataCommandId,
        command: &crate::metadata_command::CommitDirectPutObjectCommand,
    ) -> Result<(), Error> {
        self.require_valid()?;
        if id.cluster_epoch() != self.epoch
            || self.observation.prefix.applied_log_index.checked_add(1)
                != Some(id.log_index().get())
        {
            return Err(Error::Window(
                "remote stream PUT terminal command position".into(),
            ));
        }
        let expected = self
            .descriptor
            .request(topology)?
            .assemble_stream_put_terminal(
                snapshot,
                input,
                command.write_sequence,
                command.last_modified_millis,
            )?;
        if command != &expected {
            return Err(Error::Window(
                "remote stream PUT terminal command correspondence".into(),
            ));
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn require_direct_terminal_response(
        &self,
        topology: &crate::PgTopology,
        manifest: &super::super::DirectStagingManifest,
        input: &crate::StreamPutCommitInput,
        snapshot: &crate::DirectPutCommitStorageSnapshot,
        command: &crate::metadata_command::CommitDirectPutObjectCommand,
    ) -> Result<(), Error> {
        self.require_valid()?;
        let expected = self
            .descriptor
            .request(topology)?
            .assemble_direct_terminal(
                manifest,
                input,
                snapshot,
                command.write_sequence,
                command.last_modified_millis,
            )?;
        if command != &expected {
            return Err(Error::Window(
                "remote direct terminal command correspondence".into(),
            ));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn require_direct_snapshot_response(
        &self,
        topology: &crate::PgTopology,
        client: &UnixStorageNodeClient,
        snapshot: &crate::DirectPutCommitStorageSnapshot,
    ) -> Result<(), Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .require_direct_snapshot_response(client, snapshot)
    }
    pub(in crate::node_runtime::pg_store) fn require_direct_terminal_snapshot(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        expected: &crate::DirectPutCommitStorageSnapshot,
    ) -> Result<(), Error> {
        self.require_valid()?;
        // An uncertain exact retry may already own the pending slot. Validate
        // the live subject/snapshot here, not a previously empty-slot prefix.
        let current = self
            .descriptor
            .request(topology)?
            .direct_commit_snapshot(pg, node)?;
        if &current != expected {
            return Err(Error::Window("direct terminal snapshot changed".into()));
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn direct_encryption_subject(
        &self,
        topology: &crate::PgTopology,
        provisional: &crate::ObjectEncryption,
    ) -> Result<crate::ObjectEncryptionSubject, Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .direct_encryption_subject(provisional)
    }
    pub(in crate::node_runtime::pg_store) fn require_append_response(
        &self,
        context: &ContextualCommand,
        expected: &crate::metadata_command::AppendStreamSegmentCommand,
        topology: &crate::PgTopology,
        placement: crate::node_runtime::payload_placement::PayloadPlacementInput<'_>,
        cutoff: u64,
    ) -> Result<(), Error> {
        self.require_valid()?;
        let Input::Described(candidate) = &context.input else {
            return Err(Error::Window(
                "remote append lacks successor context".into(),
            ));
        };
        let id = context.id();
        let crate::metadata_command::MetadataCommandPayload::AppendStreamSegment(actual) =
            candidate.command().payload()
        else {
            return Err(Error::Window("remote append command kind".into()));
        };
        if topology != &context.topology
            || actual.as_ref() != expected
            || id.cluster_epoch() != self.epoch
            || Some(id.log_index().get())
                != self.observation.prefix.applied_log_index.checked_add(1)
        {
            return Err(Error::Window(
                "remote append command differs from acknowledged custody".into(),
            ));
        }
        let bound = candidate
            .bind(topology)
            .map_err(|e| Error::Window(e.to_string()))?;
        let protection = bound.pending_protection();
        self.descriptor.request(topology)?.require_append_successor(
            &protection.confirmation_request(),
            placement,
            self.epoch,
            cutoff.min(self.portable_cutoff_ms),
        )
    }

    pub(in crate::node_runtime::pg_store) fn file_descriptor(
        &self,
        topology: &crate::PgTopology,
    ) -> Result<Vec<u8>, Error> {
        self.require_valid()?;
        self.descriptor.request(topology)?.encode_descriptor()
    }

    pub(in crate::node_runtime::pg_store) fn require_remote_session(
        &self,
        session: &crate::node_client::CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), Error> {
        self.require_valid()?;
        let identity = self.remote_session.as_ref().ok_or_else(|| {
            Error::Window("remote operation requires a remotely confirmed window".into())
        })?;
        session.require_identity(identity)?;
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn stream_embedded_replica_target<'a>(
        &'a self,
        route: &'a CompleteFanoutRoute<'_>,
        primary: &UnixStorageNodeClient,
        session: &'a UnixStorageNodeMetadataCommandSession,
        node: crate::NodeId,
    ) -> Result<crate::cluster::EmbeddedApplicationTarget<'a>, Error> {
        self.require_valid()?;
        let identity = self.remote_session.as_ref().ok_or_else(|| {
            Error::Window("remote stream application requires remote window custody".into())
        })?;
        // The identity stays private. Only a target holding the exact primary
        // session borrow escapes, bounded by the window's original cutoff.
        let target = route.embedded_replica_target_in_session(
            primary,
            session,
            identity,
            node,
            self.deadline,
        )?;
        self.require_valid()?;
        Ok(target)
    }

    pub(in crate::node_runtime::pg_store) fn inspect_direct_files_remote(
        &self,
        session: &mut crate::node_client::CompletePrimarySessionBorrow<'_>,
        node: crate::NodeId,
        pg: crate::PgId,
        topology: &crate::PgTopology,
    ) -> Result<(), Error> {
        self.require_remote_session(session)?;
        let descriptor = self.descriptor.request(topology)?.encode_descriptor()?;
        let request = crate::storage_rpc::complete_window_primary::Request {
            route: crate::storage_rpc::complete_settled_prefix::Request {
                node,
                pg,
                epoch: self.epoch,
                topology: crate::storage_rpc::complete_settled_prefix::topology_digest(topology),
                // Reuse the original absolute upper bound, never recalculate a
                // duration/cutoff when binding or retrying transport.
                deadline: crate::storage_rpc::StorageRpcOperationDeadline {
                    portable_wall_valid_until_ms: self.portable_cutoff_ms,
                },
            },
            descriptor: &descriptor,
        };
        let prefix = session.inspect_direct_file_primary(request, self.observation.witness)?;
        self.require_valid()?;
        if prefix != self.observation.prefix {
            return Err(Error::PrefixDisagreement);
        }
        Ok(())
    }

    pub(in crate::node_runtime::pg_store) fn acknowledgement_batch(
        &self,
        topology: &crate::PgTopology,
        logical_size: u64,
        acks: &std::collections::BTreeMap<u8, crate::WriteAck>,
    ) -> Result<crate::node_runtime::pg_store::payload_staging::StagingAcknowledgementRecords, Error>
    {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .acknowledgement_batch(logical_size, acks)
    }

    pub(in crate::node_runtime::pg_store) fn require_stream_files(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        segment: &crate::StreamUploadSegmentRecord,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<(), Error> {
        self.require_store_prefix(pg, node, topology)?;
        self.descriptor
            .request(topology)?
            .require_stream_files(pg, node, segment, expected)
    }

    pub(in crate::node_runtime::pg_store) fn stream_file_location(
        &self,
        topology: &crate::PgTopology,
        placement: crate::node_runtime::payload_placement::PayloadPlacementInput<'_>,
        segment: &crate::StreamUploadSegmentRecord,
        shard_index: u8,
        bytes: usize,
    ) -> Result<(crate::cluster::ShardLocation, crate::ShardKey), Error> {
        self.require_valid()?;
        self.descriptor.request(topology)?.stream_file_location(
            placement,
            segment,
            shard_index,
            bytes,
        )
    }

    pub(in crate::node_runtime::pg_store) fn stream_acknowledgement_route(
        &self,
        topology: &crate::PgTopology,
        segment: &crate::StreamUploadSegmentRecord,
    ) -> Result<(crate::PgId, crate::NodeId), Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .stream_acknowledgement_route(segment)
    }

    pub(in crate::node_runtime::pg_store) fn require_direct_files(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
    ) -> Result<(), Error> {
        self.require_store_prefix(pg, node, topology)?;
        self.descriptor
            .request(topology)?
            .require_direct_file_reservation(pg, node)
    }

    pub(in crate::node_runtime::pg_store) fn direct_commit_snapshot(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
    ) -> Result<crate::DirectPutCommitStorageSnapshot, Error> {
        self.require_store_prefix(pg, node, topology)?;
        self.descriptor
            .request(topology)?
            .direct_commit_snapshot(pg, node)
    }

    pub(in crate::node_runtime::pg_store) fn stream_part_snapshot_request(
        &self,
        node: crate::NodeId,
        pg: crate::PgId,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<crate::storage_rpc::complete_stream_part_snapshot::EncodedRequest, Error> {
        self.require_valid()?;
        let window = self.descriptor.request(topology)?;
        window.require_stream_part_snapshot_inputs(expected)?;
        let crate::types::ExpectedStreamAppendState::UploadPart {
            session,
            upload,
            part_generation_id,
        } = expected
        else {
            unreachable!("validated UploadPart comparison")
        };
        let descriptor = window.encode_descriptor()?;
        crate::storage_rpc::complete_stream_part_snapshot::encode_request(
            &crate::storage_rpc::complete_stream_part_snapshot::Request {
                window: crate::storage_rpc::complete_window_primary::Request {
                    route: crate::storage_rpc::complete_settled_prefix::Request {
                        node,
                        pg,
                        epoch: self.epoch,
                        topology: crate::storage_rpc::complete_settled_prefix::topology_digest(
                            topology,
                        ),
                        deadline: crate::storage_rpc::StorageRpcOperationDeadline {
                            portable_wall_valid_until_ms: self.portable_cutoff_ms,
                        },
                    },
                    descriptor: &descriptor,
                },
                prefix: self.observation.prefix,
                session: session.clone(),
                part_generation: *part_generation_id,
                upload: (**upload).clone(),
            },
        )
        .map_err(|e| Error::Window(e.to_string()))
    }

    pub(in crate::node_runtime::pg_store) fn stream_put_snapshot_request(
        &self,
        node: crate::NodeId,
        pg: crate::PgId,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<crate::storage_rpc::complete_stream_put_snapshot::EncodedRequest, Error> {
        self.require_valid()?;
        let window = self.descriptor.request(topology)?;
        window.require_stream_put_snapshot_inputs(expected)?;
        let crate::types::ExpectedStreamAppendState::PutObject {
            session,
            generation_id,
        } = expected
        else {
            unreachable!("validated PUT comparison")
        };
        let descriptor = window.encode_descriptor()?;
        crate::storage_rpc::complete_stream_put_snapshot::encode_request(
            &crate::storage_rpc::complete_stream_put_snapshot::Request {
                window: crate::storage_rpc::complete_window_primary::Request {
                    route: crate::storage_rpc::complete_settled_prefix::Request {
                        node,
                        pg,
                        epoch: self.epoch,
                        topology: crate::storage_rpc::complete_settled_prefix::topology_digest(
                            topology,
                        ),
                        deadline: crate::storage_rpc::StorageRpcOperationDeadline {
                            portable_wall_valid_until_ms: self.portable_cutoff_ms,
                        },
                    },
                    descriptor: &descriptor,
                },
                prefix: self.observation.prefix,
                session: session.clone(),
                generation: *generation_id,
            },
        )
        .map_err(|e| Error::Window(e.to_string()))
    }

    pub(in crate::node_runtime::pg_store) fn stream_put_finalize_snapshot(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<crate::StreamPutFinalizeStorageSnapshot, Error> {
        if self.remote_session.is_some() {
            return Err(Error::Window(
                "embedded finalization cannot replace a remote window session".into(),
            ));
        }
        self.require_store_prefix(pg, node, topology)?;
        self.descriptor
            .request(topology)?
            .stream_put_finalize_snapshot(pg, node, expected)
    }

    pub(in crate::node_runtime::pg_store) fn stream_part_finalize_snapshot(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<crate::StreamUploadPartStorageSnapshot, Error> {
        if self.remote_session.is_some() {
            return Err(Error::Window(
                "embedded part finalization cannot replace a remote window session".into(),
            ));
        }
        self.require_store_prefix(pg, node, topology)?;
        self.descriptor
            .request(topology)?
            .stream_part_finalize_snapshot(pg, node, expected)
    }

    pub(in crate::node_runtime::pg_store) fn direct_manifest(
        &self,
        topology: &crate::PgTopology,
        logical_size: u64,
        crc64: u64,
        acks: &std::collections::BTreeMap<u8, crate::WriteAck>,
    ) -> Result<super::super::DirectStagingManifest, Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .direct_manifest(logical_size, crc64, acks)
    }

    pub(in crate::node_runtime::pg_store) fn direct_terminal_command(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        request: &crate::node_runtime::pg_store::CompletePublicationRequest<'_>,
        manifest: &super::super::DirectStagingManifest,
        input: &crate::StreamPutCommitInput,
        expected: &crate::DirectPutCommitStorageSnapshot,
    ) -> Result<crate::metadata_command::CommitDirectPutObjectCommand, Error> {
        let current = self.direct_commit_snapshot(pg, request.node_id(), request.topology())?;
        if &current != expected {
            return Err(Error::Window("direct terminal snapshot changed".into()));
        }
        self.descriptor
            .request(request.topology())?
            .direct_terminal_command(pg, manifest, input, &current)
    }

    pub(in crate::node_runtime::pg_store) fn direct_file_location(
        &self,
        topology: &crate::PgTopology,
        placement: crate::node_runtime::payload_placement::PayloadPlacementInput<'_>,
        shard_index: u8,
        logical_size: u64,
        bytes: usize,
    ) -> Result<(crate::cluster::ShardLocation, crate::ShardKey), Error> {
        self.require_valid()?;
        self.descriptor.request(topology)?.direct_file_location(
            placement,
            shard_index,
            logical_size,
            bytes,
        )
    }

    pub(in crate::node_runtime::pg_store) fn direct_ciphertext_size(
        &self,
        topology: &crate::PgTopology,
        logical_size: u64,
    ) -> Result<u64, Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .direct_ciphertext_size(logical_size)
    }

    pub(in crate::node_runtime::pg_store) fn direct_encoding_geometry(
        &self,
        topology: &crate::PgTopology,
        logical_size: u64,
    ) -> Result<([u8; 16], crate::GenerationId, crate::EcShape), Error> {
        self.require_valid()?;
        self.descriptor
            .request(topology)?
            .direct_encoding_geometry(logical_size)
    }

    pub(in crate::node_runtime::pg_store) fn file_effect_fence(
        &self,
    ) -> Result<AdmittedRouteEffectFence, Error> {
        self.require_valid()?;
        Ok(self
            .fence
            .intersect(AdmittedRouteEffectFence::bind_portable(
                self.epoch,
                self.portable_cutoff_ms,
                self.portable_cutoff_ms,
            ))?)
    }
    pub(in crate::node_runtime::pg_store) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(in crate::node_runtime::pg_store) fn publication_cutoff(
        &self,
    ) -> crate::storage_rpc::StorageRpcOperationDeadline {
        crate::storage_rpc::StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: self.portable_cutoff_ms,
        }
    }
    pub(in crate::node_runtime::pg_store) fn effect_fence(&self) -> AdmittedRouteEffectFence {
        self.fence
    }
    pub(in crate::node_runtime::pg_store) fn require_store_prefix(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        node: crate::NodeId,
        topology: &crate::PgTopology,
    ) -> Result<(), Error> {
        self.require_valid()?;
        let current =
            pg.require_complete_settled_prefix_in_transaction(node.as_u32(), self.epoch, topology)?;
        if current != self.observation.prefix {
            return Err(Error::PrefixDisagreement);
        }
        Ok(())
    }
    pub(in crate::node_runtime::pg_store) fn observation(&self) -> &Observation {
        &self.observation
    }

    pub(in crate::node_runtime::pg_store) fn require_valid(&self) -> Result<(), Error> {
        self.fence.require_valid_for(self.epoch)?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.portable_cutoff_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "confirmed staging window original cutoff",
            }
            .into());
        }
        Ok(())
    }
}

impl ContextualCommand {
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_cross_remote_append_reply(
        &self,
        field: &str,
    ) -> Self {
        use crate::metadata_command::{
            MetadataCommandEnvelope, MetadataCommandId, MetadataCommandLogIndex,
            MetadataCommandPayload,
        };
        let Input::Described(candidate) = &self.input else {
            panic!("append context");
        };
        let mut payload = candidate.command().payload().clone();
        let MetadataCommandPayload::AppendStreamSegment(command) = &mut payload else {
            panic!("append command");
        };
        let mut id = self.id();
        let mut descriptor = super::super::descriptor::AppendDescriptor::decode(
            &candidate.encode_descriptor_field().unwrap(),
        )
        .unwrap();
        match field {
            "payload" => command.segment.payload_crc64 ^= 1,
            "witness" => {
                assert!(command.segment.ec_m > 0);
                let mut bytes = command.segment.shard_integrity.as_ref().unwrap().encode();
                *bytes.last_mut().unwrap() ^= 1;
                command.segment.shard_integrity =
                    Some(crate::types::SegmentShardIntegrityRecord::decode(&bytes).unwrap());
            }
            "index" => {
                id = MetadataCommandId::new(
                    id.cluster_epoch(),
                    id.pg_id(),
                    MetadataCommandLogIndex::new(id.log_index().get() + 1).unwrap(),
                )
            }
            "cutoff" | "participants" | "issuer" => descriptor.test_cross_remote_reply(field),
            _ => panic!("unknown reply fault"),
        }
        let candidate = DescribedStagingCommand::decode_descriptor_field(
            MetadataCommandEnvelope::new(id, payload),
            &descriptor.encode().unwrap(),
            &self.topology,
        )
        .unwrap();
        Self::from_described(candidate)
    }

    pub(in crate::node_runtime::pg_store) fn encode_stream_allocation(
        &self,
        node: crate::NodeId,
        read: &CapturedWindowRead,
        request: &crate::PrepareStreamUploadSegmentAppendReq,
        expected: &crate::types::ExpectedStreamAppendState,
    ) -> Result<Vec<u8>, Error> {
        read.require_valid()?;
        let Input::Described(candidate) = &self.input else {
            return Err(Error::Window("allocation lacks described window".into()));
        };
        let bound = candidate
            .bind(&self.topology)
            .map_err(|e| Error::Window(e.to_string()))?;
        let window = bound.pending_protection().confirmation_request();
        window.require_stream_inputs(request, expected)?;
        let descriptor = window.encode_descriptor()?;
        let session = match expected {
            crate::types::ExpectedStreamAppendState::PutObject { session, .. }
            | crate::types::ExpectedStreamAppendState::UploadPart { session, .. } => session,
        };
        let wire = crate::storage_rpc::complete_stream_allocation::Request {
            window: crate::storage_rpc::complete_window_primary::Request {
                route: crate::storage_rpc::complete_settled_prefix::Request {
                    node,
                    epoch: self.id().cluster_epoch(),
                    pg: self.id().pg_id(),
                    deadline: crate::storage_rpc::StorageRpcOperationDeadline {
                        portable_wall_valid_until_ms: read.portable_cutoff_ms,
                    },
                    topology: crate::storage_rpc::complete_settled_prefix::topology_digest(
                        &self.topology,
                    ),
                },
                descriptor: &descriptor,
            },
            prefix: read.observation.prefix,
            preparation: crate::storage_rpc::StorageRpcStreamSegmentAppendPrepareRequest {
                object: crate::storage_rpc::StorageRpcObjectRequest {
                    node_id: node,
                    cluster_epoch: self.id().cluster_epoch(),
                    pg_id: self.id().pg_id(),
                    bucket: session.bucket.clone(),
                    key: session.key.clone(),
                },
                request: request.clone(),
                expected_append_state: Some(expected.clone()),
                effect_deadline: None,
            },
        };
        crate::storage_rpc::complete_stream_allocation::encode_request(&wire)
            .map_err(|e| Error::Window(e.to_string()))
    }
    pub(in crate::node_runtime::pg_store) fn require_stream_allocation_window(
        &self,
        pg: &crate::node_runtime::pg_store::PgStore,
        request: &crate::PrepareStreamUploadSegmentAppendReq,
    ) -> Result<(), Error> {
        let Input::Described(candidate) = &self.input else {
            return Err(Error::Window("allocation lacks described window".into()));
        };
        let bound = candidate
            .bind(&self.topology)
            .map_err(|e| Error::Window(e.to_string()))?;
        bound
            .pending_protection()
            .confirmation_request()
            .require_stream_preparation(pg, request)
    }
    // This callback is private to the closed operations below, never an
    // extension point for caller-selected validation or mutation.
    fn capture_window_read(
        &self,
        deadline: Instant,
        remote_session: Option<crate::node_client::MetadataCommandSessionIdentity>,
        inspect: impl FnOnce(
            &StagingWindowConfirmationRequest<'_>,
            Instant,
        ) -> Result<
            (
                Observation,
                Instant,
                crate::storage_rpc::StorageRpcOperationDeadline,
            ),
            Error,
        >,
    ) -> Result<CapturedWindowRead, Error> {
        let Input::Described(candidate) = &self.input else {
            return Err(Error::Window("command has no future window".into()));
        };
        let bound = candidate
            .bind(&self.topology)
            .map_err(|error| Error::Window(error.to_string()))?;
        let request = bound.pending_protection().confirmation_request();
        let epoch = self.id().cluster_epoch();
        let (deadline, fence) =
            request.bind_deadline(self.id().pg_id(), &self.topology, epoch, deadline)?;
        // Capture the actual inspection bounds, including route intersection,
        // rather than independently projecting a second portable deadline.
        let (observation, deadline, portable) = inspect(&request, deadline)?;
        let read = CapturedWindowRead {
            remote_session,
            observation,
            deadline,
            portable_cutoff_ms: portable.portable_wall_valid_until_ms,
            fence,
            epoch,
            descriptor: super::super::super::StagingWindowInspectionDescription::decode(
                &request.encode_descriptor()?,
            )?,
        };
        read.require_valid()?;
        Ok(read)
    }

    pub(in crate::node_runtime::pg_store) fn capture_window_read_embedded(
        &self,
        section: &EmbeddedPublicationSection<'_>,
        deadline: Instant,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<CapturedWindowRead, Error> {
        self.capture_window_read(deadline, None, |request, deadline| {
            let deadline = deadline.min(section.deadline());
            let portable = crate::storage_rpc::StorageRpcOperationDeadline::from_instant(deadline);
            let observation = section.inspect_staging_window(
                request,
                deadline,
                #[cfg(test)]
                hook,
            )?;
            Ok((observation, deadline, portable))
        })
    }

    pub(in crate::node_runtime::pg_store) fn capture_reinspected_window_read_embedded(
        &self,
        section: &EmbeddedPublicationSection<'_>,
        deadline: Instant,
    ) -> Result<CapturedWindowRead, Error> {
        self.capture_window_read(deadline, None, |request, deadline| {
            let deadline = deadline.min(section.deadline());
            let portable = crate::storage_rpc::StorageRpcOperationDeadline::from_instant(deadline);
            let observation = section.reinspect_staging_window(request, deadline)?;
            Ok((observation, deadline, portable))
        })
    }

    pub(in crate::node_runtime::pg_store) fn capture_window_read_remote(
        &self,
        route: &CompleteFanoutRoute<'_>,
        client: &UnixStorageNodeClient,
        session: &UnixStorageNodeMetadataCommandSession,
        deadline: Instant,
        #[cfg(test)] mut hook: impl FnMut(&'static str),
    ) -> Result<CapturedWindowRead, Error> {
        self.capture_window_read(deadline, Some(session.identity()), |request, deadline| {
            #[cfg(test)]
            hook("before portable cutoff");
            route.inspect_staging_window_remote(
                request,
                client,
                session,
                deadline,
                #[cfg(test)]
                hook,
            )
        })
    }
}
