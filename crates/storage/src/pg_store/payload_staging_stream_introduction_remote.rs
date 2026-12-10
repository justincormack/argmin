// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Parked receiver preparation and exact-session sender custody. Neither exposes
//! an installable context; installation consumes preparation into its owning
//! submission and mutates the original parked receiver in place.
use super::*;
use crate::cluster::CompleteFanoutRoute;
use crate::node_client::{
    MetadataCommandSessionIdentity, UnixStorageNodeClient, UnixStorageNodeMetadataCommandSession,
};
use crate::node_runtime::server::RemoteStreamIntroductionAuthority;
use crate::storage_rpc::complete_stream_introduction_install as install_wire;
use crate::storage_rpc::{complete_settled_prefix, complete_stream_introduction as wire};
use crate::types::ExpectedStreamAppendState;
pub(in crate::node_runtime::pg_store) use installation::RemoteStreamIntroductionTerminalTransfer;
use std::sync::Arc;

#[path = "payload_staging_stream_introduction_remote_decision.rs"]
mod decision;
#[path = "payload_staging_stream_introduction_remote_installation.rs"]
mod installation;
pub(in crate::node_runtime) use installation::RemoteStreamIntroductionSubmission;
pub(in crate::node_runtime::pg_store) use installation::{
    ClosedFirstSegmentRejection, EmptyUploadPartParkFailure, ReleasedEmptyUploadPart,
    RemoteFirstStreamFileHandoffFailure, RemoteFirstStreamSegmentFailure,
    RemoteStreamIntroductionTerminal, RemoteStreamIntroductionWindow,
};
pub(in crate::node_runtime) use installation::{
    RemoteStreamIntroductionPublication, RemoteStreamIntroductionPublicationFailure,
};

#[must_use]
pub(in crate::node_runtime) struct ParkedStreamIntroduction {
    submission: submission::ContextualSubmission,
    request: wire::EncodedRequest,
    response: Vec<u8>,
    fence: AdmittedRouteEffectFence,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
    section: Arc<()>,
}
impl ParkedStreamIntroduction {
    pub(in crate::node_runtime) fn capture(
        authority: &RemoteStreamIntroductionAuthority<'_>,
        pg: &PgStore,
        #[cfg(test)] hook: impl FnMut(&'static str),
    ) -> Result<(Self, Vec<u8>), StreamIntroductionError> {
        let (core, logical, facts) = capture_core::Core::remote(
            authority,
            pg,
            #[cfg(test)]
            hook,
        )?;
        let invalid = |e: String| {
            StreamIntroductionError::Confirmation(StagingWindowConfirmationError::Window(e))
        };
        let request = wire::encode_request(&logical).map_err(|e| invalid(e.to_string()))?;
        let cutoff = StorageRpcOperationDeadline {
            portable_wall_valid_until_ms: core
                .cutoff
                .portable_wall_valid_until_ms
                .saturating_sub(crate::control_plane_lease::CONTROL_PLANE_CLOCK_SKEW_BUDGET_MS),
        };
        let encoded = core
            .context
            .encode_command()
            .map_err(|e| invalid(e.to_string()))?;
        let response = wire::encode_response(
            &request,
            crate::storage_rpc::complete_applied::BorrowedRequest {
                node_id: request.route().node,
                pg_id: request.route().pg,
                epoch: request.route().epoch,
                checksum: encoded.checksum_crc64(),
                command: encoded.bytes(),
            },
            cutoff,
        )
        .map_err(|e| invalid(e.to_string()))?;
        drop(encoded);
        let returned = match (authority.request(), facts) {
            (crate::node_runtime::server::StreamIntroductionCaptureRequest::Exact(_), None) => {
                response.clone()
            }
            (
                crate::node_runtime::server::StreamIntroductionCaptureRequest::Decision(input),
                Some(facts),
            ) => {
                use crate::storage_rpc::complete_stream_introduction_decision as decision;
                let request =
                    decision::encode_request(input).map_err(|e| invalid(e.to_string()))?;
                decision::encode_response(&request, &facts, &response)
                    .map_err(|e| invalid(e.to_string()))?
            }
            _ => return Err(invalid("stream introduction decision variant".into())),
        };
        authority.require_capture(pg)?;
        core.require_valid(request.route().epoch)?;
        let parked = Self {
            submission: core.context.into_submission(),
            request,
            response,
            fence: core.fence,
            deadline: core.deadline,
            cutoff,
            section: authority.section_identity(),
        };
        parked.require_valid()?;
        Ok((parked, returned))
    }
    pub(in crate::node_runtime) fn require_valid(&self) -> Result<(), StoreError> {
        self.fence.require_valid_for(self.request.route().epoch)?;
        if Instant::now() >= self.deadline
            || crate::clock::current_time_millis() >= self.cutoff.portable_wall_valid_until_ms
        {
            return Err(StoreError::OperationDeadlineExceeded {
                context: "parked stream introduction cutoff",
            });
        }
        Ok(())
    }
    pub(in crate::node_runtime) fn response(&self) -> &[u8] {
        &self.response
    }
    pub(in crate::node_runtime) fn ticket(&self) -> install_wire::Request {
        ticket(&self.request, &self.response)
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(in crate::node_runtime) fn installation(&self) -> StreamIntroductionInstallation {
        installation_observation(self.submission.observation().installation)
    }
    pub(in crate::node_runtime) fn install_in_store(
        &mut self,
        authority: &crate::node_runtime::server::RemoteStreamIntroductionInstallationAuthority<'_>,
        pg: &PgStore,
    ) -> Result<(), StagingWindowConfirmationError> {
        authority.require_store(pg, self.request.route(), &self.section, self.ticket())?;
        self.require_valid()?;
        let fence = self.fence.intersect(authority.fence())?;
        if self.installation() == StreamIntroductionInstallation::Installed {
            return Ok(());
        }
        self.submission
            .install(
                pg,
                self.request.route().node.as_u32(),
                authority.topology(),
                fence,
                Some(self.deadline),
            )
            .map_err(|error| match error {
                submission::SubmissionError::Rejected(error)
                | submission::SubmissionError::Unconfirmed(error) => error.into(),
                error => StagingWindowConfirmationError::Window(error.to_string()),
            })
    }
    #[cfg(test)]
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.submission.observation().command_id
    }
}

#[must_use = "retains exact remote preparation, not installation authority"]
pub(in crate::node_runtime) struct RemoteStreamIntroductionPreparation<'a> {
    binding: RemoteStreamIntroductionBinding<'a>,
    submission: submission::ContextualSubmission,
}
pub(in crate::node_runtime::pg_store) struct RemoteStreamIntroductionBinding<'a> {
    route: &'a CompleteFanoutRoute<'a>,
    client: &'a UnixStorageNodeClient,
    session: &'a UnixStorageNodeMetadataCommandSession,
    identity: MetadataCommandSessionIdentity,
    request: wire::EncodedRequest,
    response: Vec<u8>,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
    first_append: ExpectedStreamAppendState,
    recovery: RemoteIntroductionRecoveryIdentity,
}

/// Stable evidence only: no command bytes, session handle, or effect authority.
pub(in crate::node_runtime::pg_store) struct RemoteIntroductionRecoveryIdentity {
    id: MetadataCommandId,
    sha256: [u8; 32],
    proof: BucketWriteReservationProof,
}

impl RemoteIntroductionRecoveryIdentity {
    pub(in crate::node_runtime::pg_store) fn matches_command(
        &self,
        id: MetadataCommandId,
        sha256: [u8; 32],
    ) -> bool {
        self.id == id && self.sha256 == sha256
    }

    pub(in crate::node_runtime::pg_store) fn matches_reservation(
        &self,
        record: &crate::BucketWriteReservationRecord,
    ) -> bool {
        self.proof.matches_record(record)
    }
}

impl<'a> CompleteFanoutRoute<'a> {
    pub(in crate::node_runtime) fn prepare_stream_introduction_remote(
        &'a self,
        client: &'a UnixStorageNodeClient,
        session: &'a UnixStorageNodeMetadataCommandSession,
        inputs: (
            &CreateStreamUploadReq,
            crate::storage_rpc::StorageRpcCreateStreamUploadPrecondition,
            Option<u64>,
        ),
        proof: &BucketWriteReservationProof,
        deadline: Instant,
    ) -> Result<RemoteStreamIntroductionPreparation<'a>, StagingWindowConfirmationError> {
        let (request, precondition, cleanup_after) = inputs;
        let deadline = self.window_confirmation_deadline(client, deadline)?;
        if self.topology().object_pg_for(&request.bucket, &request.key) != self.pg_id().get() {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction admitted object PG",
            }
            .into());
        }
        let (deadline, cutoff) = self.intersect_deadline(
            deadline,
            StorageRpcOperationDeadline::from_instant(deadline),
        );
        let logical = wire::Request {
            route: complete_settled_prefix::Request {
                node: self.primary(),
                epoch: self.epoch(),
                pg: self.pg_id(),
                topology: complete_settled_prefix::topology_digest(self.topology()),
                deadline: cutoff,
            },
            logical: request.clone(),
            precondition,
            cleanup_after,
            proof: proof.clone(),
        };
        let invalid = |e: String| StagingWindowConfirmationError::Window(e);
        let request = wire::encode_request(&logical).map_err(|e| invalid(e.to_string()))?;
        let identity = session.identity();
        let held = session.borrow_complete_primary(client, self.pg_id(), self.epoch(), deadline)?;
        self.require_valid()?;
        let reply = held.prepare_stream_introduction(&request)?;
        let decoded = request
            .decode_response(reply.bytes())
            .map_err(|e| invalid(e.to_string()))?;
        let context = ContextualCommand::decode_command(
            decoded.command.command,
            decoded.command.checksum,
            self.topology(),
        )
        .map_err(|e| invalid(e.to_string()))?;
        let first_append = context
            .capture_remote_first_append(logical, decoded.cutoff.portable_wall_valid_until_ms)
            .map_err(|e| invalid(e.to_string()))?;
        let canonical = context
            .encode_command()
            .map_err(|e| invalid(e.to_string()))?;
        if canonical.bytes() != decoded.command.command
            || canonical.command_sha256() != decoded.command_sha256
        {
            return Err(invalid("noncanonical stream introduction reply".into()));
        }
        let recovery = RemoteIntroductionRecoveryIdentity {
            id: context.id(),
            sha256: decoded.command_sha256,
            proof: proof.clone(),
        };
        drop(canonical);
        let cutoff = decoded.cutoff;
        let deadline = deadline.min(cutoff.local_deadline());
        self.window_confirmation_deadline(client, deadline)?;
        session.require_identity(&identity)?;
        AdmittedRouteEffectFence::bind_portable(
            self.epoch(),
            cutoff.portable_wall_valid_until_ms,
            cutoff.portable_wall_valid_until_ms,
        )
        .require_valid_for(self.epoch())?;
        // The transport remains armed through every validation: any failure
        // invalidates the session and destroys its inaccessible parked preparation.
        let response = reply.finish_validation()?;
        Ok(RemoteStreamIntroductionPreparation {
            submission: context.into_submission(),
            binding: RemoteStreamIntroductionBinding {
                route: self,
                client,
                session,
                identity,
                request,
                response,
                deadline,
                cutoff,
                first_append,
                recovery,
            },
        })
    }
}
impl RemoteStreamIntroductionPreparation<'_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.submission.observation().command_id
    }
    pub(in crate::node_runtime) fn require_valid(&self) -> Result<(), StoreError> {
        self.binding.require_valid()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bytes(&self) -> (&[u8], &[u8]) {
        (self.binding.request.bytes(), &self.binding.response)
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        (
            self.binding.deadline,
            self.binding.cutoff.portable_wall_valid_until_ms,
        )
    }
}
impl RemoteStreamIntroductionBinding<'_> {
    fn retry_bounds(&self) -> Result<(Instant, StorageRpcOperationDeadline), StoreError> {
        self.require_valid()?;
        Ok((self.deadline, self.cutoff))
    }

    fn require_valid(&self) -> Result<(), StoreError> {
        self.route
            .window_confirmation_deadline(self.client, self.deadline)?;
        self.session.require_identity(&self.identity)?;
        let _held = self.session.borrow_complete_primary(
            self.client,
            self.route.pg_id(),
            self.route.epoch(),
            self.deadline,
        )?;
        AdmittedRouteEffectFence::bind_portable(
            self.route.epoch(),
            self.cutoff.portable_wall_valid_until_ms,
            self.cutoff.portable_wall_valid_until_ms,
        )
        .require_valid_for(self.route.epoch())
    }
    pub(in crate::node_runtime::pg_store) fn require_session(
        &self,
        held: &crate::node_client::CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), StoreError> {
        self.route
            .window_confirmation_deadline(self.client, self.deadline)?;
        held.require_identity(&self.identity)?;
        AdmittedRouteEffectFence::bind_portable(
            self.route.epoch(),
            self.cutoff.portable_wall_valid_until_ms,
            self.cutoff.portable_wall_valid_until_ms,
        )
        .require_valid_for(self.route.epoch())
    }
    pub(in crate::node_runtime::pg_store) fn deadline(&self) -> Instant {
        self.deadline
    }
    pub(in crate::node_runtime::pg_store) fn installation_ticket(
        &self,
        id: MetadataCommandId,
        digest: [u8; 32],
    ) -> Result<install_wire::Request, StagingWindowConfirmationError> {
        let response = self
            .request
            .decode_response(&self.response)
            .map_err(|e| StagingWindowConfirmationError::Window(e.to_string()))?;
        if id.pg_id() != self.route.pg_id()
            || id.cluster_epoch() != self.route.epoch()
            || response.command_sha256 != digest
        {
            return Err(StoreError::RouteCapabilitySubjectMismatch {
                operation: "stream introduction original command",
            }
            .into());
        }
        Ok(ticket(&self.request, &self.response))
    }
}

fn ticket(request: &wire::EncodedRequest, response: &[u8]) -> install_wire::Request {
    let route = request.route();
    install_wire::Request {
        node: route.node,
        pg: route.pg,
        epoch: route.epoch,
        preparation: crate::storage_rpc::complete_stream_allocation::digest(request.bytes()),
        response: crate::storage_rpc::complete_stream_allocation::digest(response),
    }
}
fn installation_observation(
    value: submission::InstallationObservation,
) -> StreamIntroductionInstallation {
    match value {
        submission::InstallationObservation::NoAcceptanceObserved => {
            StreamIntroductionInstallation::NoAcceptanceObserved
        }
        submission::InstallationObservation::Unconfirmed => {
            StreamIntroductionInstallation::Unconfirmed
        }
        submission::InstallationObservation::Installed => StreamIntroductionInstallation::Installed,
    }
}

#[cfg(test)]
mod api {
    use super::*;
    #[test]
    fn staging_stream_introduction_remote_preparation_owners_are_noncloneable() {
        trait NotClone<A> {
            fn check() {}
        }
        impl<T: ?Sized> NotClone<()> for T {}
        impl<T: Clone> NotClone<u8> for T {}
        let _ = <ParkedStreamIntroduction as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionPreparation<'_> as NotClone<_>>::check;
        let _ = <RemoteStreamIntroductionSubmission<'_> as NotClone<_>>::check;
        let _ =
            <crate::node_runtime::pg_store::RemoteStreamIntroductionAttempt<'_, '_> as NotClone<
                _,
            >>::check;
        let _ = <RemoteStreamIntroductionAuthority<'_> as NotClone<_>>::check;
    }
}
