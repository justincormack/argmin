// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! The remote preparation owns the original all-member handoff, exact exchange
//! and held session. Neither command nor renewed submission custody escapes.
use super::*;
use crate::node_client::{
    CompletePrimarySessionBorrow, MetadataCommandSessionIdentity, UnixStorageNodeClient,
    UnixStorageNodeMetadataCommandSession,
};
use crate::storage_rpc::{
    complete_abandoned_part_install as install, complete_abandoned_part_prepare as wire,
    StorageRpcOperationDeadline,
};

#[path = "complete_abandoned_part_remote_publication.rs"]
mod publication;
pub(in crate::node_runtime) use publication::{
    RemotePartTerminalFailure, RemotePartTerminalHandoff,
};

#[must_use = "retain both command histories and the original held preparation"]
pub(in crate::node_runtime) struct RemotePreparedAbandonedPart<'session, 'route> {
    prepared: PreparedAbandonedPart<'route>,
    binding: Binding<'session>,
}

pub(super) struct Binding<'session> {
    client: &'session UnixStorageNodeClient,
    session: &'session UnixStorageNodeMetadataCommandSession,
    identity: MetadataCommandSessionIdentity,
    request: wire::EncodedRequest,
    response: Vec<u8>,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
}

fn mismatch(operation: &'static str) -> StoreError {
    StoreError::RouteCapabilitySubjectMismatch { operation }
}

#[derive(Debug)]
pub(in crate::node_runtime::pg_store) enum ReportedPartCleanupInstallError {
    Primary(StoreError),
    Prepare(AbandonedPartPreparationError),
    Install(StoreError),
}

impl std::fmt::Display for ReportedPartCleanupInstallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Primary(e) => write!(f, "open reported abandoned part cleanup section: {e}"),
            Self::Prepare(e) => write!(f, "prepare reported abandoned part cleanup: {e}"),
            Self::Install(e) => write!(f, "install reported abandoned part cleanup: {e}"),
        }
    }
}

impl std::error::Error for ReportedPartCleanupInstallError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Primary(e) | Self::Install(e) => Some(e),
            Self::Prepare(e) => Some(e),
        }
    }
}

enum PreparationOrigin {
    Request,
    ReportedRecovery,
}

impl<'route> CompleteAbandonmentHandoff<'route> {
    pub(in crate::node_runtime::pg_store) fn can_install_reported_part_cleanup(&self) -> bool {
        self.owner.owner.route.is_reported_current()
    }

    /// Consume the exact confirmed report-bound source. Only the existing
    /// paired installer is reachable; no successor or wider route escapes.
    pub(in crate::node_runtime::pg_store) fn install_reported_part_cleanup(
        self,
        client: &UnixStorageNodeClient,
    ) -> Result<(MetadataCommandId, Option<StoreError>), ReportedPartCleanupInstallError> {
        use ReportedPartCleanupInstallError as Error;
        let deadline = self.owner.owner.work_deadline();
        if !self.can_install_reported_part_cleanup() {
            return Err(Error::Primary(mismatch(
                "reported cleanup requires same-epoch primary admission",
            )));
        }
        let session = self
            .owner
            .open_primary_session(client, deadline)
            .map_err(Error::Primary)?;
        let mut prepared = self
            .prepare_part_cleanup_remote_inner(
                client,
                &session,
                PreparationOrigin::ReportedRecovery,
            )
            .map_err(|failure| Error::Prepare(failure.error))?;
        prepared.install().map_err(Error::Install)?;
        let cleanup = prepared.cleanup_id();
        // Installation is already confirmed. A failed section close does not
        // roll it back or permit another attempt to replace the old source.
        let release_error = prepared
            .binding
            .borrow_primary(&prepared.prepared.owner)
            .and_then(|held| held.release_until())
            .err();
        Ok((cleanup, release_error))
    }

    pub(in crate::node_runtime) fn prepare_part_cleanup_remote<'session>(
        self,
        client: &'session UnixStorageNodeClient,
        session: &'session UnixStorageNodeMetadataCommandSession,
    ) -> Result<
        RemotePreparedAbandonedPart<'session, 'route>,
        AbandonedPartPreparationFailure<'route>,
    > {
        self.prepare_part_cleanup_remote_inner(client, session, PreparationOrigin::Request)
    }

    fn prepare_part_cleanup_remote_inner<'session>(
        self,
        client: &'session UnixStorageNodeClient,
        session: &'session UnixStorageNodeMetadataCommandSession,
        origin: PreparationOrigin,
    ) -> Result<
        RemotePreparedAbandonedPart<'session, 'route>,
        AbandonedPartPreparationFailure<'route>,
    > {
        let capture = || -> Result<_, AbandonedPartPreparationError> {
            let fanout = &self.owner.owner;
            fanout.require_primary(client, session)?;
            let admitted = match origin {
                PreparationOrigin::Request => fanout.route.is_request_current(),
                PreparationOrigin::ReportedRecovery => fanout.route.is_reported_current(),
            };
            if !admitted {
                return Err(mismatch(
                    "abandoned part preparation requires current primary admission",
                )
                .into());
            }
            let original = fanout
                .sender
                .source
                .request(fanout.route.primary())
                .map_err(|_| mismatch("abandoned part original source encoding"))?;
            let captured = fanout.captured_deadline();
            let request = original
                .encode_part_preparation(captured.portable)
                .map_err(|_| mismatch("abandoned part preparation encoding"))?;
            let identity = session.identity();
            let held = session.borrow_complete_primary(
                client,
                original.id().pg_id(),
                original.id().cluster_epoch(),
                captured.local,
            )?;
            let reply = held.prepare_abandoned_part(&request)?;
            // The reply keeps the transport locked and closes it on every error
            // or unwind below. Success already parked the receiver's sole owner.
            let decoded = request
                .decode_response(reply.bytes())
                .map_err(|_| mismatch("abandoned part preparation response"))?;
            let cleanup = ContextualCommand::decode_command(
                decoded.command.command,
                decoded.command.checksum,
                original.topology(),
            )
            .map_err(|_| mismatch("abandoned part complete cleanup encoding"))?;
            let expected = wire::decode_request(request.bytes())
                .map_err(|_| mismatch("abandoned part retained request encoding"))?;
            cleanup.require_part_cleanup_source(expected.source)?;
            if decoded.prefix.applied_log_index != original.id().log_index().get() {
                return Err(
                    mismatch("abandoned part source is not the prepared prefix tip").into(),
                );
            }
            let next = decoded
                .prefix
                .applied_log_index
                .checked_add(1)
                .and_then(MetadataCommandLogIndex::new)
                .ok_or_else(|| mismatch("abandoned part cleanup successor index"))?;
            if cleanup.id()
                != MetadataCommandId::new(
                    original.id().cluster_epoch(),
                    original.id().pg_id(),
                    next,
                )
            {
                return Err(mismatch("abandoned part cleanup exact prefix successor").into());
            }
            let encoded = cleanup
                .encode_command()
                .map_err(|_| mismatch("abandoned part canonical cleanup encoding"))?;
            if encoded.bytes() != decoded.command.command
                || encoded.command_sha256() != decoded.command_sha256
            {
                return Err(mismatch("abandoned part canonical cleanup response").into());
            }
            let prefix = decoded.prefix;
            let cutoff = decoded.cutoff;
            let deadline = captured.local.min(cutoff.local_deadline());
            require_cutoff(&self, deadline, cutoff)?;
            session.require_identity(&identity)?;
            let response = reply.finish_validation()?;
            Ok((
                Candidate { cleanup, prefix },
                Binding {
                    client,
                    session,
                    identity,
                    request,
                    response,
                    deadline,
                    cutoff,
                },
            ))
        };
        match capture() {
            Ok((candidate, binding)) => Ok(RemotePreparedAbandonedPart {
                prepared: PreparedAbandonedPart {
                    owner: self,
                    candidate,
                    installation: AbandonedPartInstallationObservation::NoAttemptObserved,
                    publication: PublicationObservation::NoAttemptObserved,
                    applications: std::collections::BTreeMap::new(),
                },
                binding,
            }),
            Err(error) => Err(AbandonedPartPreparationFailure {
                owner: Box::new(self),
                error,
            }),
        }
    }
}

fn require_cutoff(
    owner: &CompleteAbandonmentHandoff<'_>,
    deadline: Instant,
    cutoff: StorageRpcOperationDeadline,
) -> Result<(), StoreError> {
    owner.require_valid()?;
    if Instant::now() >= deadline {
        return Err(StoreError::OperationDeadlineExceeded {
            context: "abandoned part original preparation cutoff",
        });
    }
    crate::types::AdmittedRouteEffectFence::bind_portable(
        owner.id().cluster_epoch(),
        cutoff.portable_wall_valid_until_ms,
        cutoff.portable_wall_valid_until_ms,
    )
    .require_valid_for(owner.id().cluster_epoch())
}

impl RemotePreparedAbandonedPart<'_, '_> {
    pub(in crate::node_runtime) fn source_id(&self) -> MetadataCommandId {
        self.prepared.source_id()
    }
    pub(in crate::node_runtime) fn cleanup_id(&self) -> MetadataCommandId {
        self.prepared.cleanup_id()
    }
    pub(in crate::node_runtime) fn cleanup_installation(
        &self,
    ) -> AbandonedPartInstallationObservation {
        self.prepared.cleanup_installation()
    }
    pub(in crate::node_runtime) fn install(&mut self) -> Result<(), StoreError> {
        let b = &self.binding;
        require_cutoff(&self.prepared.owner, b.deadline, b.cutoff)?;
        self.prepared
            .owner
            .owner
            .owner
            .require_primary(b.client, b.session)?;
        b.session.require_identity(&b.identity)?;
        let mut held = b.session.borrow_complete_primary(
            b.client,
            self.source_id().pg_id(),
            self.source_id().cluster_epoch(),
            b.deadline,
        )?;
        held.require_identity(&b.identity)?;
        if self.prepared.installation == AbandonedPartInstallationObservation::Installed {
            return Ok(());
        }
        let bytes = install::encode_request(install::Request {
            preparation: b.request.bytes(),
            response: &b.response,
        })
        .map_err(|_| mismatch("abandoned part exact installation exchange"))?;
        let previous = self.prepared.installation;
        self.prepared.installation = AbandonedPartInstallationObservation::Unconfirmed;
        held.install_abandoned_part(RemotePartInstallationAttempt {
            binding: b,
            bytes,
            observation: &mut self.prepared.installation,
            previous,
        })
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_custody(
        &self,
        source: &ContextualCommand,
        cleanup: &ContextualCommand,
        topology: &crate::PgTopology,
    ) -> Option<ContextSubmissionObservation> {
        self.prepared
            .assert_contexts_for_test(source, cleanup, topology);
        self.prepared.installation_observation()
    }
    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_bounds(&self) -> (Instant, u64) {
        (
            self.binding.deadline,
            self.binding.cutoff.portable_wall_valid_until_ms,
        )
    }
}

impl Binding<'_> {
    pub(super) fn cutoff(&self) -> CapturedPublicationDeadline {
        CapturedPublicationDeadline {
            local: self.deadline,
            portable: self.cutoff,
        }
    }
    fn require_authority(&self, owner: &CompleteAbandonmentHandoff<'_>) -> Result<(), StoreError> {
        require_cutoff(owner, self.deadline, self.cutoff)?;
        owner
            .owner
            .owner
            .require_primary(self.client, self.session)?;
        self.session.require_identity(&self.identity)
    }
    pub(super) fn borrow_primary(
        &self,
        owner: &CompleteAbandonmentHandoff<'_>,
    ) -> Result<CompletePrimarySessionBorrow<'_>, StoreError> {
        self.require_authority(owner)?;
        let held = self.session.borrow_complete_primary(
            self.client,
            owner.id().pg_id(),
            owner.id().cluster_epoch(),
            self.deadline,
        )?;
        held.require_identity(&self.identity)?;
        self.require_authority(owner)?;
        Ok(held)
    }
}

/// Only an exclusive attempt borrowed from the owning pair can enter transport.
pub(in crate::node_runtime) struct RemotePartInstallationAttempt<'a> {
    binding: &'a Binding<'a>,
    bytes: Vec<u8>,
    observation: &'a mut AbandonedPartInstallationObservation,
    previous: AbandonedPartInstallationObservation,
}
impl RemotePartInstallationAttempt<'_> {
    pub(in crate::node_runtime) fn require_session(
        &self,
        held: &CompletePrimarySessionBorrow<'_>,
    ) -> Result<(), StoreError> {
        held.require_identity(&self.binding.identity)
    }
    pub(in crate::node_runtime) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(in crate::node_runtime) fn deadline(&self) -> Instant {
        self.binding.deadline
    }
    pub(in crate::node_runtime) fn not_sent(self, error: StoreError) -> StoreError {
        *self.observation = self.previous;
        error
    }
    pub(in crate::node_runtime) fn confirm(self, reply: &[u8]) -> Result<(), StoreError> {
        install::require_confirmation(&self.bytes, reply)
            .map_err(|_| mismatch("abandoned part installation confirmation"))?;
        // Past-effect confirmation does not grant renewed authority.
        *self.observation = AbandonedPartInstallationObservation::Installed;
        Ok(())
    }
}
