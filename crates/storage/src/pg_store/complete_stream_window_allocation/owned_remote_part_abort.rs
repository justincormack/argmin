// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate, abort-only custody through exact pending-slot confirmation.
use super::*;
use crate::node_runtime::client_facade::ParkedPartAbortTransport;
use crate::node_runtime::pg_store::{
    CompletePendingEvidence, CompletePendingRequest,
    PendingMetadataCommandSlotInsertError as InsertError,
};
use std::time::Duration;

const RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(2), Duration::from_millis(4)];

#[derive(Debug, thiserror::Error)]
pub(in crate::node_runtime) enum RemotePartAbortRetryStop {
    #[error("abort failure does not permit exact retry")]
    NonTransient,
    #[error("abort retry budget exhausted")]
    Exhausted,
    #[error("abort retry exceeds the original cutoff")]
    Cutoff,
    #[error("abort retry lost its original authority: {0}")]
    Authority(Error),
}

#[derive(Default)]
struct RetryBudget(usize);

impl RetryBudget {
    fn admit(
        &mut self,
        cause: Option<&StoreError>,
        deadline: Instant,
        cutoff: crate::storage_rpc::StorageRpcOperationDeadline,
        mut authority: impl FnMut() -> Result<(), Error>,
        wait: impl FnOnce(Duration),
    ) -> Result<(), RemotePartAbortRetryStop> {
        use RemotePartAbortRetryStop as Stop;
        if !cause.is_some_and(StoreError::permits_exact_metadata_command_retry) {
            return Err(Stop::NonTransient);
        }
        let delay = *RETRY_DELAYS.get(self.0).ok_or(Stop::Exhausted)?;
        let fits = |delay: Duration| {
            deadline.saturating_duration_since(Instant::now()) > delay
                && cutoff
                    .portable_wall_valid_until_ms
                    .saturating_sub(crate::clock::current_time_millis())
                    > delay.as_millis() as u64
        };
        if !fits(delay) {
            return Err(Stop::Cutoff);
        }
        authority().map_err(Stop::Authority)?;
        wait(delay);
        if !fits(Duration::ZERO) {
            return Err(Stop::Cutoff);
        }
        authority().map_err(Stop::Authority)?;
        self.0 += 1;
        Ok(())
    }
}

#[must_use = "retains abort custody without allowing a new install or finish"]
pub(in crate::node_runtime) enum RemotePartAbortDriveFailure<'route> {
    Installation(Box<StoppedRemotePartAbortInstallation<'route>>),
    Finish(Box<StoppedRemotePartAbort<'route>>),
}

impl RemotePartAbortDriveFailure<'_> {
    pub(in crate::node_runtime) fn installation_failure(
        &self,
    ) -> Option<&StoppedRemotePartAbortInstallation<'_>> {
        match self {
            Self::Installation(stopped) => Some(stopped),
            Self::Finish(_) => None,
        }
    }

    pub(in crate::node_runtime) fn finish_failure(&self) -> Option<&StoppedRemotePartAbort<'_>> {
        match self {
            Self::Finish(stopped) => Some(stopped),
            Self::Installation(_) => None,
        }
    }
}

#[must_use = "a failed request retains abort-only custody"]
pub(in crate::node_runtime) enum RemotePartAbortRequestFailure<'route> {
    Reopen(RemotePartAbortReopenFailure),
    Binding(RemotePartAbortBindingFailure<'route>),
    Drive(RemotePartAbortDriveFailure<'route>),
}

impl RemotePartAbortRequestFailure<'_> {
    pub(in crate::node_runtime) fn preparation_error(&self) -> Option<&Error> {
        match self {
            Self::Reopen(failure) => Some(failure.error()),
            Self::Binding(failure) => Some(failure.error()),
            Self::Drive(_) => None,
        }
    }

    pub(in crate::node_runtime) fn drive_failure(
        &self,
    ) -> Option<&RemotePartAbortDriveFailure<'_>> {
        match self {
            Self::Drive(failure) => Some(failure),
            _ => None,
        }
    }
}

#[must_use = "a section-release error is diagnostic; the abort is confirmed"]
pub(in crate::node_runtime) struct ConfirmedRemotePartAbort {
    pub(in crate::node_runtime) id: MetadataCommandId,
    pub(in crate::node_runtime) section_release_error: Option<StoreError>,
}

#[must_use = "retains the original request, section, and installation observation"]
pub(in crate::node_runtime) struct StoppedRemotePartAbortInstallation<'route> {
    failure: RemotePartAbortInstallationFailure<'route>,
    stop: RemotePartAbortRetryStop,
}

impl StoppedRemotePartAbortInstallation<'_> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn may_have_installed(&self) -> bool {
        self.failure.may_have_installed()
    }

    pub(in crate::node_runtime) fn stop(&self) -> &RemotePartAbortRetryStop {
        &self.stop
    }
}

#[must_use = "retains the exact abort and observations for recovery; cannot retry"]
pub(in crate::node_runtime) struct StoppedRemotePartAbort<'route> {
    failure: RemoteStreamAbortFinishFailure<'route>,
    stop: RemotePartAbortRetryStop,
}

impl StoppedRemotePartAbort<'_> {
    pub(in crate::node_runtime) fn stop(&self) -> &RemotePartAbortRetryStop {
        &self.stop
    }

    pub(in crate::node_runtime) fn error(&self) -> &RemoteStreamAbortFinishError {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.failure.section.id
    }
}

#[must_use = "failed reopen retains parked abort-only custody"]
pub(in crate::node_runtime) struct RemotePartAbortReopenFailure(RemoteAppendResumeFailure);

#[must_use = "failed binding retains the original held abort section"]
pub(in crate::node_runtime) struct RemotePartAbortBindingFailure<'route> {
    abort: Box<ReopenedRemotePartAbort<'route>>,
    error: Error,
}

#[must_use = "only the original request can be installed on this section"]
pub(in crate::node_runtime) struct RemotePartAbortInstallation<'route> {
    abort: ReopenedRemotePartAbort<'route>,
    expected: ExpectedStreamAppendState,
    transport: ParkedPartAbortTransport,
    replicas: Vec<&'route UnixStorageNodeClient>,
    uncertain: bool,
}

#[must_use = "carries the exact request and accumulated acceptance evidence"]
pub(in crate::node_runtime) struct RemotePartAbortInstallationFailure<'route> {
    installation: Box<RemotePartAbortInstallation<'route>>,
    error: Error,
}

#[must_use = "installed abort still owns its section, pending command and cohort"]
pub(in crate::node_runtime) struct InstalledRemotePartAbort<'route> {
    abort: ReopenedRemotePartAbort<'route>,
    pending: CompletePendingEvidence,
    replicas: Vec<&'route UnixStorageNodeClient>,
}

impl ParkedRemoteAppendSuccessor {
    /// Consume the confirmed append successor without making append, finalization,
    /// or a fallback abort available to the request caller.
    pub(in crate::node_runtime) fn abort_upload_part(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ConfirmedRemotePartAbort, RemotePartAbortRequestFailure<'_>> {
        self.reopen_part_abort(admission)
            .map_err(RemotePartAbortRequestFailure::Reopen)?
            .finish_request()
    }

    pub(in crate::node_runtime) fn reopen_part_abort(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePartAbort<'_>, RemotePartAbortReopenFailure> {
        if !matches!(
            &self.state.expected,
            ExpectedStreamAppendState::UploadPart { .. }
        ) {
            return Err(RemotePartAbortReopenFailure(RemoteAppendResumeFailure {
                parked: Box::new(self),
                error: Error::Window(
                    "parked UploadPart abort requires an UploadPart stream".into(),
                ),
            }));
        }
        self.resume(admission)
            .map(ReopenedRemotePartAbort)
            .map_err(RemotePartAbortReopenFailure)
    }
}

impl RemotePartAbortReopenFailure {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.0.error()
    }
    pub(in crate::node_runtime) fn retry(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<ReopenedRemotePartAbort<'_>, Self> {
        self.0.into_parked().reopen_part_abort(admission)
    }
}

impl<'route> ReopenedRemotePartAbort<'route> {
    pub(in super::super) fn finish_request(
        self,
    ) -> Result<ConfirmedRemotePartAbort, RemotePartAbortRequestFailure<'route>> {
        use RemotePartAbortRequestFailure as Failed;
        let completed = self
            .bind_installation()
            .map_err(Failed::Binding)?
            .drive()
            .map_err(Failed::Drive)?;
        Ok(ConfirmedRemotePartAbort {
            id: completed.0.id,
            section_release_error: completed.release_section().err(),
        })
    }

    fn borrow_installation(
        &self,
    ) -> Result<crate::node_client::CompletePrimarySessionBorrow<'_>, Error> {
        let OwnedRemoteAppendSuccessor { window, primary } = &self.0;
        window.require_valid()?;
        let id = window.id();
        let held = primary.session.borrow_complete_primary(
            primary.client,
            id.pg_id(),
            id.cluster_epoch(),
            window
                .read
                .deadline()
                .min(window.terminal.owner.work_deadline()),
        )?;
        window.read.require_remote_session(&held)?;
        Ok(held)
    }

    pub(in crate::node_runtime) fn bind_installation(
        self,
    ) -> Result<RemotePartAbortInstallation<'route>, RemotePartAbortBindingFailure<'route>> {
        let result = (|| {
            let OwnedRemoteAppendSuccessor { window, primary } = &self.0;
            let replicas = RemoteEofSection::capture_replicas(window)?;
            let expected = window.read.stream_part_eof_expected(
                window.terminal.owner.route.topology(),
                &primary.expected,
            )?;
            let transport = window.bind_parked_part_abort_transport(
                primary.client,
                &primary.session,
                &expected,
            )?;
            Ok::<_, Error>((replicas, expected, transport))
        })();
        match result {
            Ok((replicas, expected, transport)) => Ok(RemotePartAbortInstallation {
                abort: self,
                expected,
                transport,
                replicas,
                uncertain: false,
            }),
            Err(error) => Err(RemotePartAbortBindingFailure {
                abort: Box::new(self),
                error,
            }),
        }
    }
}

impl<'route> RemotePartAbortBindingFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn retry(
        self,
    ) -> Result<RemotePartAbortInstallation<'route>, Self> {
        self.abort.bind_installation()
    }
}

impl<'route> RemotePartAbortInstallation<'route> {
    pub(in crate::node_runtime) fn drive(
        self,
    ) -> Result<CompletedRemoteStreamAbort<'route>, RemotePartAbortDriveFailure<'route>> {
        self.drive_with_wait(std::thread::sleep)
    }

    pub(in crate::node_runtime) fn drive_with_wait(
        self,
        mut wait: impl FnMut(Duration),
    ) -> Result<CompletedRemoteStreamAbort<'route>, RemotePartAbortDriveFailure<'route>> {
        let mut budget = RetryBudget::default();
        let mut result = self.install();
        loop {
            let failure = match result {
                Ok(installed) => {
                    return installed
                        .finish_in_budget(&mut budget, &mut wait)
                        .map_err(RemotePartAbortDriveFailure::Finish);
                }
                Err(failure) => failure,
            };
            let cause = match failure.error() {
                Error::Store(error) => Some(error),
                _ => None,
            };
            let installation = &failure.installation;
            let window = &installation.abort.0.window;
            if let Err(stop) = budget.admit(
                cause,
                window
                    .read
                    .deadline()
                    .min(window.terminal.owner.work_deadline()),
                window.read.publication_cutoff(),
                || installation.abort.borrow_installation().map(drop),
                &mut wait,
            ) {
                return Err(RemotePartAbortDriveFailure::Installation(Box::new(
                    StoppedRemotePartAbortInstallation { failure, stop },
                )));
            }
            result = failure.retry();
        }
    }

    pub(in crate::node_runtime) fn install(
        mut self,
    ) -> Result<InstalledRemotePartAbort<'route>, RemotePartAbortInstallationFailure<'route>> {
        let result = (|| {
            let OwnedRemoteAppendSuccessor { window, primary } = &self.abort.0;
            let id = window.id();
            let mut held = self.abort.borrow_installation()?;
            let prior = std::mem::replace(&mut self.uncertain, true);
            let bytes = match held.install_parked_part_abort(&self.transport) {
                Ok(bytes) => bytes,
                Err(InsertError::Definitive(error)) => {
                    self.uncertain = prior;
                    return Err(error.into());
                }
                Err(InsertError::MayHaveApplied(error)) => return Err(error.into()),
            };
            let reply = self
                .transport
                .decode_response(&bytes)
                .map_err(|e| Error::Window(e.to_string()))?;
            let topology = window.terminal.owner.route.topology();
            let request = CompletePendingRequest::new(id.pg_id(), id.cluster_epoch(), topology)
                .map_err(|e| Error::Window(e.to_string()))?;
            let pending = held.inspect_stream_introduction_pending(
                primary.client,
                &request,
                window.read.publication_cutoff(),
            )?;
            pending.require_exact_unstarted_command(&reply)?;
            window
                .read
                .capture_parked_part_abort_reply(topology, &self.expected, reply)?;
            Ok(pending)
        })();
        match result {
            Ok(pending) => Ok(InstalledRemotePartAbort {
                abort: self.abort,
                pending,
                replicas: self.replicas,
            }),
            Err(error) => Err(RemotePartAbortInstallationFailure {
                installation: Box::new(self),
                error,
            }),
        }
    }
}

impl<'route> RemotePartAbortInstallationFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
    pub(in crate::node_runtime) fn may_have_installed(&self) -> bool {
        self.installation.uncertain
    }
    pub(in crate::node_runtime) fn retry(self) -> Result<InstalledRemotePartAbort<'route>, Self> {
        self.installation.install()
    }
}

impl InstalledRemotePartAbort<'_> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.pending.id().expect("validated exact pending abort")
    }
}

impl<'route> InstalledRemotePartAbort<'route> {
    pub(in crate::node_runtime) fn finish_with_retry(
        self,
    ) -> Result<CompletedRemoteStreamAbort<'route>, Box<StoppedRemotePartAbort<'route>>> {
        self.finish_with_wait(std::thread::sleep)
    }

    pub(in crate::node_runtime) fn finish_with_wait(
        self,
        wait: impl FnMut(Duration),
    ) -> Result<CompletedRemoteStreamAbort<'route>, Box<StoppedRemotePartAbort<'route>>> {
        self.finish_in_budget(&mut RetryBudget::default(), wait)
    }

    fn finish_in_budget(
        self,
        budget: &mut RetryBudget,
        mut wait: impl FnMut(Duration),
    ) -> Result<CompletedRemoteStreamAbort<'route>, Box<StoppedRemotePartAbort<'route>>> {
        let mut result = self.finish();
        loop {
            let failure = match result {
                Ok(completed) => return Ok(completed),
                Err(failure) => failure,
            };
            if let Err(stop) = budget.admit(
                failure.retry_cause(),
                failure.section.deadline,
                failure.section.cutoff,
                || failure.require_retry_authority().map_err(Error::from),
                &mut wait,
            ) {
                return Err(Box::new(StoppedRemotePartAbort { failure, stop }));
            }
            result = failure.retry();
        }
    }

    pub(in crate::node_runtime) fn finish(self) -> FinishResult<'route> {
        let Self {
            abort: ReopenedRemotePartAbort(abort),
            pending,
            replicas,
        } = self;
        finish_confirmed_abort(abort, pending, replicas)
    }
}
