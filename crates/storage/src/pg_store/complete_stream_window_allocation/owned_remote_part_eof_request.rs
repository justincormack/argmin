// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Candidate UploadPart EOF driver. Once terminal effects could have started,
//! failure is handed to durable recovery rather than to an abort or new attempt.
use super::{finish::RemotePartEofRetryStop, *};

#[derive(Debug)]
pub(in crate::node_runtime) enum RemotePartEofRequestError<E> {
    Early(Box<ParkedPartEofEarlyFailure>),
    AcquisitionUnconfirmed(Box<UnconfirmedPartEofAcquisition>),
    Binding(Error),
    Reservation(crate::BucketSnapshotLoadError),
    PreInstall(ReleasedPartEofFailure<E>),
    PreInstallReleaseUnconfirmed(Box<UnconfirmedPartEofRelease<E>>),
    Preparation(Error),
    RecoveryRequired(RemotePartEofStopped),
}

#[must_use = "reservation acquisition may have committed; retain EOF for recovery only"]
pub(in crate::node_runtime) struct UnconfirmedPartEofAcquisition {
    eof: ParkedUploadPartEof,
    attempt: Box<crate::cluster::BucketReservationAcquireAttempt>,
    error: crate::BucketSnapshotLoadError,
}

impl std::fmt::Debug for UnconfirmedPartEofAcquisition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnconfirmedPartEofAcquisition")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl UnconfirmedPartEofAcquisition {
    pub(in crate::node_runtime) fn error(&self) -> &crate::BucketSnapshotLoadError {
        &self.error
    }

    pub(in crate::node_runtime) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let session = self.eof.parked.state.expected.session();
        (&session.bucket, &session.key, &session.session_id)
    }

    pub(in crate::node_runtime) fn body(&self) -> (u64, u64) {
        (self.eof.size, self.eof.crc64)
    }

    pub(in crate::node_runtime) fn matches_acquisition(
        &self,
        bucket_pg: crate::PgId,
        record: &crate::BucketWriteReservationRecord,
    ) -> bool {
        self.attempt.matches_record(bucket_pg, record)
    }
}

#[derive(Debug)]
pub(in crate::node_runtime) enum PartEofEarlyError {
    Binding(Error),
    Route(crate::StoreFailure),
    Reservation(crate::BucketSnapshotLoadError),
}

#[must_use = "an early failure retains only EOF authority, with the original size and checksum"]
pub(in crate::node_runtime) struct ParkedPartEofEarlyFailure {
    eof: ParkedUploadPartEof,
    error: PartEofEarlyError,
}

impl std::fmt::Debug for ParkedPartEofEarlyFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParkedPartEofEarlyFailure")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl ParkedPartEofEarlyFailure {
    pub(in crate::node_runtime) fn error(&self) -> &PartEofEarlyError {
        &self.error
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_reservation_error(
        &self,
    ) -> Option<&crate::BucketSnapshotLoadError> {
        match &self.error {
            PartEofEarlyError::Reservation(error) => Some(error),
            _ => None,
        }
    }

    /// Re-admit the same EOF and its body facts. No primary section is held
    /// and no terminal installation was attempted. This is only available
    /// when the preceding attempt is known not to have acquired a proof.
    pub(in crate::node_runtime) fn retry<T, E>(
        self,
        admission: &crate::StorageClusterRouteAdmission,
        decide: impl FnOnce(
            crate::StreamPartFinalizeSnapshot,
        ) -> Result<crate::PreparedStreamPartCommit<T>, E>,
    ) -> Result<RemotePartEofConfirmed<T>, Box<RemotePartEofRequestError<E>>> {
        self.eof.finish(admission, decide)
    }
}

impl ParkedUploadPartEof {
    fn fail_early<E>(self, error: PartEofEarlyError) -> Box<RemotePartEofRequestError<E>> {
        Box::new(RemotePartEofRequestError::Early(Box::new(
            ParkedPartEofEarlyFailure { eof: self, error },
        )))
    }
}

// The scoped type is deliberately not the request error. Only the outer
// scope result, after proof release, can become an abort-only handoff.
enum ScopedEofFailure<E> {
    BeforeInstall(PreInstallCustody, PreInstallReason<E>),
    Other(Box<RemotePartEofRequestError<E>>),
}

#[derive(Debug)]
enum PreInstallReason<E> {
    Early(RemotePartEofDecisionError<E>),
    NotInstalled(Box<RemotePartEofStopped>),
}

enum PreInstallCustody {
    Parked(Box<ParkedRemoteAppendSuccessor>),
    SectionUnconfirmed(Box<RemoteAppendParkFailure>),
}

impl From<DeclinedPartParkResult> for PreInstallCustody {
    fn from(result: DeclinedPartParkResult) -> Self {
        match result {
            Ok(parked) => Self::Parked(Box::new(parked)),
            Err(section) => Self::SectionUnconfirmed(section),
        }
    }
}

use release_gate::{ReleasedPartEofFailure, UnconfirmedPartEofRelease};

mod release_gate {
    use super::*;
    use crate::cluster::{
        StreamPartAcquisitionOutcome, StreamPartScopeExit, UnconfirmedStreamPartRelease,
    };

    #[must_use = "retains parked UploadPart custody after finalization proof release"]
    pub(in crate::node_runtime) struct ReleasedPartEofFailure<E> {
        custody: PreInstallCustody,
        error: PreInstallReason<E>,
    }

    impl<E: std::fmt::Debug> std::fmt::Debug for ReleasedPartEofFailure<E> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let mut debug = f.debug_struct("ReleasedPartEofFailure");
            debug.field("error", &self.error);
            if let PreInstallCustody::SectionUnconfirmed(section) = &self.custody {
                debug.field("section_release_error", section.error());
            }
            debug.finish_non_exhaustive()
        }
    }

    #[must_use = "cannot abort until the original proof release is confirmed"]
    pub(in crate::node_runtime) struct UnconfirmedPartEofRelease<E> {
        custody: PreInstallCustody,
        error: PreInstallReason<E>,
        release: Box<UnconfirmedStreamPartRelease>,
    }

    impl<E: std::fmt::Debug> std::fmt::Debug for UnconfirmedPartEofRelease<E> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("UnconfirmedPartEofRelease")
                .field("error", &self.error)
                .field("release_error", self.release.error())
                .finish_non_exhaustive()
        }
    }

    impl<E> UnconfirmedPartEofRelease<E> {
        pub(in crate::node_runtime) fn reconcile(
            self,
        ) -> Result<ReleasedPartEofFailure<E>, Box<Self>> {
            let Self {
                custody,
                error,
                release,
            } = self;
            match release.reconcile() {
                Ok(()) => Ok(ReleasedPartEofFailure { custody, error }),
                Err(release) => Err(Box::new(Self {
                    custody,
                    error,
                    release,
                })),
            }
        }
    }

    impl<E> ReleasedPartEofFailure<E> {
        pub(in crate::node_runtime) fn request_error(&self) -> Option<&E> {
            match &self.error {
                PreInstallReason::Early(RemotePartEofDecisionError::Request(error)) => Some(error),
                _ => None,
            }
        }

        #[cfg(test)]
        pub(in crate::node_runtime) fn into_abort(self) -> Result<PartEofAbortAfterRelease, Self> {
            match self.custody {
                PreInstallCustody::Parked(parked) => Ok(PartEofAbortAfterRelease(parked)),
                PreInstallCustody::SectionUnconfirmed(_) => Err(self),
            }
        }
    }

    #[cfg(test)]
    #[must_use = "retains parked abort-only custody after both releases"]
    pub(in crate::node_runtime) struct PartEofAbortAfterRelease(Box<ParkedRemoteAppendSuccessor>);

    #[cfg(test)]
    impl PartEofAbortAfterRelease {
        pub(in crate::node_runtime) fn abort(
            self,
            admission: &crate::StorageClusterRouteAdmission,
        ) -> Result<ConfirmedRemotePartAbort, RemotePartAbortRequestFailure<'_>> {
            self.0.abort_upload_part(admission)
        }
    }

    impl ParkedRemoteAppendSuccessor {
        pub(in crate::node_runtime) fn finish_upload_part_eof<T, E>(
            self,
            admission: &crate::StorageClusterRouteAdmission,
            input: &crate::StreamPartFinalizeInput<'_>,
            decide: impl FnOnce(
                crate::StreamPartFinalizeSnapshot,
            ) -> Result<crate::PreparedStreamPartCommit<T>, E>,
        ) -> Result<RemotePartEofConfirmed<T>, Box<RemotePartEofRequestError<E>>> {
            ParkedUploadPartEof {
                parked: self,
                size: input.total_size,
                crc64: input.payload_crc64,
            }
            .finish_with_input(admission, input, decide)
        }
    }

    impl ParkedUploadPartEof {
        pub(super) fn finish_with_input<T, E>(
            self,
            admission: &crate::StorageClusterRouteAdmission,
            input: &crate::StreamPartFinalizeInput<'_>,
            decide: impl FnOnce(
                crate::StreamPartFinalizeSnapshot,
            ) -> Result<crate::PreparedStreamPartCommit<T>, E>,
        ) -> Result<RemotePartEofConfirmed<T>, Box<RemotePartEofRequestError<E>>> {
            use PartEofEarlyError as Early;
            let session = match self.parked.require_part_eof_subject(admission, input) {
                Ok(session) => session,
                Err(error) => return Err(self.fail_early(Early::Binding(error))),
            };
            let route = match admission.active_multipart_object_route(&session.bucket, &session.key)
            {
                Ok(route) => route,
                Err(error) => return Err(self.fail_early(Early::Route(error))),
            };
            let cutoff = match self.parked.reservation_cutoff() {
                Ok(cutoff) => cutoff,
                Err(error) => return Err(self.fail_early(Early::Binding(error))),
            };
            // The scope can decline to invoke the action. Keep EOF custody on
            // this side until scope entry; dropping the closure must not drop it.
            let mut pending_eof = Some(self);
            let exit = route.with_stream_part_finalization_scope_under(input, cutoff, |scope| {
                let eof = pending_eof
                    .take()
                    .expect("finalization scope is entered at most once");
                eof.parked
                    .finish_upload_part_eof_in_scope(admission, scope, input, |snapshot| {
                        // Accept the same logical decision as the foreground
                        // finalizer, but never take a caller-selected timestamp.
                        let crate::PreparedStreamPartCommit {
                            value, checksum, ..
                        } = decide(snapshot.clone())?;
                        Ok((checksum, value))
                    })
            });
            let exit = match exit {
                Ok(exit) => exit,
                Err(error) => {
                    // An outer scope error is only possible before its action.
                    let eof = pending_eof.expect("failed scope entry retains original EOF");
                    return Err(match error.into_acquisition_outcome() {
                        StreamPartAcquisitionOutcome::NotAcquired(error) => {
                            eof.fail_early(Early::Reservation(error))
                        }
                        StreamPartAcquisitionOutcome::Unconfirmed { attempt, error } => {
                            Box::new(RemotePartEofRequestError::AcquisitionUnconfirmed(Box::new(
                                UnconfirmedPartEofAcquisition {
                                    eof,
                                    attempt,
                                    error,
                                },
                            )))
                        }
                    });
                }
            };
            match exit {
                StreamPartScopeExit::Finished(result) => result.map_err(|failure| match failure {
                    ScopedEofFailure::BeforeInstall(custody, error) => {
                        Box::new(RemotePartEofRequestError::PreInstall(
                            ReleasedPartEofFailure { custody, error },
                        ))
                    }
                    ScopedEofFailure::Other(error) => error,
                }),
                StreamPartScopeExit::ReleaseUnconfirmed(
                    Err(ScopedEofFailure::BeforeInstall(custody, error)),
                    release,
                ) => Err(Box::new(
                    RemotePartEofRequestError::PreInstallReleaseUnconfirmed(Box::new(
                        UnconfirmedPartEofRelease {
                            custody,
                            error,
                            release,
                        },
                    )),
                )),
                StreamPartScopeExit::ReleaseUnconfirmed(_, release) => Err(Box::new(
                    RemotePartEofRequestError::Reservation(release.into_error()),
                )),
            }
        }
    }
}

impl ParkedEmptyUploadPart {
    pub(in crate::node_runtime::pg_store) fn finish<T, E>(
        self,
        admission: &crate::StorageClusterRouteAdmission,
        decide: impl FnOnce(
            crate::StreamPartFinalizeSnapshot,
        ) -> Result<crate::PreparedStreamPartCommit<T>, E>,
    ) -> Result<RemotePartEofConfirmed<T>, Box<RemotePartEofRequestError<E>>> {
        self.into_eof().finish(admission, decide)
    }
}

impl ParkedUploadPartEof {
    pub(in crate::node_runtime::pg_store) fn finish<T, E>(
        self,
        admission: &crate::StorageClusterRouteAdmission,
        decide: impl FnOnce(
            crate::StreamPartFinalizeSnapshot,
        ) -> Result<crate::PreparedStreamPartCommit<T>, E>,
    ) -> Result<RemotePartEofConfirmed<T>, Box<RemotePartEofRequestError<E>>> {
        let session = self.parked.state.expected.session();
        let crate::StreamUploadTarget::UploadPart {
            upload_id,
            part_number,
        } = &session.target
        else {
            return Err(self.fail_early(PartEofEarlyError::Binding(Error::Window(
                "EOF requires a parked UploadPart".into(),
            ))));
        };
        let upload_id = upload_id.clone();
        let session_id = session.session_id.clone();
        let input = crate::StreamPartFinalizeInput {
            upload_id: &upload_id,
            part_number: *part_number,
            session_id: &session_id,
            total_size: self.size,
            payload_crc64: self.crc64,
        };
        self.finish_with_input(admission, &input, decide)
    }
}

impl<E> RemotePartEofRequestError<E> {
    pub(in crate::node_runtime) fn into_unconfirmed_acquisition(
        self: Box<Self>,
    ) -> Result<Box<UnconfirmedPartEofAcquisition>, Box<Self>> {
        match *self {
            Self::AcquisitionUnconfirmed(recovery) => Ok(recovery),
            _ => Err(self),
        }
    }

    pub(in crate::node_runtime) fn into_early_retry(
        self: Box<Self>,
    ) -> Result<Box<ParkedPartEofEarlyFailure>, Box<Self>> {
        match *self {
            Self::Early(failure) => Ok(failure),
            _ => Err(self),
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime) fn into_unconfirmed_release(
        self: Box<Self>,
    ) -> Result<Box<UnconfirmedPartEofRelease<E>>, Box<Self>> {
        match *self {
            Self::PreInstallReleaseUnconfirmed(unconfirmed) => Ok(unconfirmed),
            _ => Err(self),
        }
    }
    #[cfg(test)]
    pub(in crate::node_runtime) fn into_released_pre_install(
        self: Box<Self>,
    ) -> Result<ReleasedPartEofFailure<E>, Box<Self>> {
        match *self {
            Self::PreInstall(released) => Ok(released),
            _ => Err(self),
        }
    }

    pub(in crate::node_runtime) fn request_error(&self) -> Option<&E> {
        match self {
            Self::PreInstall(failure) => failure.request_error(),
            _ => None,
        }
    }

    pub(in crate::node_runtime) fn recovery_required(&self) -> Option<&RemotePartEofStopped> {
        match self {
            Self::RecoveryRequired(stopped) => Some(stopped),
            _ => None,
        }
    }
}

pub(in crate::node_runtime) struct RemotePartEofStopped {
    id: MetadataCommandId,
    pub(in crate::node_runtime) error: Box<RemoteStreamPartFinishError>,
    pub(in crate::node_runtime) stop: RemotePartEofRetryStop,
    command_sha256: [u8; 32],
    reservation: crate::metadata_command::BucketWriteReservationProof,
    #[cfg(any(test, feature = "test-hooks"))]
    fixture_publication: Option<super::finish::FixtureEofPublication>,
    #[cfg(any(test, feature = "test-hooks"))]
    fixture_terminal_progress: Option<(
        TerminalReservationObservation,
        TerminalSlotRetirementObservation,
    )>,
}

impl std::fmt::Debug for RemotePartEofStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemotePartEofStopped")
            .field("id", &self.id)
            .field("command_sha256", &self.command_sha256)
            .field("error", &self.error)
            .field("stop", &self.stop)
            .finish_non_exhaustive()
    }
}

impl RemotePartEofStopped {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_release_unconfirmed(&self) -> bool {
        self.fixture_terminal_progress
            == Some((
                TerminalReservationObservation::Unconfirmed,
                TerminalSlotRetirementObservation::NoAttemptObserved,
            ))
            && matches!(*self.error, RemoteStreamPartFinishError::Release(_))
            && matches!(self.stop, RemotePartEofRetryStop::Exhausted)
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_retirement_unconfirmed(&self) -> bool {
        self.fixture_terminal_progress
            == Some((
                TerminalReservationObservation::Released,
                TerminalSlotRetirementObservation::Unconfirmed,
            ))
            && matches!(
                *self.error,
                RemoteStreamPartFinishError::Retirement(CompleteRetirementSendError::Unconfirmed(
                    _
                ))
            )
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_unconfirmed_marker_without_apply(&self) -> bool {
        self.fixture_publication.as_ref().is_some_and(|progress| {
            progress.marker == PublicationObservation::Unconfirmed
                && progress.applications.iter().all(|(_, observation)| {
                    *observation == ApplicationObservation::NoAttemptObserved
                })
        })
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_witness_apply_unconfirmed(
        &self,
        witness: NodeId,
    ) -> bool {
        matches!(self.stop, RemotePartEofRetryStop::Exhausted)
            && self.fixture_publication.as_ref().is_some_and(|progress| {
                progress.marker == PublicationObservation::MarkerConfirmed
                    && progress.applications.iter().any(|(node, phase)| {
                        *node == witness && *phase == ApplicationObservation::Unconfirmed
                    })
                    && progress.applications.iter().all(|(node, phase)| {
                        *node == witness || *phase == ApplicationObservation::NoAttemptObserved
                    })
            })
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_primary_apply_unconfirmed(
        &self,
        witness: NodeId,
        primary: NodeId,
    ) -> bool {
        self.fixture_publication.as_ref().is_some_and(|progress| {
            progress.marker == PublicationObservation::MarkerConfirmed
                && progress
                    .applications
                    .contains(&(witness, ApplicationObservation::Applied))
                && progress
                    .applications
                    .contains(&(primary, ApplicationObservation::Unconfirmed))
                && progress.applications.iter().all(|(node, phase)| {
                    *node == witness
                        || *node == primary
                        || *phase == ApplicationObservation::NoAttemptObserved
                })
        })
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_stopped_during_installation(&self) -> bool {
        matches!(*self.error, RemoteStreamPartFinishError::Installation(_))
    }

    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.id
    }

    pub(in crate::node_runtime) fn matches_command(
        &self,
        id: MetadataCommandId,
        sha256: [u8; 32],
    ) -> bool {
        self.id == id && self.command_sha256 == sha256
    }

    pub(in crate::node_runtime) fn matches_reservation(
        &self,
        record: &crate::BucketWriteReservationRecord,
    ) -> bool {
        self.reservation.matches_record(record)
    }
}

#[must_use = "section release is diagnostic once the UploadPart is confirmed"]
pub(in crate::node_runtime) struct RemotePartEofConfirmed<T> {
    pub(in crate::node_runtime) outcome: crate::FinalizeStreamPartOutcome<T>,
    pub(in crate::node_runtime) section_release_error: Option<StoreError>,
}

impl ParkedRemoteAppendSuccessor {
    fn reservation_cutoff(&self) -> Result<crate::types::AdmittedRouteEffectFence, Error> {
        let read = &self.state.read;
        read.require_valid()?;
        let terminal = self.state.terminal.captured_deadline();
        let wall = read
            .publication_cutoff()
            .portable_wall_valid_until_ms
            .min(terminal.portable.portable_wall_valid_until_ms);
        let now = crate::clock::monotonic_time_millis();
        let remaining = read
            .deadline()
            .min(terminal.local)
            .saturating_duration_since(Instant::now());
        let local = now.saturating_add(u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX));
        Ok(read
            .effect_fence()
            .constrain_forwarded_cutoff(wall, local)?)
    }

    fn finish_upload_part_eof_in_scope<T, E>(
        self,
        admission: &crate::StorageClusterRouteAdmission,
        scope: &mut StreamPartFinalizationScope<'_, '_>,
        input: &crate::StreamPartFinalizeInput<'_>,
        decide: impl FnOnce(
            &crate::StreamPartFinalizeSnapshot,
        ) -> Result<(Option<crate::ChecksumBytes>, T), E>,
    ) -> Result<RemotePartEofConfirmed<T>, ScopedEofFailure<E>> {
        let reserved = self
            .bind_part_eof_reservation(admission, scope, input)
            .map_err(|failure| {
                ScopedEofFailure::BeforeInstall(
                    PreInstallCustody::Parked(failure.parked),
                    PreInstallReason::Early(RemotePartEofDecisionError::Storage(failure.error)),
                )
            })?;
        let snapshot = reserved
            .prepare_snapshot()
            .map_err(|failure| match failure.state {
                Retry::Reopen(owner, error) => {
                    let ReservedRemotePartEof { parked, .. } = *owner;
                    ScopedEofFailure::BeforeInstall(
                        PreInstallCustody::Parked(Box::new(parked)),
                        PreInstallReason::Early(RemotePartEofDecisionError::Storage(error)),
                    )
                }
                Retry::Snapshot(owner, error) => {
                    let ReservedSnapshot {
                        eof: ReopenedRemotePartEof(successor),
                        ..
                    } = *owner;
                    ScopedEofFailure::BeforeInstall(
                        successor.park().into(),
                        PreInstallReason::Early(RemotePartEofDecisionError::Storage(error)),
                    )
                }
            })?;
        let preparation = snapshot.decide(decide).map_err(|failure| {
            let (custody, error) = failure.park();
            ScopedEofFailure::BeforeInstall(custody.into(), PreInstallReason::Early(error))
        })?;
        let prepared = preparation.prepare().map_err(|failure| {
            let (custody, error) = failure.park();
            ScopedEofFailure::BeforeInstall(
                custody.into(),
                PreInstallReason::Early(RemotePartEofDecisionError::Storage(error)),
            )
        })?;
        prepared.finish_part_eof()
    }
}

impl<T> PreparedRemotePartEofTerminal<'_, '_, T> {
    fn finish_part_eof<E>(self) -> Result<RemotePartEofConfirmed<T>, ScopedEofFailure<E>> {
        let id = self.id();
        // Freeze the attempted command and proof before any installation can
        // become ambiguous. The occupied slot may later be absent or reused.
        let (command_sha256, reservation) = self.terminal.recovery_evidence().map_err(|error| {
            ScopedEofFailure::Other(Box::new(RemotePartEofRequestError::Preparation(error)))
        })?;
        let mut result = self.finish();
        let completed = loop {
            match result {
                Ok(completed) => break completed,
                Err(failure) if failure.retry_stop().is_none() => result = failure.retry(),
                Err(failure) => {
                    #[cfg(any(test, feature = "test-hooks"))]
                    let fixture_publication = failure.fixture_publication();
                    #[cfg(any(test, feature = "test-hooks"))]
                    let fixture_terminal_progress = failure.fixture_terminal_progress();
                    let (error, stop, parked) = failure.into_stopped();
                    let stopped = RemotePartEofStopped {
                        id,
                        error,
                        stop,
                        command_sha256,
                        reservation,
                        #[cfg(any(test, feature = "test-hooks"))]
                        fixture_publication,
                        #[cfg(any(test, feature = "test-hooks"))]
                        fixture_terminal_progress,
                    };
                    return Err(match parked {
                        Some(custody) => ScopedEofFailure::BeforeInstall(
                            custody.into(),
                            PreInstallReason::NotInstalled(Box::new(stopped)),
                        ),
                        None => ScopedEofFailure::Other(Box::new(
                            RemotePartEofRequestError::RecoveryRequired(stopped),
                        )),
                    });
                }
            }
        };
        let (outcome, section_release_error) = match completed.release() {
            Ok(outcome) => (outcome, None),
            Err(failure) => {
                let (outcome, error) = failure.into_parts();
                (outcome, Some(error))
            }
        };
        Ok(RemotePartEofConfirmed {
            outcome,
            section_release_error,
        })
    }
}
