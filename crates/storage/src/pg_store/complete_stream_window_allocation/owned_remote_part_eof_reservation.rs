// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Bind the existing finalization scope before acquiring the object's primary
//! section. All later operations own both in the original order.
use super::*;
use crate::cluster::{StreamPartFinalizationBinding, StreamPartFinalizationScope};

#[path = "owned_remote_part_eof_finish.rs"]
mod finish;
#[path = "owned_remote_part_eof_request.rs"]
mod request;
#[cfg(any(test, feature = "test-hooks"))]
pub(in crate::node_runtime) use request::{RemotePartEofRequestError, RemotePartEofStopped};

#[must_use = "failed binding retains EOF-only custody without a primary section"]
pub(in crate::node_runtime) struct PartEofReservationFailure {
    parked: Box<ParkedRemoteAppendSuccessor>,
    error: Error,
}

#[must_use = "reserved UploadPart EOF can only prepare its exact terminal command"]
pub(in crate::node_runtime) struct ReservedRemotePartEof<'request, 'route> {
    parked: ParkedRemoteAppendSuccessor,
    admission: &'route crate::StorageClusterRouteAdmission,
    binding: StreamPartFinalizationBinding<'request>,
    body: (u64, u64),
}

#[must_use = "failed preparation retains the original proof and EOF phase"]
pub(in crate::node_runtime) struct ReservedRemotePartEofFailure<'request, 'route> {
    state: Retry<'request, 'route>,
}

enum Retry<'request, 'route> {
    Reopen(Box<ReservedRemotePartEof<'request, 'route>>, Error),
    Snapshot(Box<ReservedSnapshot<'request, 'route>>, Error),
}

struct ReservedSnapshot<'request, 'route> {
    eof: ReopenedRemotePartEof<'route>,
    binding: StreamPartFinalizationBinding<'request>,
    body: (u64, u64),
}

#[must_use = "snapshot and finalization proof stay bound to the same primary section"]
pub(in crate::node_runtime) struct ReservedRemotePartSnapshot<'request, 'route> {
    snapshot: PreparedRemotePartEof<'route>,
    binding: StreamPartFinalizationBinding<'request>,
    body: (u64, u64),
}

#[must_use = "the terminal command cannot leave its proof scope or original section"]
pub(in crate::node_runtime) struct PreparedRemotePartEofTerminal<'request, 'route, T> {
    terminal: RequestStreamPartTerminal<'request, 'route>,
    section: RemoteEofSection<'route>,
    value: T,
    append_origin: (ExpectedStreamAppendState, Option<u32>),
}

#[must_use = "failed terminal preparation retains the exact snapshot, proof and request"]
pub(in crate::node_runtime) struct RemotePartEofTerminalFailure<'request, 'route, T> {
    failure: RemoteStreamPartPreparationFailure<'request, 'route>,
    section: RemoteEofSection<'route>,
    value: T,
    append_origin: (ExpectedStreamAppendState, Option<u32>),
}

#[derive(Debug)]
pub(in crate::node_runtime) enum RemotePartEofDecisionError<E> {
    Storage(Error),
    Request(E),
}

#[must_use = "failed decision retains EOF-only snapshot and reservation custody"]
pub(in crate::node_runtime) struct RemotePartEofDecisionFailure<'request, 'route, E> {
    snapshot: Box<ReservedRemotePartSnapshot<'request, 'route>>,
    error: RemotePartEofDecisionError<E>,
}

impl<E> RemotePartEofDecisionFailure<'_, '_, E> {
    fn park(self) -> (DeclinedPartParkResult, RemotePartEofDecisionError<E>) {
        let Self { snapshot, error } = self;
        let PreparedRemotePartEof {
            snapshot,
            section,
            append_origin,
        } = snapshot.snapshot;
        let park = DeclinedPartSnapshotPark::new(section, append_origin);
        (snapshot.park_declined(park), error)
    }

    pub(in crate::node_runtime) fn error(&self) -> &RemotePartEofDecisionError<E> {
        &self.error
    }
    pub(in crate::node_runtime) fn storage_error(&self) -> Option<&Error> {
        match &self.error {
            RemotePartEofDecisionError::Storage(error) => Some(error),
            RemotePartEofDecisionError::Request(_) => None,
        }
    }
    pub(in crate::node_runtime) fn request_error(&self) -> Option<&E> {
        match &self.error {
            RemotePartEofDecisionError::Storage(_) => None,
            RemotePartEofDecisionError::Request(error) => Some(error),
        }
    }
}

impl ParkedRemoteAppendSuccessor {
    fn require_part_eof_subject(
        &self,
        admission: &crate::StorageClusterRouteAdmission,
        input: &crate::StreamPartFinalizeInput<'_>,
    ) -> Result<&crate::StreamUploadRecord, Error> {
        let ExpectedStreamAppendState::UploadPart { session, .. } = &self.state.expected else {
            return Err(Error::Window(
                "parked finalization requires UploadPart".into(),
            ));
        };
        if &session.session_id != input.session_id
            || !matches!(&session.target, crate::StreamUploadTarget::UploadPart {
                upload_id, part_number,
            } if upload_id == input.upload_id && *part_number == input.part_number)
        {
            return Err(Error::Window(
                "parked UploadPart finalization input subject".into(),
            ));
        }
        self.require_resume_admission(admission)?;
        Ok(session)
    }

    pub(in crate::node_runtime) fn bind_part_eof_reservation<'request, 'route>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
        scope: &'request mut StreamPartFinalizationScope<'_, '_>,
        input: &crate::StreamPartFinalizeInput<'_>,
    ) -> Result<ReservedRemotePartEof<'request, 'route>, PartEofReservationFailure> {
        let result = (|| {
            self.require_part_eof_subject(admission, input)?;
            let id = self.state.id;
            Ok(admission.complete_fanout_route(id.pg_id(), id.cluster_epoch())?)
        })()
        .and_then(move |route| scope.bind_remote(&route, input).map_err(Error::from));
        match result {
            Ok(binding) => Ok(ReservedRemotePartEof {
                parked: self,
                admission,
                binding,
                body: (input.total_size, input.payload_crc64),
            }),
            Err(error) => Err(PartEofReservationFailure {
                parked: Box::new(self),
                error,
            }),
        }
    }
}

impl PartEofReservationFailure {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }

    pub(in crate::node_runtime) fn retry<'request, 'route>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
        scope: &'request mut StreamPartFinalizationScope<'_, '_>,
        input: &crate::StreamPartFinalizeInput<'_>,
    ) -> Result<ReservedRemotePartEof<'request, 'route>, Self> {
        self.parked
            .bind_part_eof_reservation(admission, scope, input)
    }
}

impl<'request, 'route> ReservedRemotePartEof<'request, 'route> {
    pub(in crate::node_runtime) fn prepare_snapshot(
        self,
    ) -> Result<
        ReservedRemotePartSnapshot<'request, 'route>,
        ReservedRemotePartEofFailure<'request, 'route>,
    > {
        if let Err(error) = self.binding.require_valid() {
            return Err(ReservedRemotePartEofFailure {
                state: Retry::Reopen(Box::new(self), error.into()),
            });
        }
        let Self {
            parked,
            admission,
            binding,
            body,
        } = self;
        match parked.reopen_part_eof(admission) {
            Ok(eof) => ReservedSnapshot { eof, binding, body }.prepare(),
            Err(failure) => {
                let RemoteAppendResumeFailure { parked, error } = failure.failure;
                let owner = Self {
                    parked: *parked,
                    admission,
                    binding,
                    body,
                };
                Err(ReservedRemotePartEofFailure {
                    state: Retry::Reopen(Box::new(owner), error),
                })
            }
        }
    }
}

impl<'request, 'route> ReservedSnapshot<'request, 'route> {
    fn prepare(
        self,
    ) -> Result<
        ReservedRemotePartSnapshot<'request, 'route>,
        ReservedRemotePartEofFailure<'request, 'route>,
    > {
        if let Err(error) = self.binding.require_valid() {
            return Err(ReservedRemotePartEofFailure {
                state: Retry::Snapshot(Box::new(self), error.into()),
            });
        }
        let Self { eof, binding, body } = self;
        match eof.prepare_snapshot() {
            Ok(snapshot) => Ok(ReservedRemotePartSnapshot {
                snapshot,
                binding,
                body,
            }),
            Err(failure) => Err(ReservedRemotePartEofFailure {
                state: Retry::Snapshot(
                    Box::new(Self {
                        eof: *failure.eof,
                        binding,
                        body,
                    }),
                    failure.error,
                ),
            }),
        }
    }
}

impl<'request, 'route> ReservedRemotePartEofFailure<'request, 'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        match &self.state {
            Retry::Reopen(_, error) | Retry::Snapshot(_, error) => error,
        }
    }

    pub(in crate::node_runtime) fn retry(
        self,
    ) -> Result<ReservedRemotePartSnapshot<'request, 'route>, Self> {
        match self.state {
            Retry::Reopen(owner, _) => owner.prepare_snapshot(),
            Retry::Snapshot(owner, _) => owner.prepare(),
        }
    }
}

impl<'request, 'route> ReservedRemotePartSnapshot<'request, 'route> {
    /// Run the frontend decision against only the validated logical facts.
    /// The resulting value and checksum remain together through every retry.
    pub(in crate::node_runtime) fn decide<T, E>(
        self,
        action: impl FnOnce(
            &crate::StreamPartFinalizeSnapshot,
        ) -> Result<(Option<crate::ChecksumBytes>, T), E>,
    ) -> Result<
        RemotePartEofTerminalPreparation<'request, 'route, T>,
        Box<RemotePartEofDecisionFailure<'request, 'route, E>>,
    > {
        let decision = self
            .require_decision()
            .map_err(RemotePartEofDecisionError::Storage)
            .and_then(|logical| action(logical).map_err(RemotePartEofDecisionError::Request));
        let (checksum, value) = match decision {
            Ok(decision) => decision,
            Err(error) => {
                return Err(Box::new(RemotePartEofDecisionFailure {
                    snapshot: Box::new(self),
                    error,
                }))
            }
        };
        let PreparedRemotePartEof {
            snapshot,
            section,
            append_origin,
        } = self.snapshot;
        Ok(RemotePartEofTerminalPreparation {
            preparation: snapshot.bind_parked_terminal(self.binding, self.body, checksum),
            section,
            value,
            append_origin,
        })
    }

    fn require_decision(&self) -> Result<&crate::StreamPartFinalizeSnapshot, Error> {
        if self.snapshot.append_origin.1.is_none() && !self.snapshot.snapshot.has_empty_manifest() {
            return Err(Error::Window(
                "UploadPart EOF without an append requires an empty staged manifest".into(),
            ));
        }
        let logical = self.snapshot.snapshot.logical();
        if self.body != (logical.staged_size, logical.staged_payload_crc64) {
            return Err(Error::Window(
                "parked UploadPart EOF body summary mismatch".into(),
            ));
        }
        let PreparedRemotePartEof {
            snapshot, section, ..
        } = &self.snapshot;
        snapshot.require_parked_decision(
            &self.binding,
            self.body,
            section.client,
            &section.session,
        )?;
        Ok(logical)
    }
}

#[must_use]
pub(in crate::node_runtime) struct RemotePartEofTerminalPreparation<'request, 'route, T> {
    preparation: RemoteStreamPartPreparation<'request, 'route>,
    section: RemoteEofSection<'route>,
    value: T,
    append_origin: (ExpectedStreamAppendState, Option<u32>),
}

impl<'request, 'route, T> RemotePartEofTerminalPreparation<'request, 'route, T> {
    pub(in crate::node_runtime) fn prepare(
        self,
    ) -> Result<
        PreparedRemotePartEofTerminal<'request, 'route, T>,
        Box<RemotePartEofTerminalFailure<'request, 'route, T>>,
    > {
        let Self {
            preparation,
            section,
            value,
            append_origin,
        } = self;
        match preparation.prepare(section.client, &section.session) {
            Ok(terminal) => Ok(PreparedRemotePartEofTerminal {
                terminal,
                section,
                value,
                append_origin,
            }),
            Err(failure) => Err(Box::new(RemotePartEofTerminalFailure {
                failure,
                section,
                value,
                append_origin,
            })),
        }
    }
}

impl<'request, 'route, T> RemotePartEofTerminalFailure<'request, 'route, T> {
    fn park(self) -> (DeclinedPartParkResult, Error) {
        let Self {
            failure,
            section,
            append_origin,
            ..
        } = self;
        failure.park_failed_preparation(DeclinedPartSnapshotPark::new(section, append_origin))
    }

    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn retry(
        self,
    ) -> Result<PreparedRemotePartEofTerminal<'request, 'route, T>, Box<Self>> {
        RemotePartEofTerminalPreparation {
            preparation: self.failure.into_preparation(),
            section: self.section,
            value: self.value,
            append_origin: self.append_origin,
        }
        .prepare()
    }
}

impl<T> PreparedRemotePartEofTerminal<'_, '_, T> {
    pub(in crate::node_runtime) fn id(&self) -> MetadataCommandId {
        self.terminal.id()
    }
}
