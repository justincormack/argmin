// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! One already-buffered segment per admission. Only confirmed re-parking
//! returns a successful, admission-free value to a request body loop.

use super::{
    finish::{
        AppendSubject, OwnedRemoteAppendFinishError, OwnedRemoteAppendFinishFailure,
        StoppedAppendCommandProgress, StoppedAppendEvidence,
    },
    park::{
        ParkedRemoteAppendSuccessor, ParkedUploadPartBody, RemoteAppendParkFailure,
        RemoteAppendResumeFailure,
    },
    *,
};
use crate::node_runtime::pg_store::payload_staging::{
    AuthorizedRemoteUploadPartIngress, ClosedFirstSegmentRejection, EmptyUploadPartParkFailure,
    RemoteFirstStreamFileHandoffFailure, RemoteFirstStreamSegmentFailure,
    RemoteIntroductionRunError, RemoteStreamIntroductionWindow,
};
use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot;
use std::{num::NonZeroU64, time::Duration};

#[must_use = "retains the exact failed first-segment phase"]
pub(in crate::node_runtime) enum RemoteBufferedStreamStartFailure<'route, E> {
    BeforeAppend(Box<RemoteBufferedStreamBeforeAppendFailure<'route>>),
    Allocation(RemoteFirstStreamSegmentFailure<'route, E>),
    FileHandoff(RemoteFirstStreamFileHandoffFailure<'route>),
    Progress(BufferedRemoteAppendProgressFailure<'route>),
}

#[must_use = "cancellation or target rejection cannot restart first append"]
pub(in crate::node_runtime) struct RemoteBufferedStreamBeforeAppendFailure<'route> {
    state: BeforeAppendState<'route>,
}

enum BeforeAppendState<'route> {
    WrongTarget(Box<RemoteStreamIntroductionWindow<'route>>, Error),
    ReleaseUnconfirmed(Box<UnconfirmedFirstStreamCleanup>),
}

impl<'route> RemoteBufferedStreamBeforeAppendFailure<'route> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        match &self.state {
            BeforeAppendState::WrongTarget(_, error) => error,
            BeforeAppendState::ReleaseUnconfirmed(recovery) => recovery.error(),
        }
    }

    /// A crossed target has not used the held section; close it once.
    /// A cancellation whose release was already attempted may only hand off
    /// recovery identity. Never retry release or reopen from this failure.
    pub(in crate::node_runtime) fn into_cleanup(
        self,
    ) -> Result<Box<CanceledRemoteBufferedStream>, Box<UnconfirmedFirstStreamCleanup>> {
        let window = match self.state {
            BeforeAppendState::WrongTarget(window, _) => *window,
            BeforeAppendState::ReleaseUnconfirmed(recovery) => return Err(recovery),
        };
        match window.release_canceled_promotion() {
            Ok(()) => Ok(Box::new(CanceledRemoteBufferedStream::after_release(
                window,
            ))),
            Err(error) => Err(UnconfirmedFirstStreamCleanup::capture(window, error)),
        }
    }
}

#[must_use = "release was not confirmed; only the exact introduction is available for recovery"]
pub(in crate::node_runtime) struct UnconfirmedFirstStreamCleanup {
    introduction: MetadataCommandId,
    identity: (crate::BucketName, crate::ObjectKey, crate::SessionId),
    error: Error,
}

impl UnconfirmedFirstStreamCleanup {
    fn capture(window: RemoteStreamIntroductionWindow<'_>, error: Error) -> Box<Self> {
        let (bucket, key, session) = window.introduced_subject();
        Box::new(Self {
            introduction: window.id(),
            identity: (bucket.clone(), key.clone(), session.clone()),
            error,
        })
    }

    pub(in crate::node_runtime) fn introduction_id(&self) -> MetadataCommandId {
        self.introduction
    }

    pub(in crate::node_runtime) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let (bucket, key, session) = &self.identity;
        (bucket, key, session)
    }

    pub(in crate::node_runtime) fn error(&self) -> &Error {
        &self.error
    }
}

#[must_use = "a canceled promotion still owns the confirmed introduction"]
#[allow(clippy::large_enum_variant)] // Do not heap-allocate the successful parked handoff.
pub(in crate::node_runtime) enum RemoteBufferedStreamStartOutcome {
    Parked(ParkedRemoteAppendSuccessor),
    Canceled(Box<CanceledRemoteBufferedStream>),
}

#[must_use = "return or hand off this custody; dropping it is not cleanup"]
pub(in crate::node_runtime) struct CanceledRemoteBufferedStream {
    introduction: MetadataCommandId,
    bucket: crate::BucketName,
    key: crate::ObjectKey,
    session: crate::SessionId,
}

impl CanceledRemoteBufferedStream {
    // This constructor is reachable only after confirmed release of the
    // exact primary section. Detach identity, not the route or window.
    fn after_release(window: RemoteStreamIntroductionWindow<'_>) -> Self {
        let (bucket, key, session) = window.introduced_subject();
        Self {
            introduction: window.id(),
            bucket: bucket.clone(),
            key: key.clone(),
            session: session.clone(),
        }
    }

    pub(in crate::node_runtime) fn session_id(&self) -> &crate::SessionId {
        &self.session
    }

    pub(in crate::node_runtime) fn introduction_id(&self) -> MetadataCommandId {
        self.introduction
    }

    pub(in crate::node_runtime) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        (&self.bucket, &self.key, &self.session)
    }
}

impl RemoteBufferedStreamStartOutcome {
    pub(in crate::node_runtime) fn into_parked(
        self,
    ) -> Result<ParkedRemoteAppendSuccessor, Box<CanceledRemoteBufferedStream>> {
        match self {
            Self::Parked(parked) => Ok(parked),
            Self::Canceled(canceled) => Err(canceled),
        }
    }
}

type BufferedStreamStartResult<'route, E> =
    Result<RemoteBufferedStreamStartOutcome, Box<RemoteBufferedStreamStartFailure<'route, E>>>;

type NotifiedFirstBody<'route, E> = Result<
    (RemoteStreamIntroductionWindow<'route>, bool),
    Box<RemoteBufferedStreamStartFailure<'route, E>>,
>;

#[must_use = "retains custody at the first UploadPart body boundary"]
pub(in crate::node_runtime::pg_store) enum StartedRemoteUploadPart {
    Buffered(ParkedUploadPartBody),
    EmptyEof(park::ParkedEmptyUploadPart),
    Canceled(Box<CanceledRemoteUploadPart>),
}

/// After confirmed release, the request can only abort this exact UploadPart.
#[must_use = "a canceled UploadPart still owns its exact abort"]
pub(in crate::node_runtime::pg_store) struct CanceledRemoteUploadPart(park::ParkedEmptyUploadPart);

impl CanceledRemoteUploadPart {
    pub(in crate::node_runtime::pg_store) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        self.0.subject()
    }

    pub(in crate::node_runtime::pg_store) fn introduction_id(&self) -> MetadataCommandId {
        self.0.introduction_id()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn abort(
        self,
        admission: &crate::StorageClusterRouteAdmission,
    ) -> Result<park::ConfirmedRemotePartAbort, park::RemotePartAbortRequestFailure<'_>> {
        self.0.abort(admission)
    }
}

impl StartedRemoteUploadPart {
    pub(in crate::node_runtime::pg_store) fn into_buffered(
        self,
    ) -> Result<ParkedUploadPartBody, Box<Self>> {
        match self {
            Self::Buffered(parked) => Ok(parked),
            other => Err(Box::new(other)),
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_empty_eof(
        self,
    ) -> Result<park::ParkedEmptyUploadPart, Box<Self>> {
        match self {
            Self::EmptyEof(parked) => Ok(parked),
            other => Err(Box::new(other)),
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_canceled(
        self,
    ) -> Result<Box<CanceledRemoteUploadPart>, Box<Self>> {
        match self {
            Self::Canceled(canceled) => Ok(canceled),
            other => Err(Box::new(other)),
        }
    }
}

#[must_use = "retains the exact post-introduction failure; never retry creation"]
pub(in crate::node_runtime::pg_store) struct RemoteUploadPartFirstBodyFailure<'route, E>(
    FirstBodyFailure<'route, E>,
);

enum FirstBodyFailure<'route, E> {
    Buffered(Box<RemoteBufferedStreamStartFailure<'route, E>>),
    EmptyPark(EmptyUploadPartParkFailure<'route>),
}

#[must_use = "retains the original attempt without assuming allocation or release succeeded"]
pub(in crate::node_runtime::pg_store) struct StoppedFirstUploadPartAllocation {
    introduction: MetadataCommandId,
    subject: (crate::BucketName, crate::ObjectKey, crate::SessionId),
    request_sha256: Option<[u8; 32]>,
    ciphertext: Vec<u8>,
    error: Error,
}

impl StoppedFirstUploadPartAllocation {
    pub(in crate::node_runtime::pg_store) fn introduction_id(&self) -> MetadataCommandId {
        self.introduction
    }

    pub(in crate::node_runtime::pg_store) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let (bucket, key, session) = &self.subject;
        (bucket, key, session)
    }

    pub(in crate::node_runtime::pg_store) fn error(&self) -> &Error {
        &self.error
    }

    /// A digest identifies the encoded request, not dispatch or allocation.
    pub(in crate::node_runtime::pg_store) fn matches_attempt(
        &self,
        request_sha256: [u8; 32],
        ciphertext: &[u8],
    ) -> bool {
        self.request_sha256 == Some(request_sha256) && self.ciphertext == ciphertext
    }
}

#[must_use = "retains the allocated first segment and its ciphertext without write authority"]
pub(in crate::node_runtime::pg_store) struct StoppedStreamFileHandoff {
    anchor: MetadataCommandId,
    bucket: crate::BucketName,
    key: crate::ObjectKey,
    segment: crate::StreamUploadSegmentRecord,
    ciphertext: Vec<u8>,
    error: Error,
}

impl StoppedStreamFileHandoff {
    pub(super) fn new(
        anchor: MetadataCommandId,
        bucket: crate::BucketName,
        key: crate::ObjectKey,
        segment: crate::StreamUploadSegmentRecord,
        ciphertext: Vec<u8>,
        error: Error,
    ) -> Self {
        Self {
            anchor,
            bucket,
            key,
            segment,
            ciphertext,
            error,
        }
    }

    pub(in crate::node_runtime::pg_store) fn anchor_id(&self) -> MetadataCommandId {
        self.anchor
    }

    pub(in crate::node_runtime::pg_store) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        (&self.bucket, &self.key, &self.segment.session_id)
    }

    pub(in crate::node_runtime::pg_store) fn error(&self) -> &Error {
        &self.error
    }

    pub(in crate::node_runtime::pg_store) fn matches_allocation(
        &self,
        segment: &crate::StreamUploadSegmentRecord,
        ciphertext: &[u8],
    ) -> bool {
        self.segment == *segment && self.ciphertext == ciphertext
    }
}

/// Exhaustive request-facing result of consuming a failed first-body handoff.
/// `Append` contains the retry owner before bounded driving, and only a stopped
/// outcome afterward. Detached outcomes cannot reopen a section or infer success.
#[must_use]
pub(in crate::node_runtime::pg_store) enum RemoteUploadPartFirstBodyHandoff<
    'route,
    E,
    A = BufferedRemoteAppendRetry<'route>,
> {
    BeforeAllocation(Box<ClosedFirstSegmentRejection<E>>),
    UnconfirmedIntroductionRelease(Box<UnconfirmedFirstStreamCleanup>),
    Allocation(Box<StoppedFirstUploadPartAllocation>),
    FileHandoff(Box<StoppedStreamFileHandoff>),
    Append(A),
    UnconfirmedAppendRelease(Box<RemoteAppendParkFailure>),
    BufferedTargetRejected(Box<RemoteBufferedStreamBeforeAppendFailure<'route>>),
    EmptyTargetRejected(EmptyUploadPartParkFailure<'route>),
}

#[must_use = "a policy stop must retain the detached evidence or its exact scoped owner"]
pub(in crate::node_runtime::pg_store) enum RequestStoppedAppend<'route> {
    Recovery(Box<BufferedAppendRecovery>),
    Scoped(Box<StoppedBufferedRemoteAppend<'route>>),
}

impl<'route> RequestStoppedAppend<'route> {
    fn from_stopped(stopped: StoppedBufferedRemoteAppend<'route>) -> Self {
        match stopped.into_recovery() {
            Ok(evidence) => Self::Recovery(evidence),
            Err(owner) => Self::Scoped(owner),
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_recovery(
        self,
    ) -> Result<Box<BufferedAppendRecovery>, Box<StoppedBufferedRemoteAppend<'route>>> {
        match self {
            Self::Recovery(evidence) => Ok(evidence),
            Self::Scoped(owner) => Err(owner),
        }
    }
}

type FirstBodyDriveResult<'route, E> = Result<
    StartedRemoteUploadPart,
    RemoteUploadPartFirstBodyHandoff<'route, E, RequestStoppedAppend<'route>>,
>;

impl<'route, E> RemoteUploadPartFirstBodyHandoff<'route, E> {
    fn finish_for_request(
        self,
        advance: impl FnOnce(
            BufferedRemoteAppendRetry<'route>,
        ) -> Result<
            ParkedRemoteAppendSuccessor,
            BoundedBufferedAppendFailure<'route>,
        >,
    ) -> FirstBodyDriveResult<'route, E> {
        use RemoteUploadPartFirstBodyHandoff as Handoff;
        Err(match self {
            Handoff::BeforeAllocation(closed) => Handoff::BeforeAllocation(closed),
            Handoff::UnconfirmedIntroductionRelease(recovery) => {
                Handoff::UnconfirmedIntroductionRelease(recovery)
            }
            Handoff::Allocation(recovery) => Handoff::Allocation(recovery),
            Handoff::FileHandoff(recovery) => Handoff::FileHandoff(recovery),
            Handoff::UnconfirmedAppendRelease(recovery) => {
                Handoff::UnconfirmedAppendRelease(recovery)
            }
            Handoff::BufferedTargetRejected(rejected) => Handoff::BufferedTargetRejected(rejected),
            Handoff::EmptyTargetRejected(rejected) => Handoff::EmptyTargetRejected(rejected),
            Handoff::Append(retry) => match advance(retry) {
                Ok(parked) => {
                    return Ok(StartedRemoteUploadPart::Buffered(
                        ParkedUploadPartBody::from_buffered(parked),
                    ))
                }
                Err(BoundedBufferedAppendFailure::Park(failure)) => {
                    Handoff::UnconfirmedAppendRelease(failure)
                }
                Err(BoundedBufferedAppendFailure::Stopped(stopped)) => {
                    Handoff::Append(RequestStoppedAppend::from_stopped(*stopped))
                }
            },
        })
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_for_request_with_wait(
        self,
        wait: impl FnMut(Duration),
    ) -> FirstBodyDriveResult<'route, E> {
        self.finish_for_request(|retry| retry.finish_bounded_with_wait(wait))
    }
}

impl<'route, E> RemoteUploadPartFirstBodyFailure<'route, E> {
    /// Classify the exact failed phase. Only a known pre-allocation rejection
    /// attempts a close here. All later phases preserve their ownership and
    /// never dispatch another RPC during classification.
    pub(in crate::node_runtime::pg_store) fn into_request_handoff(
        self,
    ) -> RemoteUploadPartFirstBodyHandoff<'route, E> {
        use RemoteUploadPartFirstBodyHandoff as Handoff;
        match self.0 {
            FirstBodyFailure::EmptyPark(failure) => {
                match failure.into_unconfirmed_release_parts() {
                    Ok((introduction, identity, error)) => Handoff::UnconfirmedIntroductionRelease(
                        Box::new(UnconfirmedFirstStreamCleanup {
                            introduction,
                            identity,
                            error,
                        }),
                    ),
                    Err(rejected) => Handoff::EmptyTargetRejected(rejected),
                }
            }
            FirstBodyFailure::Buffered(failure) => match *failure {
                RemoteBufferedStreamStartFailure::BeforeAppend(rejected) => match rejected.state {
                    BeforeAppendState::ReleaseUnconfirmed(recovery) => {
                        Handoff::UnconfirmedIntroductionRelease(recovery)
                    }
                    BeforeAppendState::WrongTarget(..) => Handoff::BufferedTargetRejected(rejected),
                },
                RemoteBufferedStreamStartFailure::Allocation(allocation) => {
                    match allocation.close_before_allocation() {
                        Ok(closed) => Handoff::BeforeAllocation(Box::new(closed)),
                        Err(attempt) => {
                            let (introduction, subject, request_sha256, ciphertext, error) =
                                attempt.into_recovery_parts();
                            Handoff::Allocation(Box::new(StoppedFirstUploadPartAllocation {
                                introduction,
                                subject,
                                request_sha256,
                                ciphertext,
                                error,
                            }))
                        }
                    }
                }
                RemoteBufferedStreamStartFailure::FileHandoff(failure) => {
                    let (allocation, ciphertext) = failure.into_recovery_parts();
                    let (anchor, (bucket, key), segment, error) = allocation.into_recovery_parts();
                    Handoff::FileHandoff(Box::new(StoppedStreamFileHandoff::new(
                        anchor, bucket, key, segment, ciphertext, error,
                    )))
                }
                RemoteBufferedStreamStartFailure::Progress(progress) => match progress {
                    BufferedRemoteAppendProgressFailure::Retry(retry) => Handoff::Append(retry),
                    BufferedRemoteAppendProgressFailure::Park(failure) => {
                        Handoff::UnconfirmedAppendRelease(failure)
                    }
                },
            },
        }
    }
}

type RemoteUploadPartFirstBodyResult<'run, 'admission, F, T, D, B> =
    Result<Result<(B, T), D>, RemoteIntroductionRunError<'run, 'admission, 'run, F, T>>;
type RawFirstBodyResult<'route, E> =
    Result<StartedRemoteUploadPart, RemoteUploadPartFirstBodyFailure<'route, E>>;

impl<'admission> AuthorizedRemoteUploadPartIngress<'_, 'admission, '_> {
    /// Drive the initial buffered segment or empty EOF without returning a
    /// retryable append to the body loop. Creation failures remain separate.
    pub(in crate::node_runtime::pg_store) fn run_first_body_bounded<'run, F, T, D, E>(
        &'run mut self,
        first_segment_size: Option<NonZeroU64>,
        decide: F,
        on_created: &mut impl FnMut(&crate::SessionId) -> bool,
        prepare: &mut impl FnMut(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> RemoteUploadPartFirstBodyResult<'run, 'admission, F, T, D, FirstBodyDriveResult<'run, E>>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, D>,
    {
        Ok(self
            .run_first_body(first_segment_size, decide, on_created, prepare)?
            .map(|(started, decision)| {
                let started = started.or_else(|failure| {
                    failure
                        .into_request_handoff()
                        .finish_for_request(BufferedRemoteAppendRetry::finish_bounded)
                });
                (started, decision)
            }))
    }

    /// Accept one already-buffered nonempty segment, or explicit empty EOF.
    /// Borrow the body callbacks so an introduction failure cannot discard
    /// their input. Neither runs before confirmation or may reenter storage.
    pub(in crate::node_runtime::pg_store) fn run_first_body<'run, F, T, D, E>(
        &'run mut self,
        first_segment_size: Option<NonZeroU64>,
        decide: F,
        on_created: &mut impl FnMut(&crate::SessionId) -> bool,
        prepare: &mut impl FnMut(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> RemoteUploadPartFirstBodyResult<'run, 'admission, F, T, D, RawFirstBodyResult<'run, E>>
    where
        F: FnOnce(StreamIntroductionRequestSnapshot<'_>) -> Result<T, D>,
    {
        Ok(self.run(decide)?.map(|(window, decision)| {
            let started = window
                .notify_first_body(
                    RemoteStreamIntroductionWindow::upload_part_promotion_session,
                    "first body requires an UploadPart introduction",
                    on_created,
                )
                .map_err(|failure| {
                    RemoteUploadPartFirstBodyFailure(FirstBodyFailure::Buffered(failure))
                })
                .and_then(|(window, proceed)| match (proceed, first_segment_size) {
                    (true, Some(size)) => window
                        .write_first_buffered_segment(size.get(), prepare)
                        .map(|parked| {
                            StartedRemoteUploadPart::Buffered(ParkedUploadPartBody::from_buffered(
                                parked,
                            ))
                        })
                        .map_err(|failure| {
                            RemoteUploadPartFirstBodyFailure(FirstBodyFailure::Buffered(failure))
                        }),
                    _ => window
                        .park_empty_upload_part()
                        .map(|parked| {
                            if proceed {
                                StartedRemoteUploadPart::EmptyEof(parked)
                            } else {
                                StartedRemoteUploadPart::Canceled(Box::new(
                                    CanceledRemoteUploadPart(parked),
                                ))
                            }
                        })
                        .map_err(|failure| {
                            RemoteUploadPartFirstBodyFailure(FirstBodyFailure::EmptyPark(failure))
                        }),
                });
            (started, decision)
        }))
    }
}

impl<'route, E> RemoteBufferedStreamStartFailure<'route, E> {
    pub(in crate::node_runtime) fn into_before_append(
        self: Box<Self>,
    ) -> Result<Box<RemoteBufferedStreamBeforeAppendFailure<'route>>, Box<Self>> {
        match *self {
            Self::BeforeAppend(failure) => Ok(failure),
            _ => Err(self),
        }
    }

    pub(in crate::node_runtime) fn into_retry(
        self: Box<Self>,
    ) -> Result<BufferedRemoteAppendRetry<'route>, Box<Self>> {
        match *self {
            Self::Progress(BufferedRemoteAppendProgressFailure::Retry(retry)) => Ok(retry),
            _ => Err(self),
        }
    }
}

impl<'route> RemoteStreamIntroductionWindow<'route> {
    /// Candidate promoted PUT entry after confirmed introduction. The caller
    /// already owns all bytes. Notify the caller before encryption or shard
    /// work. A callback decision is not proof that cleanup was armed: on
    /// cancellation return the confirmed introduction, without append access.
    pub(in crate::node_runtime) fn promote_buffered_put<E>(
        self,
        logical_size: u64,
        on_created: impl FnOnce(&crate::SessionId) -> bool,
        prepare: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> BufferedStreamStartResult<'route, E> {
        self.start_buffered_stream(
            Self::put_promotion_session,
            "buffered PUT promotion requires a streamed PUT introduction",
            logical_size,
            on_created,
            prepare,
        )
    }

    /// Begin a retained UploadPart from its confirmed introduction and an
    /// already-buffered first segment. The exact session is reported before
    /// any encryption, allocation, or shard effect.
    pub(in crate::node_runtime) fn start_buffered_upload_part<E>(
        self,
        logical_size: u64,
        on_created: impl FnOnce(&crate::SessionId) -> bool,
        prepare: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> BufferedStreamStartResult<'route, E> {
        self.start_buffered_stream(
            Self::upload_part_promotion_session,
            "buffered UploadPart requires an UploadPart introduction",
            logical_size,
            on_created,
            prepare,
        )
    }

    fn start_buffered_stream<E>(
        self,
        select_session: fn(&Self) -> Option<&crate::SessionId>,
        wrong_target: &'static str,
        logical_size: u64,
        on_created: impl FnOnce(&crate::SessionId) -> bool,
        prepare: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> BufferedStreamStartResult<'route, E> {
        let (window, proceed) = self.notify_first_body(select_session, wrong_target, on_created)?;
        if !proceed {
            return window
                .close_canceled_promotion()
                .map(RemoteBufferedStreamStartOutcome::Canceled);
        }
        window
            .write_first_buffered_segment(logical_size, prepare)
            .map(RemoteBufferedStreamStartOutcome::Parked)
    }

    fn write_first_buffered_segment<E>(
        self,
        logical_size: u64,
        prepare: impl FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> Result<ParkedRemoteAppendSuccessor, Box<RemoteBufferedStreamStartFailure<'route, E>>> {
        use RemoteBufferedStreamStartFailure as Failure;
        let allocated = self
            .prepare_and_allocate_first_segment(logical_size, prepare)
            .map_err(|failure| Box::new(Failure::Allocation(failure)))?;
        let dispatch = allocated
            .into_file_dispatch()
            .map_err(|failure| Box::new(Failure::FileHandoff(failure)))?;
        stage(dispatch).map_err(|failure| Box::new(Failure::Progress(failure)))
    }

    fn close_canceled_promotion<E>(
        self,
    ) -> Result<Box<CanceledRemoteBufferedStream>, Box<RemoteBufferedStreamStartFailure<'route, E>>>
    {
        if let Err(error) = self.release_canceled_promotion() {
            return Err(Box::new(RemoteBufferedStreamStartFailure::BeforeAppend(
                Box::new(RemoteBufferedStreamBeforeAppendFailure {
                    state: BeforeAppendState::ReleaseUnconfirmed(
                        UnconfirmedFirstStreamCleanup::capture(self, error),
                    ),
                }),
            )));
        }
        Ok(Box::new(CanceledRemoteBufferedStream::after_release(self)))
    }

    fn notify_first_body<E>(
        self,
        select_session: fn(&Self) -> Option<&crate::SessionId>,
        wrong_target: &'static str,
        on_created: impl FnOnce(&crate::SessionId) -> bool,
    ) -> NotifiedFirstBody<'route, E> {
        use RemoteBufferedStreamStartFailure as Failure;
        let Some(session) = select_session(&self) else {
            return Err(Box::new(Failure::BeforeAppend(Box::new(
                RemoteBufferedStreamBeforeAppendFailure {
                    state: BeforeAppendState::WrongTarget(
                        Box::new(self),
                        Error::Window(wrong_target.into()),
                    ),
                },
            ))));
        };
        let proceed = on_created(session);
        Ok((self, proceed))
    }
}

#[must_use]
pub(in crate::node_runtime) enum BufferedRemoteAppendFailure<'route, F, E> {
    Reopen(Box<BufferedRemoteAppendReopen<F>>),
    Allocation(Box<RemoteSuccessorAllocationFailure<'route, E>>),
    FileHandoff(Box<RemoteSuccessorFileHandoffFailure<'route>>),
    Progress(BufferedRemoteAppendProgressFailure<'route>),
}

#[must_use = "preserves the exact failed successor phase without exposing append retries"]
pub(in crate::node_runtime::pg_store) enum BoundedSuccessorAppendFailure<'route, F, E> {
    Reopen(Box<BufferedRemoteAppendReopen<F>>),
    Allocation(Box<StoppedSuccessorAllocation<E>>),
    FileHandoff(Box<StoppedStreamFileHandoff>),
    Stopped(RequestStoppedAppend<'route>),
    Park(Box<RemoteAppendParkFailure>),
}

impl<'route, F, E> BoundedSuccessorAppendFailure<'route, F, E> {
    pub(in crate::node_runtime::pg_store) fn into_allocation_failure(
        self,
    ) -> Result<Box<StoppedSuccessorAllocation<E>>, Self> {
        match self {
            Self::Allocation(failure) => Ok(failure),
            other => Err(other),
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_file_handoff_failure(
        self,
    ) -> Result<Box<StoppedStreamFileHandoff>, Self> {
        match self {
            Self::FileHandoff(failure) => Ok(failure),
            other => Err(other),
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_reopen(
        self,
    ) -> Result<Box<BufferedRemoteAppendReopen<F>>, Self> {
        match self {
            Self::Reopen(reopen) => Ok(reopen),
            other => Err(other),
        }
    }

    pub(in crate::node_runtime::pg_store) fn into_stop(
        self,
    ) -> Result<RequestStoppedAppend<'route>, Self> {
        match self {
            Self::Stopped(stopped) => Ok(stopped),
            other => Err(other),
        }
    }
}

type BoundedSuccessorResult<'route, F, E> =
    Result<ParkedRemoteAppendSuccessor, BoundedSuccessorAppendFailure<'route, F, E>>;

impl<F, E: std::fmt::Debug> std::fmt::Debug for BufferedRemoteAppendFailure<'_, F, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reopen(failure) => f.debug_tuple("Reopen").field(failure.error()).finish(),
            Self::Allocation(failure) => {
                f.debug_tuple("Allocation").field(failure.error()).finish()
            }
            Self::FileHandoff(failure) => {
                f.debug_tuple("FileHandoff").field(failure.error()).finish()
            }
            Self::Progress(BufferedRemoteAppendProgressFailure::Retry(failure)) => {
                f.debug_tuple("Progress").field(&failure.error()).finish()
            }
            Self::Progress(BufferedRemoteAppendProgressFailure::Park(failure)) => {
                f.debug_tuple("Park").field(failure.error()).finish()
            }
        }
    }
}

#[must_use = "reopen failed before consuming the buffered segment"]
pub(in crate::node_runtime) struct BufferedRemoteAppendReopen<F> {
    failure: RemoteAppendResumeFailure,
    logical_size: u64,
    prepare: F,
}

impl<F> BufferedRemoteAppendReopen<F> {
    pub(in crate::node_runtime) fn error(&self) -> &Error {
        self.failure.error()
    }

    /// Reopen only by an explicit request-loop decision, with the original
    /// callback and buffer. A subsequent exact append has its own finite policy.
    pub(in crate::node_runtime::pg_store) fn retry_bounded<'route, E>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
    ) -> BoundedSuccessorResult<'route, F, E>
    where
        F: FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    {
        self.failure.into_parked().append_buffered_bounded(
            admission,
            self.logical_size,
            self.prepare,
        )
    }

    /// Re-admit the same parked successor with the original, uncalled
    /// callback. No segment was allocated on the previous attempt.
    pub(in crate::node_runtime) fn retry<'route, E>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
    ) -> Result<ParkedRemoteAppendSuccessor, BufferedRemoteAppendFailure<'route, F, E>>
    where
        F: FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    {
        self.failure
            .into_parked()
            .append_buffered(admission, self.logical_size, self.prepare)
    }
}

#[must_use]
pub(in crate::node_runtime) enum BufferedRemoteAppendProgressFailure<'route> {
    Retry(BufferedRemoteAppendRetry<'route>),
    Park(Box<RemoteAppendParkFailure>),
}

#[must_use = "resumes this buffered append without restaging confirmed work"]
pub(in crate::node_runtime) struct BufferedRemoteAppendRetry<'route> {
    phase: BufferedRemoteAppendRetryPhase<'route>,
    bounds: (Instant, u64),
}

enum BufferedRemoteAppendRetryPhase<'route> {
    Stage(StagingFileHandoffFailure<RemoteBoundStreamFileDispatch<'route>>),
    Finish(OwnedRemoteAppendFinishFailure<'route>),
}

#[derive(Debug)]
pub(in crate::node_runtime) enum BufferedRemoteAppendRetryError<'a> {
    Stage(&'a Error),
    Finish(&'a OwnedRemoteAppendFinishError),
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::node_runtime) enum BufferedAppendRetryStop {
    NonTransient,
    Exhausted,
    Cutoff,
}

#[must_use = "a stopped append still owns its exact phase"]
pub(in crate::node_runtime) struct StoppedBufferedRemoteAppend<'route> {
    owner: BufferedRemoteAppendRetry<'route>,
    stop: BufferedAppendRetryStop,
}

impl StoppedBufferedRemoteAppend<'_> {
    pub(in crate::node_runtime) fn error(&self) -> BufferedRemoteAppendRetryError<'_> {
        self.owner.error()
    }

    pub(in crate::node_runtime) fn stop(&self) -> &BufferedAppendRetryStop {
        &self.stop
    }

    /// Drop the route-bound phase only after capturing its recovery evidence.
    /// Inability to materialize an exact command identity leaves the owner intact.
    pub(in crate::node_runtime) fn into_recovery(
        self,
    ) -> Result<Box<BufferedAppendRecovery>, Box<Self>> {
        let Self {
            owner: BufferedRemoteAppendRetry { phase, bounds },
            stop,
        } = self;
        let (subject, evidence, error) = match phase {
            BufferedRemoteAppendRetryPhase::Stage(failure) => {
                let (dispatch, error) = failure.into_parts();
                let (anchor, (bucket, key), segment, ciphertext) = dispatch.into_staging_recovery();
                (
                    (bucket, key, segment.session_id.clone()),
                    StoppedAppendEvidence::Staging {
                        anchor,
                        segment,
                        ciphertext,
                    },
                    BufferedAppendRecoveryError::Stage(error),
                )
            }
            BufferedRemoteAppendRetryPhase::Finish(failure) => {
                let (subject, evidence) = match failure.recovery_evidence() {
                    Ok(evidence) => evidence,
                    Err(_) => {
                        return Err(Box::new(Self {
                            owner: BufferedRemoteAppendRetry {
                                phase: BufferedRemoteAppendRetryPhase::Finish(failure),
                                bounds,
                            },
                            stop,
                        }))
                    }
                };
                (
                    subject,
                    evidence,
                    BufferedAppendRecoveryError::Finish(failure.into_error()),
                )
            }
        };
        Ok(Box::new(BufferedAppendRecovery {
            subject,
            evidence,
            error,
            stop,
        }))
    }
}

enum BufferedAppendRecoveryError {
    Stage(Error),
    Finish(Box<OwnedRemoteAppendFinishError>),
}

#[must_use = "diagnostic evidence only; not a new append, cleanup, or body owner"]
pub(in crate::node_runtime) struct BufferedAppendRecovery {
    subject: AppendSubject,
    evidence: StoppedAppendEvidence,
    error: BufferedAppendRecoveryError,
    stop: BufferedAppendRetryStop,
}

impl BufferedAppendRecovery {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_unconfirmed_installation_id(
        &self,
    ) -> Option<MetadataCommandId> {
        match &self.evidence {
            StoppedAppendEvidence::Command {
                id,
                progress:
                    StoppedAppendCommandProgress::Installation(
                        StreamAppendInstallationObservation::Unconfirmed,
                    ),
                ..
            } => Some(*id),
            _ => None,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_exhausted_staging(
        &self,
    ) -> Option<(MetadataCommandId, &crate::StreamUploadSegmentRecord, &[u8])> {
        match &self.evidence {
            StoppedAppendEvidence::Staging {
                anchor,
                segment,
                ciphertext,
            } if self.stop == BufferedAppendRetryStop::Exhausted => {
                Some((*anchor, segment, ciphertext))
            }
            _ => None,
        }
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_publication_marker_unconfirmed(&self) -> bool {
        matches!(
            self.command_progress(),
            Some(StoppedAppendCommandProgress::Publication {
                marker: PublicationObservation::Unconfirmed,
                applications,
            }) if applications.values().all(|phase| *phase == ApplicationObservation::NoAttemptObserved)
        )
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_witness_apply_unconfirmed(
        &self,
        witness: NodeId,
    ) -> bool {
        self.stop() == &BufferedAppendRetryStop::Exhausted
            && matches!(self.command_progress(), Some(StoppedAppendCommandProgress::Publication {
                marker: PublicationObservation::MarkerConfirmed, applications,
            }) if applications.get(&witness) == Some(&ApplicationObservation::Unconfirmed)
                && applications.iter().all(|(node, phase)| *node == witness || *phase == ApplicationObservation::NoAttemptObserved))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_primary_apply_unconfirmed(
        &self,
        witness: NodeId,
        primary: NodeId,
    ) -> bool {
        matches!(self.command_progress(), Some(StoppedAppendCommandProgress::Publication {
            marker: PublicationObservation::MarkerConfirmed, applications,
        }) if applications.get(&witness) == Some(&ApplicationObservation::Applied)
            && applications.get(&primary) == Some(&ApplicationObservation::Unconfirmed)
            && applications.iter().all(|(node, phase)| *node == witness || *node == primary
                || *phase == ApplicationObservation::NoAttemptObserved))
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::node_runtime) fn fixture_installation_unconfirmed(&self) -> bool {
        matches!(
            self.command_progress(),
            Some(StoppedAppendCommandProgress::Installation(
                StreamAppendInstallationObservation::Unconfirmed
            ))
        )
    }

    pub(in crate::node_runtime) fn subject(
        &self,
    ) -> (&crate::BucketName, &crate::ObjectKey, &crate::SessionId) {
        let (bucket, key, session) = &self.subject;
        (bucket, key, session)
    }

    pub(in crate::node_runtime) fn stop(&self) -> &BufferedAppendRetryStop {
        &self.stop
    }

    pub(in crate::node_runtime) fn error(&self) -> BufferedRemoteAppendRetryError<'_> {
        match &self.error {
            BufferedAppendRecoveryError::Stage(error) => {
                BufferedRemoteAppendRetryError::Stage(error)
            }
            BufferedAppendRecoveryError::Finish(error) => {
                BufferedRemoteAppendRetryError::Finish(error)
            }
        }
    }

    pub(in crate::node_runtime) fn matches_command(
        &self,
        id: MetadataCommandId,
        sha256: [u8; 32],
    ) -> bool {
        matches!(&self.evidence, StoppedAppendEvidence::Command { id: held, sha256: digest, .. } if id == *held && sha256 == *digest)
    }

    pub(in crate::node_runtime) fn command_progress(
        &self,
    ) -> Option<&StoppedAppendCommandProgress> {
        match &self.evidence {
            StoppedAppendEvidence::Command { progress, .. } => Some(progress),
            _ => None,
        }
    }

    pub(in crate::node_runtime) fn retirement(&self) -> Option<TerminalSlotRetirementObservation> {
        match self.command_progress() {
            Some(StoppedAppendCommandProgress::Retirement(value)) => Some(*value),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_installation_observation(
        &self,
    ) -> Option<StreamAppendInstallationObservation> {
        match self.command_progress() {
            Some(StoppedAppendCommandProgress::Installation(observation)) => Some(*observation),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_publication_observations(
        &self,
    ) -> Option<(
        PublicationObservation,
        &std::collections::BTreeMap<NodeId, ApplicationObservation>,
    )> {
        match self.command_progress() {
            Some(StoppedAppendCommandProgress::Publication {
                marker,
                applications,
            }) => Some((*marker, applications)),
            _ => None,
        }
    }

    pub(in crate::node_runtime) fn matches_staging(
        &self,
        id: MetadataCommandId,
        segment: &crate::StreamUploadSegmentRecord,
        ciphertext: &[u8],
    ) -> bool {
        matches!(&self.evidence, StoppedAppendEvidence::Staging { anchor, segment: held, ciphertext: bytes }
            if id == *anchor && segment == held && ciphertext == bytes)
    }

    pub(in crate::node_runtime) fn matches_acknowledged(
        &self,
        id: MetadataCommandId,
        segment: &crate::StreamUploadSegmentRecord,
    ) -> bool {
        matches!(&self.evidence, StoppedAppendEvidence::Acknowledged { anchor, segment: held }
            if id == *anchor && segment == held)
    }
}

#[must_use = "the exact stopped append or unconfirmed release must be retained"]
pub(in crate::node_runtime) enum BoundedBufferedAppendFailure<'route> {
    Stopped(Box<StoppedBufferedRemoteAppend<'route>>),
    Park(Box<RemoteAppendParkFailure>),
}

impl<'route> BoundedBufferedAppendFailure<'route> {
    pub(in crate::node_runtime) fn into_stopped(
        self,
    ) -> Result<Box<StoppedBufferedRemoteAppend<'route>>, Box<RemoteAppendParkFailure>> {
        match self {
            Self::Stopped(stopped) => Ok(stopped),
            Self::Park(failure) => Err(failure),
        }
    }
}

impl<'route, F, E> BufferedRemoteAppendFailure<'route, F, E> {
    pub(in crate::node_runtime) fn into_reopen(
        self,
    ) -> Result<Box<BufferedRemoteAppendReopen<F>>, Self> {
        match self {
            Self::Reopen(reopen) => Ok(reopen),
            failure => Err(failure),
        }
    }

    pub(in crate::node_runtime) fn into_retry(
        self,
    ) -> Result<BufferedRemoteAppendRetry<'route>, Self> {
        match self {
            Self::Progress(BufferedRemoteAppendProgressFailure::Retry(retry)) => Ok(retry),
            failure => Err(failure),
        }
    }
}

impl<'route> BufferedRemoteAppendProgressFailure<'route> {
    pub(in crate::node_runtime) fn into_unconfirmed_park(
        self,
    ) -> Result<Box<RemoteAppendParkFailure>, Self> {
        match self {
            Self::Park(failure) => Ok(failure),
            failure => Err(failure),
        }
    }

    pub(in crate::node_runtime) fn into_retry(
        self,
    ) -> Result<BufferedRemoteAppendRetry<'route>, Self> {
        match self {
            Self::Retry(retry) => Ok(retry),
            failure => Err(failure),
        }
    }
}

type Progress<'route> =
    Result<ParkedRemoteAppendSuccessor, BufferedRemoteAppendProgressFailure<'route>>;

impl ParkedRemoteAppendSuccessor {
    /// Drive one later buffered segment. Reopen, allocation and file binding
    /// are not retried automatically; the policy resumes only owned progress.
    pub(in crate::node_runtime::pg_store) fn append_buffered_bounded<'route, F, E>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
        logical_size: u64,
        prepare: F,
    ) -> BoundedSuccessorResult<'route, F, E>
    where
        F: FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    {
        use BoundedSuccessorAppendFailure as Bounded;
        match self.append_buffered(admission, logical_size, prepare) {
            Ok(parked) => Ok(parked),
            Err(BufferedRemoteAppendFailure::Reopen(reopen)) => Err(Bounded::Reopen(reopen)),
            Err(BufferedRemoteAppendFailure::Allocation(failure)) => {
                Err(Bounded::Allocation(Box::new(failure.into_recovery())))
            }
            Err(BufferedRemoteAppendFailure::FileHandoff(failure)) => {
                Err(Bounded::FileHandoff(Box::new(failure.into_recovery())))
            }
            Err(BufferedRemoteAppendFailure::Progress(
                BufferedRemoteAppendProgressFailure::Park(failure),
            )) => Err(Bounded::Park(failure)),
            Err(BufferedRemoteAppendFailure::Progress(
                BufferedRemoteAppendProgressFailure::Retry(retry),
            )) => retry.finish_bounded().map_err(|failure| match failure {
                BoundedBufferedAppendFailure::Stopped(owner) => {
                    Bounded::Stopped(RequestStoppedAppend::from_stopped(*owner))
                }
                BoundedBufferedAppendFailure::Park(failure) => Bounded::Park(failure),
            }),
        }
    }

    /// The caller already owns all bytes for this segment. No callback in this
    /// operation may wait for body data or reenter storage.
    pub(in crate::node_runtime) fn append_buffered<'route, F, E>(
        self,
        admission: &'route crate::StorageClusterRouteAdmission,
        logical_size: u64,
        prepare: F,
    ) -> Result<ParkedRemoteAppendSuccessor, BufferedRemoteAppendFailure<'route, F, E>>
    where
        F: FnOnce(crate::StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    {
        let successor = match self.resume(admission) {
            Ok(successor) => successor,
            Err(failure) => {
                return Err(BufferedRemoteAppendFailure::Reopen(Box::new(
                    BufferedRemoteAppendReopen {
                        failure,
                        logical_size,
                        prepare,
                    },
                )))
            }
        };
        let allocated = successor
            .prepare_and_allocate(logical_size, prepare)
            .map_err(|failure| BufferedRemoteAppendFailure::Allocation(Box::new(failure)))?;
        let dispatch = allocated
            .into_file_dispatch()
            .map_err(BufferedRemoteAppendFailure::FileHandoff)?;
        stage(dispatch).map_err(BufferedRemoteAppendFailure::Progress)
    }
}

impl<'route> BufferedRemoteAppendRetry<'route> {
    pub(in crate::node_runtime) fn error(&self) -> BufferedRemoteAppendRetryError<'_> {
        match &self.phase {
            BufferedRemoteAppendRetryPhase::Stage(failure) => {
                BufferedRemoteAppendRetryError::Stage(failure.error())
            }
            BufferedRemoteAppendRetryPhase::Finish(failure) => {
                BufferedRemoteAppendRetryError::Finish(failure.error())
            }
        }
    }

    /// Resume only typed transport or contention failures, with one budget
    /// across all phases. No attempt renews the original file/append cutoff.
    pub(in crate::node_runtime) fn finish_bounded(
        self,
    ) -> Result<ParkedRemoteAppendSuccessor, BoundedBufferedAppendFailure<'route>> {
        self.finish_bounded_with_wait(std::thread::sleep)
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_finish_bounded_with_wait(
        self,
        wait: impl FnMut(Duration),
    ) -> Result<ParkedRemoteAppendSuccessor, BoundedBufferedAppendFailure<'route>> {
        self.finish_bounded_with_wait(wait)
    }

    fn finish_bounded_with_wait(
        mut self,
        mut wait: impl FnMut(Duration),
    ) -> Result<ParkedRemoteAppendSuccessor, BoundedBufferedAppendFailure<'route>> {
        let mut delays = [Duration::from_millis(2), Duration::from_millis(4)].into_iter();
        let stop = |owner, stop| {
            Err(BoundedBufferedAppendFailure::Stopped(Box::new(
                StoppedBufferedRemoteAppend { owner, stop },
            )))
        };
        loop {
            let cause = match self.error() {
                BufferedRemoteAppendRetryError::Stage(Error::Store(error)) => Some(error),
                BufferedRemoteAppendRetryError::Stage(_) => None,
                BufferedRemoteAppendRetryError::Finish(error) => error.retry_cause(),
            };
            if !cause.is_some_and(StoreError::permits_exact_metadata_command_retry) {
                return stop(self, BufferedAppendRetryStop::NonTransient);
            }
            let Some(delay) = delays.next() else {
                return stop(self, BufferedAppendRetryStop::Exhausted);
            };
            if !self.has_budget_for(delay) {
                return stop(self, BufferedAppendRetryStop::Cutoff);
            }
            wait(delay);
            if !self.has_budget_for(Duration::ZERO) {
                return stop(self, BufferedAppendRetryStop::Cutoff);
            }
            self = match self.resume() {
                Ok(parked) => return Ok(parked),
                Err(BufferedRemoteAppendProgressFailure::Park(failure)) => {
                    return Err(BoundedBufferedAppendFailure::Park(failure));
                }
                Err(BufferedRemoteAppendProgressFailure::Retry(retry)) => retry,
            };
        }
    }

    fn has_budget_for(&self, delay: Duration) -> bool {
        self.bounds.0.saturating_duration_since(Instant::now()) > delay
            && self
                .bounds
                .1
                .saturating_sub(crate::clock::current_time_millis())
                > delay.as_millis() as u64
    }

    /// Explicitly resume the original stage or finish owner, not the body
    /// callback, allocator or admission. This is not a retry policy.
    pub(in crate::node_runtime) fn resume(self) -> Progress<'route> {
        match self.phase {
            BufferedRemoteAppendRetryPhase::Stage(failure) => stage(failure.into_writer()),
            BufferedRemoteAppendRetryPhase::Finish(failure) => {
                park_finished(failure.resume(), self.bounds)
            }
        }
    }
}

fn stage(dispatch: RemoteBoundStreamFileDispatch<'_>) -> Progress<'_> {
    let bounds = dispatch.retry_bounds();
    let acknowledged = dispatch.stage().map_err(|failure| {
        BufferedRemoteAppendProgressFailure::Retry(BufferedRemoteAppendRetry {
            phase: BufferedRemoteAppendRetryPhase::Stage(failure),
            bounds,
        })
    })?;
    park_finished(acknowledged.finish_owned_remote_append(), bounds)
}

fn park_finished<'route>(
    result: Result<OwnedRemoteAppendSuccessor<'route>, OwnedRemoteAppendFinishFailure<'route>>,
    bounds: (Instant, u64),
) -> Progress<'route> {
    let successor = result.map_err(|failure| {
        BufferedRemoteAppendProgressFailure::Retry(BufferedRemoteAppendRetry {
            phase: BufferedRemoteAppendRetryPhase::Finish(failure),
            bounds,
        })
    })?;
    successor
        .park()
        .map_err(BufferedRemoteAppendProgressFailure::Park)
}
