// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Assertions for the isolated retained UploadPart socket canary.
//! A failed phase stops the test. This adapter does not translate a stopped
//! candidate into a retry, a clean rejection, or legacy abort permission.

pub(in crate::node_runtime) use super::buffered::BufferedAppendRecovery;
use super::buffered::StartedRemoteUploadPart;
pub(in crate::node_runtime) use super::park::RemotePartEofStopped;
use super::park::{ParkedUploadPartEof, RemotePartEofRequestError};
use super::{buffered::RemoteUploadPartFirstBodyHandoff as Handoff, park::ParkedUploadPartBody};
use crate::node_runtime::pg_store::payload_staging::{
    RemoteIntroductionRequestFailure, RemoteIntroductionRunError,
};
use crate::node_runtime::pg_store::{StagingWindowConfirmationError, StoppedRemoteIntroduction};
use crate::node_runtime::server::retained_upload_part_fixture::{
    TestRetainedUploadPartCohort, TestRetainedUploadPartCohortError,
};
use crate::{
    AuthorizedMultipartUploadPart, FinalizeStreamPartOutcome, PreparedStreamPartCommit, SessionId,
    StorageClusterRouteAdmission, StreamPartFinalizeSnapshot, StreamSegmentEncryptionContext,
};
use std::{fmt::Debug, num::NonZeroU64};

/// Confirmed, parked custody for the test fixture only. It contains no open
/// primary section and cannot be reconstructed from the session ID.
#[must_use]
pub struct TestRetainedUploadPartBody(ParkedUploadPartBody);

enum FixtureFirstBodyStop {
    Introduction(Box<StoppedRemoteIntroduction>),
    Append(Box<BufferedAppendRecovery>),
}

impl TestRetainedUploadPartCohort {
    /// Assert that the exact fixture's authorized request published its
    /// introduction and first nonempty segment, then released the section.
    /// An uncertain installation is retained by the fixture only for final
    /// inspection. Unexpected protocol failures fail the test; no outcome
    /// authorizes a legacy retry or abort.
    pub fn assert_buffered_part_started<E: Debug>(
        &self,
        admission: &StorageClusterRouteAdmission,
        authorized: AuthorizedMultipartUploadPart,
        session: &SessionId,
        size: NonZeroU64,
        prepare: impl FnMut(StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> Result<TestRetainedUploadPartBody, TestRetainedUploadPartCohortError> {
        self.assert_part_started(
            admission,
            authorized,
            session,
            Some(size),
            prepare,
            |started| {
                TestRetainedUploadPartBody(
                    started.into_buffered().ok().expect("parked buffered part"),
                )
            },
        )
    }

    /// After authenticated empty EOF, introduce and finalize without an append owner.
    pub fn assert_empty_part_finished<T, E: Debug>(
        &self,
        admission: &StorageClusterRouteAdmission,
        authorized: AuthorizedMultipartUploadPart,
        session: &SessionId,
        decide: impl FnOnce(StreamPartFinalizeSnapshot) -> Result<PreparedStreamPartCommit<T>, E>,
    ) -> Result<FinalizeStreamPartOutcome<T>, TestRetainedUploadPartCohortError> {
        let eof = self.assert_part_started(
            admission,
            authorized,
            session,
            None,
            |_| -> Result<(Vec<u8>, u64), ()> { panic!("empty EOF must not prepare a segment") },
            |started| {
                started
                    .into_empty_eof()
                    .ok()
                    .expect("parked empty part")
                    .into_eof()
            },
        )?;
        finish_fixture_eof(eof, admission, self, session.clone(), decide)
    }

    fn assert_part_started<B: Send + 'static, E: Debug>(
        &self,
        admission: &StorageClusterRouteAdmission,
        authorized: AuthorizedMultipartUploadPart,
        session: &SessionId,
        size: Option<NonZeroU64>,
        mut prepare: impl FnMut(StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
        accept: impl FnOnce(StartedRemoteUploadPart) -> B,
    ) -> Result<B, TestRetainedUploadPartCohortError> {
        self.require_worker_subject(admission, &authorized)?;
        let bucket = authorized.record().bucket.clone();
        let key = authorized.record().key.clone();
        let route = admission
            .active_multipart_object_route(&bucket, &key)
            .expect("admit fixture multipart object route");
        let state = route
            .with_remote_upload_part_ingress(authorized, session, |ingress| {
                let mut notified = false;
                let mut prepared = 0;
                let result = ingress.run_first_body_bounded(
                    size,
                    |_| Ok::<_, ()>(()),
                    &mut |created| {
                        assert_eq!(created, session);
                        notified = true;
                        true
                    },
                    &mut |context| {
                        prepared += 1;
                        prepare(context)
                    },
                );
                let (body, ()) = match result {
                    Ok(result) => result.expect("accept fixture introduction"),
                    Err(RemoteIntroductionRunError::Preparation(_)) => {
                        panic!("fixture introduction preparation did not succeed")
                    }
                    Err(error @ RemoteIntroductionRunError::Finish(_)) => {
                        assert!(
                            !notified && prepared == 0,
                            "unconfirmed introduction must not hand off the first segment"
                        );
                        let stopped = match error.into_request_failure() {
                            Ok(RemoteIntroductionRequestFailure::Introduction(stopped)) => stopped,
                            _ => panic!(
                                "fixture introduction finish did not retain recovery custody"
                            ),
                        };
                        return Err(FixtureFirstBodyStop::Introduction(Box::new(stopped)));
                    }
                };
                match body {
                    Ok(started) => {
                        assert!(notified);
                        assert_eq!(prepared, usize::from(size.is_some()));
                        Ok(accept(started))
                    }
                    Err(Handoff::Allocation(error)) => {
                        panic!("fixture first allocation failed: {:?}", error.error())
                    }
                    Err(Handoff::FileHandoff(error)) => {
                        panic!("fixture first file handoff failed: {:?}", error.error())
                    }
                    Err(Handoff::Append(error)) => {
                        assert!(notified, "append cannot precede creation confirmation");
                        assert_eq!(prepared, 1, "a stopped append must not restage the body");
                        match error.into_recovery() {
                            Ok(recovery) => Err(FixtureFirstBodyStop::Append(recovery)),
                            Err(stopped) => panic!(
                                "fixture first append stopped without detached evidence: {:?}",
                                stopped.error()
                            ),
                        }
                    }
                    Err(_) => panic!("fixture first body did not park"),
                }
            })
            .expect("open fixture introduction scope");
        state
            .into_finished()
            .ok()
            .expect("confirm fixture creation-proof release")
            .expect("close fixture introduction section")
            .map_err(|stopped| match stopped {
                FixtureFirstBodyStop::Introduction(stopped) => {
                    self.retain_unconfirmed_introduction(session, stopped)
                }
                FixtureFirstBodyStop::Append(stopped) => {
                    self.retain_unconfirmed_first_append(session, stopped)
                }
            })
    }
}

impl TestRetainedUploadPartBody {
    /// The parked session and next logical segment, not a new effect permit.
    pub fn next_segment(&self) -> (&SessionId, u32) {
        self.0
            .next_buffered_segment()
            .expect("parked buffered part")
    }

    pub fn assert_append<E: Debug>(
        self,
        admission: &StorageClusterRouteAdmission,
        fixture: &TestRetainedUploadPartCohort,
        size: NonZeroU64,
        prepare: impl FnOnce(StreamSegmentEncryptionContext<'_>) -> Result<(Vec<u8>, u64), E>,
    ) -> Result<Self, TestRetainedUploadPartCohortError> {
        fixture
            .route_handle()
            .require_admission_valid_now(admission)
            .expect("the successor worker belongs to the same isolated cohort");
        let (session, index) = self.next_segment();
        let session = session.clone();
        match self
            .0
            .append_buffered_bounded(admission, size.get(), prepare)
        {
            Ok(body) => Ok(Self(body)),
            Err(failure) => {
                let failure = match failure.into_stop() {
                    Ok(stopped) => {
                        let recovery = stopped.into_recovery().unwrap_or_else(|owner| {
                            panic!(
                                "fixture successor stopped without detached evidence: {:?}",
                                owner.error()
                            )
                        });
                        return Err(fixture.retain_stopped_successor(&session, index, recovery));
                    }
                    Err(failure) => failure,
                };
                if let Ok(reopen) = failure.into_reopen() {
                    if let StagingWindowConfirmationError::Store(error) = reopen.error() {
                        panic!("fixture append reopen failed: {error}");
                    }
                    panic!("fixture append reopen failed: {:?}", reopen.error());
                }
                panic!("fixture append did not park");
            }
        }
    }

    pub fn assert_finish<T, E: Debug>(
        self,
        admission: &StorageClusterRouteAdmission,
        fixture: &TestRetainedUploadPartCohort,
        size: u64,
        crc64: u64,
        decide: impl FnOnce(StreamPartFinalizeSnapshot) -> Result<PreparedStreamPartCommit<T>, E>,
    ) -> Result<FinalizeStreamPartOutcome<T>, TestRetainedUploadPartCohortError> {
        let session = self.next_segment().0.clone();
        finish_fixture_eof(
            self.0.into_eof(size, crc64),
            admission,
            fixture,
            session,
            decide,
        )
    }
}

fn finish_fixture_eof<T, E: Debug>(
    eof: ParkedUploadPartEof,
    admission: &StorageClusterRouteAdmission,
    fixture: &TestRetainedUploadPartCohort,
    session: SessionId,
    decide: impl FnOnce(StreamPartFinalizeSnapshot) -> Result<PreparedStreamPartCommit<T>, E>,
) -> Result<FinalizeStreamPartOutcome<T>, TestRetainedUploadPartCohortError> {
    fixture
        .route_handle()
        .require_admission_valid_now(admission)
        .expect("the EOF worker belongs to the same isolated cohort");
    let result = match eof.finish(admission, decide) {
        Ok(result) => result,
        Err(error) => match *error {
            RemotePartEofRequestError::RecoveryRequired(stopped) => {
                return Err(fixture.retain_unconfirmed_part_eof(session, stopped));
            }
            other => {
                panic!("fixture UploadPart EOF failed without retained terminal custody: {other:?}")
            }
        },
    };
    if let Some(error) = result.section_release_error {
        fixture.observe_part_eof_section_release_error(&error);
    }
    Ok(result.outcome)
}
