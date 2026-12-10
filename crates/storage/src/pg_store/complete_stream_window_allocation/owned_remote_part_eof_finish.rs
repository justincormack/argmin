// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Drive the prepared UploadPart through the original cohort. Publication
//! retries cannot change the held section, deadline, command or logical value.
use super::*;
use std::time::Duration;

const RETRY_DELAYS: [Duration; 2] = [Duration::from_millis(2), Duration::from_millis(4)];

type Finish<'request, 'route, T> =
    Result<CompletedRemotePartEof<'route, T>, Box<RemotePartEofFinishFailure<'request, 'route, T>>>;

#[cfg(any(test, feature = "test-hooks"))]
pub(super) struct FixtureEofPublication {
    pub(super) marker: PublicationObservation,
    pub(super) applications: Vec<(NodeId, ApplicationObservation)>,
}

#[must_use = "retains exact terminal history and the original section"]
pub(in crate::node_runtime) struct RemotePartEofFinishFailure<'request, 'route, T> {
    failure: RemoteStreamPartFinishFailure<'request, 'route, T>,
    section: RemoteEofSection<'route>,
    retries: usize,
    append_origin: (ExpectedStreamAppendState, Option<u32>),
    stopped: Option<RemotePartEofRetryStop>,
}

#[derive(Debug)]
pub(in crate::node_runtime) enum RemotePartEofRetryStop {
    NonTransient,
    Exhausted,
    Cutoff,
    Authority(Box<RemoteStreamPartFinishError>),
}

#[must_use = "only release of the held primary section remains"]
pub(in crate::node_runtime) struct CompletedRemotePartEof<'route, T> {
    outcome: crate::FinalizeStreamPartOutcome<T>,
    section: RemoteEofSection<'route>,
}

#[must_use = "a section release failure cannot undo confirmed publication"]
pub(in crate::node_runtime) struct RemotePartEofReleaseFailure<T> {
    outcome: crate::FinalizeStreamPartOutcome<T>,
    error: StoreError,
}

impl<'request, 'route, T> PreparedRemotePartEofTerminal<'request, 'route, T> {
    pub(in crate::node_runtime) fn finish(self) -> Finish<'request, 'route, T> {
        let Self {
            terminal,
            section,
            value,
            append_origin,
        } = self;
        let finished =
            terminal.finish_remote(section.client, &section.session, &section.replicas, value);
        section.bind_part_finish(finished, 0, append_origin)
    }
}

impl<'request, 'route, T> RemotePartEofFinishFailure<'request, 'route, T> {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) fn fixture_terminal_progress(
        &self,
    ) -> Option<(
        TerminalReservationObservation,
        TerminalSlotRetirementObservation,
    )> {
        self.failure.fixture_terminal_progress()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) fn fixture_publication(&self) -> Option<FixtureEofPublication> {
        Some(FixtureEofPublication {
            marker: self.failure.fixture_publication()?,
            applications: std::iter::once(self.section.client.node_id())
                .chain(self.section.replicas.iter().map(|client| client.node_id()))
                .map(|node| (node, self.failure.fixture_application(node)))
                .collect(),
        })
    }

    pub(super) fn into_stopped(
        self,
    ) -> (
        Box<RemoteStreamPartFinishError>,
        RemotePartEofRetryStop,
        Option<DeclinedPartParkResult>,
    ) {
        let (error, parked) = match self.failure.into_reinspection_with_error() {
            Ok((owner, error)) => (
                error,
                Some(owner.park_unaccepted(DeclinedPartSnapshotPark::new(
                    self.section,
                    self.append_origin,
                ))),
            ),
            Err(failure) => (failure.into_error(), None),
        };
        (
            error,
            self.stopped
                .expect("request loop exits only on a sticky stop"),
            parked,
        )
    }
    pub(in crate::node_runtime) fn error(&self) -> &RemoteStreamPartFinishError {
        self.failure.error()
    }

    pub(in crate::node_runtime) fn retry(self) -> Finish<'request, 'route, T> {
        self.retry_with_wait(std::thread::sleep)
    }

    pub(in crate::node_runtime) fn retry_stop(&self) -> Option<&RemotePartEofRetryStop> {
        self.stopped.as_ref()
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_wall_cutoff(&self) -> u64 {
        self.failure.test_cutoff().1
    }

    #[cfg(test)]
    pub(in crate::node_runtime::pg_store) fn test_retry_with_wait(
        self,
        wait: impl FnOnce(Duration),
    ) -> Finish<'request, 'route, T> {
        self.retry_with_wait(wait)
    }

    fn retry_with_wait(mut self, wait: impl FnOnce(Duration)) -> Finish<'request, 'route, T> {
        if self.stopped.is_some() {
            return Err(Box::new(self));
        }
        if let Err(stop) = self.admit_retry(wait) {
            self.stopped = Some(stop);
            return Err(Box::new(self));
        }
        let Self {
            failure,
            section,
            retries,
            append_origin,
            ..
        } = self;
        let finished = failure.retry_remote(section.client, &section.session, &section.replicas);
        section.bind_part_finish(finished, retries + 1, append_origin)
    }

    fn admit_retry(&self, wait: impl FnOnce(Duration)) -> Result<(), RemotePartEofRetryStop> {
        use RemotePartEofRetryStop as Stop;
        if !self.error().permits_exact_retry() {
            return Err(Stop::NonTransient);
        }
        let delay = *RETRY_DELAYS.get(self.retries).ok_or(Stop::Exhausted)?;
        let section = &self.section;
        let bounds = || {
            self.failure
                .retry_bounds(section.client, &section.session, &section.replicas)
                .map_err(|error| Stop::Authority(Box::new(error)))
        };
        let (deadline, wall_cutoff) = bounds()?;
        let deadline = deadline.min(section.deadline);
        let fits = |delay: Duration| {
            deadline.saturating_duration_since(Instant::now()) > delay
                && wall_cutoff.saturating_sub(crate::clock::current_time_millis())
                    > delay.as_millis() as u64
        };
        if !fits(delay) {
            return Err(Stop::Cutoff);
        }
        // Preflight relinquishes the session mutex, not its primary section.
        wait(delay);
        if !fits(Duration::ZERO) {
            return Err(Stop::Cutoff);
        }
        bounds()?;
        Ok(())
    }
}

impl<'route> RemoteEofSection<'route> {
    fn bind_part_finish<'request, T>(
        self,
        finished: Result<
            crate::FinalizeStreamPartOutcome<T>,
            RemoteStreamPartFinishFailure<'request, 'route, T>,
        >,
        retries: usize,
        append_origin: (ExpectedStreamAppendState, Option<u32>),
    ) -> Finish<'request, 'route, T> {
        match finished {
            Ok(outcome) => Ok(CompletedRemotePartEof {
                outcome,
                section: self,
            }),
            Err(failure) => Err(Box::new(RemotePartEofFinishFailure {
                failure,
                section: self,
                retries,
                append_origin,
                stopped: None,
            })),
        }
    }
}

impl<T> CompletedRemotePartEof<'_, T> {
    pub(in crate::node_runtime) fn release(
        self,
    ) -> Result<crate::FinalizeStreamPartOutcome<T>, Box<RemotePartEofReleaseFailure<T>>> {
        let Self { outcome, section } = self;
        match section.release() {
            Ok(()) => Ok(outcome),
            Err(error) => Err(Box::new(RemotePartEofReleaseFailure { outcome, error })),
        }
    }
}

impl<T> RemotePartEofReleaseFailure<T> {
    pub(super) fn into_parts(self) -> (crate::FinalizeStreamPartOutcome<T>, StoreError) {
        (self.outcome, self.error)
    }

    pub(in crate::node_runtime) fn error(&self) -> &StoreError {
        &self.error
    }

    pub(in crate::node_runtime) fn into_confirmed_outcome(
        self,
    ) -> crate::FinalizeStreamPartOutcome<T> {
        self.outcome
    }
}
