// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Evidence for a failed streaming request-body read. Construction stays with
//! the frame reader that observes the failure.

use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Frame;

use super::{wait_for_route_bounded_body_frame, RouteBoundedBodyWait, TrackedIncoming};
use crate::error::ServerError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http) enum BodyReadFailureKind {
    ReadFailed,
    TimedOut,
}

pub(in crate::http) struct BodyReadFailure {
    kind: BodyReadFailureKind,
}

impl BodyReadFailure {
    fn read_failed() -> Self {
        Self {
            kind: BodyReadFailureKind::ReadFailed,
        }
    }

    fn timed_out() -> Self {
        Self {
            kind: BodyReadFailureKind::TimedOut,
        }
    }

    pub(in crate::http) fn kind(&self) -> BodyReadFailureKind {
        self.kind
    }

    pub(in crate::http) fn into_source(self) -> ServerError {
        let reason = match self.kind {
            BodyReadFailureKind::ReadFailed => "failed to read request body",
            BodyReadFailureKind::TimedOut => "request body read timed out",
        };
        ServerError::InvalidRequest {
            reason: reason.to_string(),
        }
    }
}

pub(super) enum BodyFrameWait {
    Frame(Frame<Bytes>),
    Complete,
    Failure(BodyReadFailure),
    RouteInvalid(ServerError),
}

pub(super) async fn read_body_frame(
    body: &mut TrackedIncoming,
    admission: &storage::StorageClusterRouteAdmission,
    idle_timeout: Duration,
    on_wait_started: impl FnOnce(),
) -> BodyFrameWait {
    match wait_for_route_bounded_body_frame(
        Some(admission),
        idle_timeout,
        on_wait_started,
        body.frame(),
    )
    .await
    {
        RouteBoundedBodyWait::Ready(Some(Ok(frame))) => BodyFrameWait::Frame(frame),
        RouteBoundedBodyWait::Ready(Some(Err(_))) => {
            BodyFrameWait::Failure(BodyReadFailure::read_failed())
        }
        RouteBoundedBodyWait::Ready(None) => BodyFrameWait::Complete,
        RouteBoundedBodyWait::TimedOut => BodyFrameWait::Failure(BodyReadFailure::timed_out()),
        RouteBoundedBodyWait::RouteInvalid(error) => BodyFrameWait::RouteInvalid(error),
    }
}
