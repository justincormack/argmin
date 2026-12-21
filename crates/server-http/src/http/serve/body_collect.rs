// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Pre-authentication body collection owns its size and transport failures.

use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, LengthLimitError, Limited};
use tokio::time::Instant;

use super::TrackedIncoming;
use crate::error::ServerError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http) enum BodyCollectionIdentity {
    TooLarge,
    ReadFailed,
    IdleTimeout,
    AuthenticationDeadline,
}

#[derive(Clone, Copy)]
enum BodyCollectionKind {
    TooLarge(usize),
    ReadFailed,
    IdleTimeout,
    AuthenticationDeadline,
}

pub(in crate::http) struct BodyCollectionFailure {
    kind: BodyCollectionKind,
}

impl BodyCollectionFailure {
    fn timeout(timeout: PreAuthBodyTimeout) -> Self {
        let kind = match timeout {
            PreAuthBodyTimeout::Idle => BodyCollectionKind::IdleTimeout,
            PreAuthBodyTimeout::AuthenticationDeadline => {
                BodyCollectionKind::AuthenticationDeadline
            }
        };
        Self { kind }
    }

    pub(in crate::http) fn identity(&self) -> BodyCollectionIdentity {
        match self.kind {
            BodyCollectionKind::TooLarge(_) => BodyCollectionIdentity::TooLarge,
            BodyCollectionKind::ReadFailed => BodyCollectionIdentity::ReadFailed,
            BodyCollectionKind::IdleTimeout => BodyCollectionIdentity::IdleTimeout,
            BodyCollectionKind::AuthenticationDeadline => {
                BodyCollectionIdentity::AuthenticationDeadline
            }
        }
    }

    pub(in crate::http) fn into_source(self) -> ServerError {
        match self.kind {
            BodyCollectionKind::TooLarge(max_message_length_bytes) => {
                ServerError::MaxMessageLengthExceeded {
                    max_message_length_bytes,
                }
            }
            BodyCollectionKind::ReadFailed => ServerError::InvalidRequest {
                reason: "failed to read request body".to_string(),
            },
            BodyCollectionKind::IdleTimeout => PreAuthBodyTimeout::Idle.into_source(),
            BodyCollectionKind::AuthenticationDeadline => {
                PreAuthBodyTimeout::AuthenticationDeadline.into_source()
            }
        }
    }
}

enum PreAuthBodyTimeout {
    Idle,
    AuthenticationDeadline,
}

impl PreAuthBodyTimeout {
    fn into_source(self) -> ServerError {
        let reason = match self {
            Self::Idle => "request body read timed out",
            Self::AuthenticationDeadline => "request body authentication deadline expired",
        };
        ServerError::InvalidRequest {
            reason: reason.to_string(),
        }
    }
}

pub(super) fn pre_auth_body_deadline(timeout: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(timeout).unwrap_or(now)
}

fn pre_auth_body_frame_deadline_owned(
    idle_timeout: Duration,
    absolute_deadline: Instant,
) -> Result<Instant, PreAuthBodyTimeout> {
    let now = Instant::now();
    if now >= absolute_deadline {
        return Err(PreAuthBodyTimeout::AuthenticationDeadline);
    }
    Ok(now
        .checked_add(idle_timeout)
        .unwrap_or(absolute_deadline)
        .min(absolute_deadline))
}

#[cfg(test)]
pub(super) fn pre_auth_body_frame_deadline(
    idle_timeout: Duration,
    absolute_deadline: Instant,
) -> Result<Instant, ServerError> {
    pre_auth_body_frame_deadline_owned(idle_timeout, absolute_deadline)
        .map_err(PreAuthBodyTimeout::into_source)
}

fn pre_auth_body_timeout(deadline: Instant) -> PreAuthBodyTimeout {
    if Instant::now() >= deadline {
        PreAuthBodyTimeout::AuthenticationDeadline
    } else {
        PreAuthBodyTimeout::Idle
    }
}

async fn await_pre_auth_body_frame_owned<F, T>(
    frame: F,
    idle_timeout: Duration,
    absolute_deadline: Instant,
) -> Result<T, PreAuthBodyTimeout>
where
    F: std::future::Future<Output = T>,
{
    let frame_deadline = pre_auth_body_frame_deadline_owned(idle_timeout, absolute_deadline)?;
    let timer = tokio::time::sleep_until(frame_deadline);
    tokio::pin!(timer);
    let result = tokio::select! {
        biased;
        _ = &mut timer => return Err(pre_auth_body_timeout(absolute_deadline)),
        result = frame => result,
    };

    // Scheduler preemption after a ready frame must not bypass the deadline.
    if Instant::now() >= absolute_deadline {
        return Err(pre_auth_body_timeout(absolute_deadline));
    }
    Ok(result)
}

/// Legacy POST Object still consumes a plain source error.
pub(super) async fn await_pre_auth_body_frame<F, T>(
    frame: F,
    idle_timeout: Duration,
    absolute_deadline: Instant,
) -> Result<T, ServerError>
where
    F: std::future::Future<Output = T>,
{
    await_pre_auth_body_frame_owned(frame, idle_timeout, absolute_deadline)
        .await
        .map_err(PreAuthBodyTimeout::into_source)
}

pub(super) async fn collect_body_with_limit(
    body: &mut TrackedIncoming,
    idle_timeout: Duration,
    absolute_timeout: Duration,
    max_size: usize,
) -> Result<Bytes, BodyCollectionFailure> {
    let mut limited = Limited::new(body, max_size);
    let mut data = Vec::new();
    let deadline = pre_auth_body_deadline(absolute_timeout);

    loop {
        match await_pre_auth_body_frame_owned(limited.frame(), idle_timeout, deadline)
            .await
            .map_err(BodyCollectionFailure::timeout)?
        {
            Some(Ok(frame)) => {
                if let Some(chunk) = frame.data_ref() {
                    data.extend_from_slice(chunk);
                }
            }
            Some(Err(error)) => {
                let kind = if error.downcast_ref::<LengthLimitError>().is_some() {
                    BodyCollectionKind::TooLarge(max_size)
                } else {
                    BodyCollectionKind::ReadFailed
                };
                return Err(BodyCollectionFailure { kind });
            }
            None => break,
        }
    }

    Ok(Bytes::from(data))
}
