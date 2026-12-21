// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Presigned streaming body inspection. Raw byte counts can only be created
//! by this reader, independently from decoded aws-chunked byte evidence.

use std::time::Duration;

use http_body_util::BodyExt;

use super::{sha256_hex_from_digest, ChunkedMode, TrackedIncoming};
use crate::coordinator::MAX_OBJECT_SIZE;
use crate::error::ServerError;

#[derive(Clone, Copy)]
pub(super) enum PresignedStreamingOperation {
    PutObject,
    UploadPart,
}

/// Raw wire-byte counts observed while draining a presigned streaming body.
/// The fields are private to this module.
pub(in crate::http) struct PresignedRawBodyCounts {
    expected: u64,
    provided: u64,
}

impl PresignedRawBodyCounts {
    pub(in crate::http) fn counts(&self) -> (u64, u64) {
        (self.expected, self.provided)
    }
}

pub(super) enum PresignedBodyFailure {
    Other(ServerError),
    Counted(PresignedRawBodyCounts),
}

pub(super) async fn presigned_streaming_body_error(
    body: &mut TrackedIncoming,
    chunked: &ChunkedMode,
    operation: PresignedStreamingOperation,
    idle_timeout: Duration,
) -> PresignedBodyFailure {
    let Some(expected) = chunked.expected_len() else {
        return PresignedBodyFailure::Other(ServerError::InternalError {
            reason: "presigned streaming validation called for a plain body".to_string(),
        });
    };
    let client_hash = match chunked {
        ChunkedMode::Signed { .. } => "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
        ChunkedMode::SignedTrailer { .. } => "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
        ChunkedMode::UnsignedTrailer { .. } => "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        ChunkedMode::None => unreachable!("plain bodies returned above"),
    };

    let mut provided = 0u64;
    let mut hasher = checksum::sha256::Sha256::new();
    loop {
        match tokio::time::timeout(idle_timeout, body.frame()).await {
            Ok(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let Some(new_total) = provided.checked_add(data.len() as u64) else {
                        return PresignedBodyFailure::Other(ServerError::ObjectTooLarge {
                            size: u64::MAX,
                            max: MAX_OBJECT_SIZE,
                        });
                    };
                    provided = new_total;
                    if provided > MAX_OBJECT_SIZE {
                        return PresignedBodyFailure::Other(ServerError::ObjectTooLarge {
                            size: provided,
                            max: MAX_OBJECT_SIZE,
                        });
                    }
                    hasher.update(data);
                }
            }
            Ok(Some(Err(_))) => {
                return PresignedBodyFailure::Other(ServerError::InvalidRequest {
                    reason: "failed to read request body".to_string(),
                });
            }
            Ok(None) => break,
            Err(_) => {
                return PresignedBodyFailure::Other(ServerError::InvalidRequest {
                    reason: "request body read timed out".to_string(),
                });
            }
        }
    }

    if provided < expected {
        return PresignedBodyFailure::Counted(PresignedRawBodyCounts { expected, provided });
    }

    if provided == expected
        && !(matches!(operation, PresignedStreamingOperation::UploadPart)
            && chunked.is_trailer_mode())
    {
        return PresignedBodyFailure::Other(ServerError::PresignedStreamingContentSHA256Mismatch {
            client_hash: client_hash.to_string(),
            server_hash: sha256_hex_from_digest(&hasher.finalize()),
        });
    }

    match chunked {
        ChunkedMode::Signed { .. } => {
            PresignedBodyFailure::Counted(PresignedRawBodyCounts { expected, provided })
        }
        ChunkedMode::SignedTrailer { .. } | ChunkedMode::UnsignedTrailer { .. } => {
            PresignedBodyFailure::Other(ServerError::MalformedTrailerError {
                reason: match operation {
                    PresignedStreamingOperation::PutObject => {
                        "presigned PutObject trailer body exceeds the declared decoded length"
                    }
                    PresignedStreamingOperation::UploadPart => {
                        "presigned UploadPart does not accept this trailer body shape"
                    }
                }
                .to_string(),
            })
        }
        ChunkedMode::None => unreachable!("plain bodies returned above"),
    }
}
