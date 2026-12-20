// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::{
    route_service, CopySourceHeader, EndpointKind, S3Operation, ServiceOperation, ServiceRouteError,
};
use crate::error::ServerError;
use crate::http::request::{parse_upload_part_query_raw, RequestIntake, ServiceRequest};
use crate::http::HttpRequestAdmission;
use storage::BucketName;

/// An ordinary streaming PUT bound to its original request target by the router.
/// A caller cannot replace the bucket, key or request after selection.
///
/// ```compile_fail,E0616
/// use server_http::http::router::StreamingPut;
/// fn substitute(mut put: StreamingPut, bucket: storage::BucketName) {
///     put.bucket = bucket;
/// }
/// ```
///
/// ```compile_fail,E0616
/// use server_http::http::router::StreamingPut;
/// fn substitute(mut put: StreamingPut, key: String) {
///     put.key = key;
/// }
/// ```
///
/// ```compile_fail,E0616
/// use server_http::http::{request::ServiceRequest, router::StreamingPut};
/// fn substitute(mut put: StreamingPut, request: ServiceRequest) {
///     put.request = request;
/// }
/// ```
pub struct StreamingPut {
    request: ServiceRequest,
    bucket: BucketName,
    key: String,
}

impl StreamingPut {
    pub(in crate::http) fn request(&self) -> &ServiceRequest {
        &self.request
    }

    pub(in crate::http) fn bucket(&self) -> &BucketName {
        &self.bucket
    }

    pub(in crate::http) fn key(&self) -> &str {
        &self.key
    }
}

pub(in crate::http) enum StreamingRoute {
    Buffered(RequestIntake),
    PutObject(StreamingPut),
    UploadPart {
        request: ServiceRequest,
        bucket: BucketName,
        key: String,
        upload_id: String,
        part_number: String,
    },
}

/// Select before body collection and parse the very same head. Leave buffered
/// requests untouched until their body is available.
pub(in crate::http) fn route_streaming(
    intake: RequestIntake,
    admission: &HttpRequestAdmission,
) -> Result<StreamingRoute, StreamingEntryFailure> {
    let Some(op) = select(intake.endpoint(), intake.parts())? else {
        return Ok(StreamingRoute::Buffered(intake));
    };
    let origin = intake
        .parts()
        .headers
        .get("origin")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let parse = || intake.parse(bytes::Bytes::new(), admission.clone());
    Ok(match op {
        StreamingWriteOp::PutObject { bucket, key } => StreamingRoute::PutObject(StreamingPut {
            request: parse().map_err(StreamingEntryFailure::Parsing)?,
            bucket,
            key,
        }),
        StreamingWriteOp::UploadPart {
            bucket,
            key,
            upload_id,
            part_number,
        } => StreamingRoute::UploadPart {
            request: parse().map_err(|error| {
                StreamingEntryFailure::UploadPartBeforeAcquisition(Box::new(
                    SelectedUploadPartRejection::new(error, bucket.clone(), origin),
                ))
            })?,
            bucket,
            key,
            upload_id,
            part_number,
        },
    })
}

/// Preserve the rejection stage for ordinary PUT. UploadPart failures still
/// use the legacy renderer.
pub(in crate::http) enum StreamingEntryFailure {
    Parsing(ServerError),
    Protocol(ServerError),
    UploadPartBeforeAcquisition(Box<SelectedUploadPartRejection>),
}

/// Only the router constructs this context from its selected UploadPart route.
pub(in crate::http) struct SelectedUploadPartRejection {
    error: ServerError,
    bucket: BucketName,
    origin: Option<String>,
}

impl SelectedUploadPartRejection {
    fn new(error: ServerError, bucket: BucketName, origin: Option<String>) -> Self {
        Self {
            error,
            bucket,
            origin,
        }
    }

    pub(in crate::http) fn into_parts(self) -> (ServerError, BucketName, Option<String>) {
        (self.error, self.bucket, self.origin)
    }
}

impl StreamingEntryFailure {
    pub(in crate::http) fn into_error(self) -> ServerError {
        match self {
            Self::Protocol(error) | Self::Parsing(error) => error,
            Self::UploadPartBeforeAcquisition(rejection) => rejection.error,
        }
    }
}

/// Identifies which streaming write operation a request maps to.
#[derive(Debug, PartialEq)]
pub(in crate::http) enum StreamingWriteOp {
    PutObject {
        bucket: BucketName,
        key: String,
    },
    UploadPart {
        bucket: BucketName,
        key: String,
        upload_id: String,
        part_number: String,
    },
}

/// Exercise the listener's route selection in tests and fuzzing.
pub(in crate::http) fn is_streaming_write(
    parts: &http::request::Parts,
) -> Result<Option<StreamingWriteOp>, ServerError> {
    select(EndpointKind::S3Only, parts).map_err(StreamingEntryFailure::into_error)
}

fn select(
    endpoint_kind: EndpointKind,
    parts: &http::request::Parts,
) -> Result<Option<StreamingWriteOp>, StreamingEntryFailure> {
    if endpoint_kind == EndpointKind::StsOnly || parts.method != http::Method::PUT {
        return Ok(None);
    }

    let query = parts.uri.query().unwrap_or_default();
    let op = match route_service(
        endpoint_kind,
        parts.method.as_str(),
        parts.uri.path(),
        query,
    ) {
        Ok(ServiceOperation::S3(op)) => op,
        Ok(ServiceOperation::S3Control(_)) | Err(ServiceRouteError::S3Control(_)) => {
            return Ok(None);
        }
        Err(ServiceRouteError::S3(
            err @ (ServerError::PutMultipartUploadMethodNotAllowed
            | ServerError::KeyTooLongError { .. }),
        )) => {
            return Err(StreamingEntryFailure::Protocol(err));
        }
        Err(ServiceRouteError::S3(_)) => return Ok(None),
    };

    // Check headers via hyper types (not yet parsed into S3Request). Do this
    // after routing so request-shape errors known from the URI can be returned
    // without collecting a CopyObject/UploadPartCopy body.
    if CopySourceHeader::present_in(&parts.headers) {
        return Ok(None);
    }
    match op {
        S3Operation::PutObject { bucket, key } => {
            Ok(Some(StreamingWriteOp::PutObject { bucket, key }))
        }
        S3Operation::UploadPart { bucket, key } => {
            let (upload_id, part_number) =
                parse_upload_part_query_raw(query, ServerError::UploadPartMissingUploadId)
                    .map_err(|error| {
                        StreamingEntryFailure::UploadPartBeforeAcquisition(Box::new(
                            SelectedUploadPartRejection::new(
                                error,
                                bucket.clone(),
                                parts
                                    .headers
                                    .get("origin")
                                    .and_then(|value| value.to_str().ok())
                                    .map(str::to_owned),
                            ),
                        ))
                    })?;
            Ok(Some(StreamingWriteOp::UploadPart {
                bucket,
                key,
                upload_id,
                part_number,
            }))
        }
        _ => Ok(None),
    }
}
