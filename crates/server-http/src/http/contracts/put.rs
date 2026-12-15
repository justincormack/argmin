// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! PUT selection and validation for both body modes. Only router-bound
//! requests enter validation, and a rejection retains that selection.

use super::*;
use crate::http::conditional::{parse_put_condition, WriteConditionError};
use crate::http::router::BufferedPut;
use crate::http::*;

/// Keep the selected PUT contract with the request across worker handoff.
///
/// An independent request and target cannot enter streaming preparation.
///
/// ```compile_fail,E0061
/// use server_http::http::{request::ServiceRequest, StreamingPutRequest};
/// fn substitute(request: ServiceRequest, bucket: storage::BucketName, key: String) {
///     let _ = StreamingPutRequest::new(request, bucket, key);
/// }
/// ```
pub struct StreamingPutRequest {
    selected: StreamingPut,
    put: SelectedPut,
}

impl StreamingPutRequest {
    #[must_use]
    pub fn new(selected: StreamingPut) -> Self {
        let put = SelectedPut::new(
            selected.request(),
            selected.bucket(),
            selected.key(),
            BodyMode::Streaming,
        );
        Self { selected, put }
    }

    pub(in crate::http) fn request(&self) -> &S3Request {
        self.selected.request().request()
    }

    pub(in crate::http) fn contract(&self) -> &Arc<Contract> {
        &self.put.contract
    }

    pub(super) fn route(&self) -> &StreamingPut {
        &self.selected
    }

    pub(super) fn validate(&self, chunked: bool) -> Result<PutHeaders, Failure> {
        self.put
            .validate(self.request(), Transport::Streaming { chunked })
    }

    pub(in crate::http) fn prepare(
        self,
        frontend: &HttpFrontend,
        chunked: bool,
    ) -> Result<StreamingPutContext, Failure> {
        streaming::prepare(frontend, self, chunked)
    }
}

/// The GET handler's route cannot select PUT validation, even for a
/// request that carries write headers.
///
/// ```compile_fail,E0308
/// use server_http::http::{BufferedPutRequest, router::BufferedObject};
/// fn substitute(get: &BufferedObject<'_>) {
///     let _ = BufferedPutRequest::new(get);
/// }
/// ```
pub struct BufferedPutRequest<'a> {
    selected: &'a BufferedPut<'a>,
    put: SelectedPut,
}

impl<'a> BufferedPutRequest<'a> {
    #[must_use]
    pub fn new(selected: &'a BufferedPut<'a>) -> Self {
        let (request, bucket, key) = selected.parts();
        Self {
            selected,
            put: SelectedPut::new(request, bucket, key, BodyMode::Buffered),
        }
    }

    pub(super) fn contract(&self) -> &Arc<Contract> {
        &self.put.contract
    }

    pub(super) fn route(&self) -> &BufferedPut<'a> {
        self.selected
    }

    pub(super) fn validate(&self) -> Result<PutHeaders, Failure> {
        self.put
            .validate(self.selected.parts().0.request(), Transport::Buffered)
    }
}

struct SelectedPut {
    contract: Arc<Contract>,
    condition: Result<WriteCondition, PutValidationError>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::http) enum PutValidationError {
    DuplicateIfMatch,
    DuplicateIfNoneMatch,
    RenameSource,
    WriteOffset,
    RenameObject,
    Condition(WriteConditionError),
    Kms,
}

/// No caller can attach an error, header name or diagnostic from a
/// different request. The renderer only borrows the complete rejection.
pub(in crate::http) struct PutRejection {
    contract: Arc<Contract>,
    kind: PutValidationError,
    source: Arc<ServerError>,
}

impl PutRejection {
    pub(super) fn contract(&self) -> &Arc<Contract> {
        &self.contract
    }

    pub(in crate::http) fn kind(&self) -> PutValidationError {
        self.kind
    }

    pub(in crate::http) fn source(&self) -> &Arc<ServerError> {
        &self.source
    }

    #[cfg(test)]
    pub(super) fn into_source(self) -> Arc<ServerError> {
        self.source
    }

    pub(in crate::http) fn resource(&self) -> &str {
        &self.contract.resource
    }

    pub(in crate::http) fn wire_ids(&self) -> &WireResponseIds {
        &self.contract.context.wire_ids
    }
}

enum Transport {
    Buffered,
    Streaming { chunked: bool },
}

pub(super) struct PutHeaders {
    pub(super) condition: WriteCondition,
    pub(super) object_lock: ObjectLockState,
    pub(super) content_md5: Option<ContentMd5Claim>,
    pub(super) sse_customer: Option<SseCustomerRequest>,
    pub(super) managed: Option<ManagedEncryptionAlgorithm>,
    pub(super) inline_tags: Option<xml::TagSet>,
    pub(super) metadata: MetadataBlob,
    pub(super) system_metadata: SystemMetadata,
}

// Resolve competing early failures once. Authentication and admission still
// precede reporting a rejection. No rejected input can bind a write predicate.
fn select_condition(req: &S3Request) -> Result<WriteCondition, PutValidationError> {
    use PutValidationError as E;
    if req.header_count("if-match") > 1 {
        return Err(E::DuplicateIfMatch);
    }
    if req.header_count("if-none-match") > 1 {
        return Err(E::DuplicateIfNoneMatch);
    }
    // AWS ignores standalone rename-source conditions on ordinary PUT.
    if req.header("x-amz-rename-source").is_some() {
        return Err(E::RenameSource);
    }
    if req.header("x-amz-write-offset-bytes").is_some() {
        return Err(E::WriteOffset);
    }
    if req.query_param_lossy("renameObject").is_some() {
        return Err(E::RenameObject);
    }
    parse_put_condition(req).map_err(E::Condition)
}

impl SelectedPut {
    fn new(request: &ServiceRequest, bucket: &BucketName, key: &str, body: BodyMode) -> Self {
        let req = request.request();
        let condition = select_condition(req);
        let predicate = match &condition {
            Ok(condition) if !condition.is_empty() => Some(ConditionalRequest::Write {
                execution: ConditionalExecution::new(),
                bucket: bucket.to_string(),
                key: key.to_owned(),
                condition: condition.clone(),
            }),
            _ => None,
        };
        let conditional = req.header("if-match").is_some() || req.header("if-none-match").is_some();
        let contract = Contract::object(request, Profile::Put { conditional, body }, predicate);
        Self {
            contract,
            condition,
        }
    }

    fn reject(&self, kind: PutValidationError) -> Failure {
        use PutValidationError as E;
        let source = match kind {
            E::DuplicateIfMatch => ServerError::InvalidRequest {
                reason: "Duplicate header name found: If-Match".into(),
            },
            E::DuplicateIfNoneMatch => ServerError::InvalidRequest {
                reason: "Duplicate header name found: If-None-Match".into(),
            },
            E::RenameSource => ServerError::HeaderNotImplemented {
                header: "x-amz-rename-source".into(),
            },
            E::WriteOffset => ServerError::HeaderNotImplemented {
                header: "x-amz-write-offset-bytes".into(),
            },
            E::RenameObject => ServerError::QueryParameterNotImplemented {
                query_parameter: "renameObject".into(),
            },
            E::Condition(WriteConditionError::EmptyIfMatch) => ServerError::InvalidArgument {
                reason: "The value provided for the If-Match query parameter cannot be empty for this API.".into(),
            },
            E::Condition(error) => ServerError::HeaderNotImplemented {
                header: error.header().into(),
            },
            E::Kms => ManagedEncryptionError::Kms.into(),
        };
        Failure(FailureKind::Put(PutRejection {
            contract: Arc::clone(&self.contract),
            kind,
            source: Arc::new(source),
        }))
    }

    fn validate(&self, req: &S3Request, transport: Transport) -> Result<PutHeaders, Failure> {
        use PutValidationError as E;
        let condition = self.condition.as_ref().map_err(|e| self.reject(*e))?;
        let shared = |error| self.contract.authority(Stage::Validation).failure(error);
        let object_lock = parse_object_lock_headers(req).map_err(shared)?;
        let buffered = matches!(transport, Transport::Buffered);
        let checksums =
            validate_request_checksum_headers(req, buffered, !buffered, true).map_err(shared)?;
        if object_lock.retention.is_some()
            && checksums.content_md5.is_none()
            && !checksums.has_checksum_header
            && !checksums.has_trailing_checksum
        {
            return Err(shared(ServerError::InvalidRequest {
                reason: "Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters".to_string(),
            }));
        }
        if matches!(transport, Transport::Streaming { chunked: false })
            && req.header("content-length").is_none()
        {
            return Err(shared(ServerError::MissingContentLength));
        }
        let sse_customer = parse_sse_customer_request(req).map_err(shared)?;
        let managed =
            parse_managed_encryption_request(req, sse_customer.is_some()).map_err(|e| match e {
                ManagedEncryptionError::Kms => self.reject(E::Kms),
                ManagedEncryptionError::Duplicate(_)
                | ManagedEncryptionError::InvalidArgument { .. } => shared(e.into()),
            })?;
        let inline_tags = req
            .header("x-amz-tagging")
            .map(|value| {
                xml::TagSet::new(
                    xml::parse_url_encoded_tags(value)?,
                    s3_types::MAX_OBJECT_TAGS,
                )
            })
            .transpose()
            .map_err(shared)?
            .filter(|tags| !tags.is_empty());
        if checksums.has_trailing_checksum
            && ChecksumAlgorithm::ALL
                .into_iter()
                .any(|algorithm| req.header(algorithm.header_name()).is_some())
        {
            return Err(shared(ServerError::InvalidRequestHostId {
                reason: "Expecting a single x-amz-checksum- header".to_string(),
            }));
        }
        let headers: Vec<_> = req.header_iter().collect();
        validate_write_request_header_section_size(&headers).map_err(shared)?;
        let (metadata, mut system_metadata) =
            parse_put_object_request_metadata(headers).map_err(shared)?;
        if matches!(transport, Transport::Streaming { chunked: true }) {
            system_metadata
                .strip_aws_chunked_content_encoding()
                .map_err(shared)?;
        }
        Ok(PutHeaders {
            condition: condition.clone(),
            object_lock,
            content_md5: checksums.content_md5,
            sse_customer,
            managed,
            inline_tags,
            metadata,
            system_metadata,
        })
    }
}

#[cfg(test)]
#[test]
fn put_execution_requires_a_supported_nonempty_condition() {
    let bucket = storage::BucketName::try_from("bucket".to_owned()).unwrap();
    for mode in [BodyMode::Buffered, BodyMode::Streaming] {
        for (name, values, supported, bound) in [
            ("if-match", &[] as &[&str], true, false),
            ("if-match", &["*"], false, false),
            ("if-match", &["\"*\""], false, false),
            ("if-match", &[""], false, false),
            ("if-match", &["\"\""], false, false),
            ("if-match", &["\"etag\""], true, true),
            ("if-match", &["\"etag\"", "\"wrong\""], false, false),
            ("if-none-match", &["*", "*"], false, false),
            ("if-none-match", &["*"], true, true),
        ] {
            let mut headers = http::HeaderMap::new();
            for value in values {
                headers.append(name, value.parse().unwrap());
            }
            let req = S3Request::new_for_test(
                http::Method::PUT,
                "/bucket/key",
                "",
                headers,
                Vec::new(),
                0,
            );
            let request = ServiceRequest::direct(req, Arc::from("host"));
            let put = SelectedPut::new(&request, &bucket, "key", mode);
            assert_eq!(put.condition.is_ok(), supported);
            assert_eq!(put.contract.conditional_execution().is_some(), bound);
        }
    }
}
